using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.ContractRegistry.Api.Compatibility;
using PolyTransit.ContractRegistry.Api.Persistence;

namespace PolyTransit.ContractRegistry.Tests;

/// <summary>Runs /conformance/compatibility/*.json: the language-neutral definition of what each mode decides.</summary>
public class CompatibilityVectorTests
{
    private static string Dir()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, "conformance", "compatibility")))
                return Path.Combine(dir.FullName, "conformance", "compatibility");
        throw new DirectoryNotFoundException("conformance/compatibility not found above " + AppContext.BaseDirectory);
    }

    public static IEnumerable<object[]> Cases()
    {
        foreach (var file in Directory.EnumerateFiles(Dir(), "*.json").Order())
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(file));
            foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray())
                yield return [Path.GetFileNameWithoutExtension(file) + ": " + c.GetProperty("name").GetString(), c.GetRawText()];
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Vector(string name, string json)
    {
        _ = name;
        using var doc = JsonDocument.Parse(json);
        var c = doc.RootElement;
        var mode = CompatibilityPolicy.Parse(c.GetProperty("mode").GetString())!.Value;
        var report = CompatibilityChecker.Check(mode, "1.0", c.GetProperty("previous"), c.GetProperty("candidate"));

        var expect = c.GetProperty("expect");
        Assert.Equal(expect.GetProperty("verdict").GetString(), report.Verdict.ToString().ToLowerInvariant());
        var codes = report.Findings.Select(f => f.Code).Distinct().Order(StringComparer.Ordinal).ToArray();
        Assert.Equal(expect.GetProperty("codes").EnumerateArray().Select(x => x.GetString()!).ToArray(), codes);
    }

    [Fact]
    public void Decisions_are_deterministic()
    {
        foreach (var args in Cases())
        {
            using var doc = JsonDocument.Parse((string)args[1]);
            var c = doc.RootElement;
            var mode = CompatibilityPolicy.Parse(c.GetProperty("mode").GetString())!.Value;
            var one = JsonSerializer.Serialize(CompatibilityChecker.Check(mode, "1", c.GetProperty("previous"), c.GetProperty("candidate")));
            var two = JsonSerializer.Serialize(CompatibilityChecker.Check(mode, "1", c.GetProperty("previous"), c.GetProperty("candidate")));
            Assert.Equal(one, two);
        }
    }

    [Theory]
    [InlineData("2147483648.0", "2147483649.0", -1)]
    [InlineData("1.0", "1.1", -1)]
    [InlineData("1.9", "1.10", -1)]
    [InlineData("2", "1.99", 1)]
    [InlineData("1.0", "1.0.0", 0)]
    public void Versions_compare_numerically(string a, string b, int expected) =>
        Assert.Equal(expected, Math.Sign(CompatibilityChecker.CompareVersions(a, b)));

    [Fact]
    public void Findings_carry_direction_path_and_code()
    {
        using var prev = JsonDocument.Parse("""{"type":"object","properties":{"a":{"type":"string"}},"additionalProperties":true}""");
        using var cand = JsonDocument.Parse("""{"type":"object","properties":{"a":{"type":"string"}},"required":["a"],"additionalProperties":true}""");
        var f = Assert.Single(CompatibilityChecker.Check(CompatibilityMode.Backward, "1.0", prev.RootElement, cand.RootElement).Findings);
        Assert.Equal(("backward", "", "required-added"), (f.Direction, f.Path, f.Code));
    }
}

public class CompatibilityApiTests
{
    private sealed class Factory(string mode, string? overrideFor = null) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.ConfigureAppConfiguration((_, c) =>
            {
                var d = new Dictionary<string, string?> { ["Compatibility:Mode"] = mode, ["Auth:Mode"] = "Disabled" };
                if (overrideFor is not null) d[$"Compatibility:Contracts:{overrideFor}"] = "none";
                c.AddInMemoryCollection(d);
            });
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    private const string V1 = """{"type":"object","additionalProperties":false,"required":["id"],"properties":{"id":{"type":"string"}}}""";
    private const string V2Breaking = """{"type":"object","additionalProperties":false,"required":["id","note"],"properties":{"id":{"type":"string"},"note":{"type":"string"}}}""";
    private const string V2Ok = """{"type":"object","additionalProperties":false,"required":["id"],"properties":{"id":{"type":"string"},"note":{"type":"string"}}}""";

    private static JsonContent Register(string name, string version, string schema) => JsonContent.Create(new
    {
        name, version, schemaType = "json-schema", schemaVersion = "2020-12", schema = JsonDocument.Parse(schema).RootElement,
    });

    [Fact]
    public async Task Check_endpoint_reports_changes_without_publishing()
    {
        using var factory = new Factory("none");
        var client = factory.CreateClient();
        Assert.Equal(HttpStatusCode.Created, (await client.PostAsync("/contracts", Register("shop.order", "1.0", V1))).StatusCode);

        var response = await client.PostAsJsonAsync("/contracts/shop.order/compatibility", new
        {
            schema = JsonDocument.Parse(V2Breaking).RootElement, mode = "backward",
        });
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var json = await response.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("incompatible", json.GetProperty("verdict").GetString());
        Assert.Equal("backward", json.GetProperty("mode").GetString());
        Assert.Equal("1.0", json.GetProperty("against").GetString());
        var finding = json.GetProperty("findings")[0];
        Assert.Equal("required-added", finding.GetProperty("code").GetString());
        Assert.Equal("incompatible", finding.GetProperty("verdict").GetString());

        // nothing was registered
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/contracts/shop.order/2.0")).StatusCode);
    }

    [Fact]
    public async Task Check_endpoint_errors()
    {
        using var factory = new Factory("none");
        var client = factory.CreateClient();
        var schema = JsonDocument.Parse(V1).RootElement;

        Assert.Equal(HttpStatusCode.NotFound,
            (await client.PostAsJsonAsync("/contracts/shop.order/compatibility", new { schema })).StatusCode);
        await client.PostAsync("/contracts", Register("shop.order", "1.0", V1));
        Assert.Equal(HttpStatusCode.NotFound,
            (await client.PostAsJsonAsync("/contracts/shop.order/compatibility", new { schema, against = "9.9" })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest,
            (await client.PostAsJsonAsync("/contracts/shop.order/compatibility", new { schema, mode = "sideways" })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest,
            (await client.PostAsJsonAsync("/contracts/shop.order/compatibility", new { against = "1.0" })).StatusCode);
    }

    [Fact]
    public async Task Enforced_incompatible_registration_is_a_structured_conflict()
    {
        using var factory = new Factory("backward");
        var client = factory.CreateClient();
        Assert.Equal(HttpStatusCode.Created, (await client.PostAsync("/contracts", Register("shop.order", "1.0", V1))).StatusCode);

        var bad = await client.PostAsync("/contracts", Register("shop.order", "2.0", V2Breaking));
        Assert.Equal(HttpStatusCode.Conflict, bad.StatusCode);
        var json = await bad.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("incompatible-contract", json.GetProperty("code").GetString());
        Assert.Equal("incompatible", json.GetProperty("compatibility").GetProperty("verdict").GetString());
        Assert.Equal("required-added", json.GetProperty("compatibility").GetProperty("findings")[0].GetProperty("code").GetString());
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/contracts/shop.order/2.0")).StatusCode);

        Assert.Equal(HttpStatusCode.Created, (await client.PostAsync("/contracts", Register("shop.order", "2.0", V2Ok))).StatusCode);
        // re-posting identical content stays idempotent even though it is "newer" than itself
        Assert.Equal(HttpStatusCode.OK, (await client.PostAsync("/contracts", Register("shop.order", "2.0", V2Ok))).StatusCode);
    }

    [Fact]
    public async Task First_version_and_other_contracts_are_not_checked_and_overrides_apply()
    {
        using var factory = new Factory("full", overrideFor: "shop.free");
        var client = factory.CreateClient();
        Assert.Equal(HttpStatusCode.Created, (await client.PostAsync("/contracts", Register("shop.order", "1.0", V1))).StatusCode);
        Assert.Equal(HttpStatusCode.Created, (await client.PostAsync("/contracts", Register("shop.free", "1.0", V1))).StatusCode);
        Assert.Equal(HttpStatusCode.Created, (await client.PostAsync("/contracts", Register("shop.free", "2.0", V2Breaking))).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await client.PostAsync("/contracts", Register("shop.order", "2.0", V2Breaking))).StatusCode);
    }

    [Fact]
    public async Task Explicit_none_mode_checks_nothing_but_an_omitted_mode_defaults()
    {
        using var factory = new Factory("none");
        var client = factory.CreateClient();
        await client.PostAsync("/contracts", Register("shop.order", "1.0", V1));
        var body = JsonDocument.Parse(V2Breaking).RootElement;

        var none = await (await client.PostAsJsonAsync("/contracts/shop.order/compatibility", new { schema = body, mode = "none" }))
            .Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("compatible", none.GetProperty("verdict").GetString());
        var omitted = await (await client.PostAsJsonAsync("/contracts/shop.order/compatibility", new { schema = body }))
            .Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("incompatible", omitted.GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task Numerically_equal_version_spellings_are_rejected()
    {
        using var factory = new Factory("backward");
        var client = factory.CreateClient();
        await client.PostAsync("/contracts", Register("shop.order", "1.0", V1));
        var alias = await client.PostAsync("/contracts", Register("shop.order", "1.0.0", V2Breaking));
        Assert.Equal(HttpStatusCode.BadRequest, alias.StatusCode);
        Assert.Contains("numerically equal", await alias.Content.ReadAsStringAsync());
    }

    [Theory]
    [InlineData("backwards")]
    [InlineData("strict")]
    public void An_invalid_configured_mode_fails_startup(string value)
    {
        var global = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Compatibility:Mode"] = value }).Build();
        Assert.Contains("not a compatibility mode", Assert.Throws<InvalidOperationException>(() => new CompatibilityPolicy(global)).Message);
        var perContract = new ConfigurationBuilder().AddInMemoryCollection(
            new Dictionary<string, string?> { ["Compatibility:Contracts:shop.order"] = value }).Build();
        Assert.Throws<InvalidOperationException>(() => new CompatibilityPolicy(perContract));
    }

    [Fact]
    public async Task Indeterminate_changes_are_blocked_when_enforced()
    {
        using var factory = new Factory("backward");
        var client = factory.CreateClient();
        await client.PostAsync("/contracts", Register("shop.order", "1.0", """{"type":"string","pattern":"^a"}"""));
        var response = await client.PostAsync("/contracts", Register("shop.order", "2.0", """{"type":"string","pattern":"^a.*"}"""));
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        var json = await response.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("indeterminate", json.GetProperty("compatibility").GetProperty("verdict").GetString());
    }
}
