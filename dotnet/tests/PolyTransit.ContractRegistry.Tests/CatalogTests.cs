using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.ContractRegistry.Api.Catalog;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Api.Services;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Tests;

/// <summary>PT-403: contract discovery (docs/catalog.md).</summary>
public class CatalogTests
{
    private sealed class Factory(bool jwt, string? catalog) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Development");
            builder.ConfigureAppConfiguration((_, c) =>
            {
                var settings = jwt
                    ? new Dictionary<string, string?>
                    {
                        ["Auth:Mode"] = "Jwt", ["Auth:Jwt:SymmetricKey"] = RegistryAuthTests.Key, ["Auth:Jwt:Issuer"] = RegistryAuthTests.Issuer,
                        ["Auth:Jwt:Audience"] = RegistryAuthTests.Audience,
                    }
                    : new Dictionary<string, string?> { ["Auth:Mode"] = "Disabled" };
                if (catalog is not null) settings["Catalog:Enabled"] = catalog;
                c.AddInMemoryCollection(settings);
            });
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    private static async Task Add(Factory factory, string name, string version, string schema)
    {
        using var doc = JsonDocument.Parse(schema);
        await factory.Services.GetRequiredService<IContractRepository>().AddAsync(
            new ContractDefinition(new ContractIdentity(name, version), "json-schema", "2020-12", doc.RootElement.Clone(), SchemaHasher.Hash(doc.RootElement)), default);
    }

    private static string RepoFile(string relative)
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (File.Exists(Path.Combine(dir.FullName, relative))) return Path.Combine(dir.FullName, relative);
        throw new FileNotFoundException(relative);
    }

    private static string RepoDir(string relative)
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, relative))) return Path.Combine(dir.FullName, relative);
        throw new DirectoryNotFoundException(relative);
    }

    private static HttpClient WithToken(Factory factory, string scope, string? namespaces = null)
    {
        var client = factory.CreateClient();
        var spec = namespaces is null ? $$"""{"state":"valid","scope":"{{scope}}"}""" : $$"""{"state":"valid","scope":"{{scope}}","namespaces":"{{namespaces}}"}""";
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", RegistryAuthTests.Token(JsonDocument.Parse(spec).RootElement));
        return client;
    }

    private const string V10 = """{"type":"object","required":["id"],"properties":{"id":{"type":"string"},"note":{"type":"string"}}}""";
    private const string V12 = """{"type":"object","required":["id","total"],"properties":{"id":{"type":"string"},"total":{"type":"number"}}}""";
    private const string V110 = """{"type":"object","required":["id"],"properties":{"id":{"type":"string"},"total":{"type":"number"}}}""";

    // ---- example generator -------------------------------------------------------------------------------------------------------------

    public static IEnumerable<object[]> CanonicalContracts()
    {
        var root = RepoDir("contracts");
        return Directory.EnumerateFiles(root, "*.json", SearchOption.AllDirectories).Select(f => new object[] { Path.GetRelativePath(root, f).Replace('\\', '/') });
    }

    [Theory]
    [MemberData(nameof(CanonicalContracts))]
    public void Every_canonical_contract_gets_an_example_that_validates(string relativePath)
    {
        using var schema = JsonDocument.Parse(File.ReadAllText(Path.Combine(RepoDir("contracts"), relativePath)));
        var result = ExampleGenerator.Generate(schema.RootElement);
        Assert.True(result.Verified, $"{relativePath}: {result.Example?.ToJsonString()}");
        Assert.NotNull(result.Example);
    }

    private static ExampleGenerator.Result Gen(string schema)
    {
        using var doc = JsonDocument.Parse(schema);
        return ExampleGenerator.Generate(doc.RootElement);
    }

    [Fact]
    public void The_schemas_own_examples_const_default_and_enum_win_in_that_order()
    {
        Assert.Equal("""{"a":1}""", Gen("""{"type":"object","examples":[{"a":1}],"default":{"a":2}}""").Example!.ToJsonString());
        Assert.Equal("schema", Gen("""{"const":"fixed"}""").Source);
        Assert.Equal("\"b\"", Gen("""{"enum":["b","c"]}""").Example!.ToJsonString());
        Assert.Equal("generated", Gen("""{"type":"string"}""").Source);
    }

    [Theory]
    [InlineData("""{"type":"string","format":"uuid"}""")]
    [InlineData("""{"type":"string","format":"date-time"}""")]
    [InlineData("""{"type":"string","format":"date"}""")]
    [InlineData("""{"type":"string","format":"email"}""")]
    [InlineData("""{"type":"string","format":"uri"}""")]
    [InlineData("""{"type":"string","minLength":12}""")]
    [InlineData("""{"type":"string","maxLength":2}""")]
    [InlineData("""{"type":"integer","minimum":5}""")]
    [InlineData("""{"type":"integer","exclusiveMinimum":5,"maximum":7}""")]
    [InlineData("""{"type":"number","minimum":-10,"maximum":-2}""")]
    [InlineData("""{"type":"integer","multipleOf":7,"minimum":10}""")]
    [InlineData("""{"type":"array","items":{"type":"string"},"minItems":2}""")]
    [InlineData("""{"type":["null","string"]}""")]
    [InlineData("""{"oneOf":[{"type":"string"},{"type":"integer"}]}""")]
    [InlineData("""{"allOf":[{"type":"object","properties":{"a":{"type":"string"}},"required":["a"]},{"type":"object","properties":{"b":{"type":"integer"}},"required":["b"]}]}""")]
    [InlineData("""{"$defs":{"money":{"type":"number","minimum":1}},"type":"object","properties":{"price":{"$ref":"#/$defs/money"}},"required":["price"]}""")]
    [InlineData("""{"type":"object","properties":{"tags":{"type":"array","items":{"type":"object","properties":{"k":{"type":"string"}}}}}}""")]
    public void Generated_examples_validate_against_their_schema(string schema)
    {
        var result = Gen(schema);
        Assert.True(result.Verified, result.Example?.ToJsonString());
    }

    [Fact]
    public void A_recursive_schema_terminates_and_a_remote_reference_is_not_followed()
    {
        Assert.NotNull(Gen("""{"$defs":{"n":{"type":"object","properties":{"next":{"$ref":"#/$defs/n"}}}},"$ref":"#/$defs/n"}""").Example);
        Assert.Null(Gen("""{"$ref":"https://example.com/other.json"}""").Example);
    }

    [Fact]
    public void A_schema_that_would_expand_to_an_enormous_sample_is_cut_short_and_not_called_verified()
    {
        // Eight levels of definitions, each with 50 properties that all reference the next level: 50^8 values if followed in full.
        var defs = string.Join(",", Enumerable.Range(0, 8).Select(i =>
            $"\"d{i}\":{{\"type\":\"object\",\"properties\":{{{string.Join(",", Enumerable.Range(0, 50).Select(p => $"\"p{p}\":{{\"$ref\":\"#/$defs/d{i + 1}\"}}"))}}}}}"));
        var schema = $$"""{"$defs":{ {{defs}},"d8":{"type":"string"} },"$ref":"#/$defs/d0"}""";
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var result = Gen(schema);
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(5), $"took {watch.Elapsed}");
        Assert.False(result.Verified);
        Assert.True((result.Example?.ToJsonString().Length ?? 0) < 1_000_000);
    }

    [Fact]
    public void A_catastrophic_pattern_is_never_run()
    {
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var result = Gen("""{"type":"string","pattern":"^(a+)+$","examples":["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa!"]}""");
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(2), $"took {watch.Elapsed}");
        Assert.False(result.Verified);   // shown as unverified rather than evaluated
        Assert.Equal("schema", result.Source);
    }

    [Theory]
    [InlineData("""{"type":"integer","minimum":2.5}""")]
    [InlineData("""{"type":"integer","multipleOf":7,"minimum":1,"maximum":20}""")]
    [InlineData("""{"type":"integer","exclusiveMinimum":2.5,"exclusiveMaximum":4.5}""")]
    [InlineData("""{"allOf":[{"$ref":"#/$defs/x"}],"$defs":{"x":{"type":"string"}}}""")]
    [InlineData("""{"oneOf":[{"type":"string"}],"properties":{"a":{"$ref":"#/oneOf/0"}}}""")]
    public void Bounds_and_array_pointers_are_honoured(string schema) => Assert.True(Gen(schema).Verified);

    [Fact]
    public void A_pattern_cannot_be_generated_so_the_example_is_not_called_verified()
    {
        var result = Gen("""{"type":"string","pattern":"^[A-Z]{3}-\\d{4}$"}""");
        Assert.False(result.Verified);
    }

    // ---- endpoints ---------------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task Example_endpoint_returns_a_verified_sample_and_404_for_unknown_contracts()
    {
        using var factory = new Factory(false, null);
        await Add(factory, "orders.order-submitted", "1.0", File.ReadAllText(RepoFile("contracts/orders/order-submitted/1.0.json")));
        var client = factory.CreateClient();
        var json = await client.GetFromJsonAsync<JsonElement>("/contracts/orders.order-submitted/1.0/example");
        Assert.True(json.GetProperty("verified").GetBoolean());
        Assert.Equal("generated", json.GetProperty("source").GetString());
        Assert.True(json.GetProperty("example").TryGetProperty("orderId", out _));
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/contracts/orders.order-submitted/9.9/example")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync("/contracts/Not_A_Name/1.0/example")).StatusCode);
    }

    [Fact]
    public async Task Changes_lists_versions_in_numeric_order_with_a_summary_and_compatibility_output()
    {
        using var factory = new Factory(false, null);
        await Add(factory, "orders.thing", "1.10", V110);
        await Add(factory, "orders.thing", "1.0", V10);
        await Add(factory, "orders.thing", "1.2", V12);
        var json = await factory.CreateClient().GetFromJsonAsync<JsonElement>("/contracts/orders.thing/changes");
        var versions = json.GetProperty("versions").EnumerateArray().ToList();
        Assert.Equal(["1.0", "1.2", "1.10"], versions.Select(v => v.GetProperty("version").GetString()));
        Assert.Equal(JsonValueKind.Null, versions[0].GetProperty("compatibility").ValueKind);

        var second = versions[1];
        Assert.Equal("1.0", second.GetProperty("previous").GetString());
        Assert.Equal(["total"], second.GetProperty("summary").GetProperty("propertiesAdded").EnumerateArray().Select(x => x.GetString()));
        Assert.Equal(["note"], second.GetProperty("summary").GetProperty("propertiesRemoved").EnumerateArray().Select(x => x.GetString()));
        Assert.Equal(["total"], second.GetProperty("summary").GetProperty("requiredAdded").EnumerateArray().Select(x => x.GetString()));
        var findings = second.GetProperty("compatibility").GetProperty("findings").EnumerateArray().ToList();
        Assert.Contains(findings, f => f.GetProperty("code").GetString() == "required-added" && f.GetProperty("direction").GetString() == "backward");
        Assert.Equal("incompatible", second.GetProperty("compatibility").GetProperty("verdict").GetString());

        Assert.Equal(HttpStatusCode.NotFound, (await factory.CreateClient().GetAsync("/contracts/orders.nothing/changes")).StatusCode);
    }

    private sealed class UnderPrefix : IStartupFilter
    {
        public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next) => app => { app.UsePathBase("/registry"); next(app); };
    }

    [Fact]
    public async Task The_ui_redirect_stays_inside_a_reverse_proxys_path_prefix()
    {
        using var factory = new Factory(false, "true").WithWebHostBuilder(b => b.ConfigureServices(s => s.AddTransient<IStartupFilter, UnderPrefix>()));
        var client = factory.CreateClient(new WebApplicationFactoryClientOptions { AllowAutoRedirect = false });
        Assert.Equal("/registry/catalog/", (await client.GetAsync("/registry/catalog")).Headers.Location?.ToString());
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/registry/catalog/")).StatusCode);
    }

    [Fact]
    public async Task The_new_endpoints_follow_the_registrys_read_rules()
    {
        using var factory = new Factory(true, null);
        await Add(factory, "orders.thing", "1.0", V10);
        await Add(factory, "payments.thing", "1.0", V10);
        var paths = new[] { "/contracts/orders.thing/1.0/example", "/contracts/orders.thing/changes", "/contracts/payments.thing/1.0/example", "/contracts/payments.thing/changes" };

        foreach (var path in paths)
            Assert.Equal(HttpStatusCode.Unauthorized, (await factory.CreateClient().GetAsync(path)).StatusCode);

        var reader = WithToken(factory, "contracts:read", "orders");
        Assert.Equal(HttpStatusCode.OK, (await reader.GetAsync(paths[0])).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await reader.GetAsync(paths[1])).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await reader.GetAsync(paths[2])).StatusCode);   // another namespace
        Assert.Equal(HttpStatusCode.Forbidden, (await reader.GetAsync(paths[3])).StatusCode);

        var publisher = WithToken(factory, "contracts:publish", "orders");   // publish does not imply read
        Assert.Equal(HttpStatusCode.Forbidden, (await publisher.GetAsync(paths[0])).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await publisher.GetAsync(paths[1])).StatusCode);

        Assert.Equal(HttpStatusCode.OK, (await WithToken(factory, "contracts:manage", "*").GetAsync(paths[2])).StatusCode);
    }

    // ---- the optional UI ---------------------------------------------------------------------------------------------------------------

    [Theory]
    [InlineData(null)]
    [InlineData("false")]
    public async Task A_headless_registry_serves_no_ui(string? setting)
    {
        using var factory = new Factory(false, setting);
        var client = factory.CreateClient(new WebApplicationFactoryClientOptions { AllowAutoRedirect = false });
        foreach (var path in new[] { "/catalog", "/catalog/", "/catalog/catalog.js", "/catalog/catalog.css", "/catalog/index.html" })
            Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync(path)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/contracts")).StatusCode);   // the API is unaffected
    }

    [Fact]
    public async Task An_unusable_setting_fails_startup_instead_of_guessing()
    {
        using var factory = new Factory(false, "yes please");
        await Assert.ThrowsAnyAsync<Exception>(async () => { using var _ = factory.CreateClient(); await Task.CompletedTask; });
    }

    [Fact]
    public async Task The_ui_is_served_with_a_strict_content_security_policy()
    {
        using var factory = new Factory(false, "true");
        var client = factory.CreateClient(new WebApplicationFactoryClientOptions { AllowAutoRedirect = false });
        Assert.Equal("/catalog/", (await client.GetAsync("/catalog")).Headers.Location?.ToString());
        foreach (var (path, type) in new[] { ("/catalog/", "text/html"), ("/catalog/index.html", "text/html"), ("/catalog/catalog.js", "text/javascript"), ("/catalog/catalog.css", "text/css") })
        {
            var response = await client.GetAsync(path);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal(type, response.Content.Headers.ContentType?.MediaType);
            var csp = response.Headers.GetValues("Content-Security-Policy").Single();
            Assert.Contains("default-src 'none'", csp);
            Assert.Contains("script-src 'self'", csp);
            Assert.DoesNotContain("unsafe", csp);
            Assert.DoesNotContain("*", csp);
            Assert.Contains("frame-ancestors 'none'", csp);
            Assert.Equal("nosniff", response.Headers.GetValues("X-Content-Type-Options").Single());
            Assert.Equal("no-referrer", response.Headers.GetValues("Referrer-Policy").Single());
        }
    }

    [Fact]
    public async Task The_ui_files_use_no_inline_code_and_no_unsafe_dom_apis()
    {
        using var factory = new Factory(false, "true");
        var client = factory.CreateClient();
        var html = await client.GetStringAsync("/catalog/");
        var js = await client.GetStringAsync("/catalog/catalog.js");
        Assert.DoesNotMatch(new Regex(@"<script(?![^>]*\bsrc=)", RegexOptions.IgnoreCase), html);   // only external scripts
        Assert.DoesNotMatch(new Regex(@"\son[a-z]+\s*=", RegexOptions.IgnoreCase), html);            // no inline handlers
        Assert.DoesNotContain("<style", html, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("style=", html, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotMatch(new Regex(@"https?://", RegexOptions.IgnoreCase), html);                // nothing is loaded from elsewhere
        foreach (var banned in new[] { "innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function", "localStorage", "sessionStorage", "document.cookie" })
            Assert.DoesNotContain(banned, js);
    }

    [Fact]
    public async Task With_authentication_on_the_ui_files_are_public_but_hold_no_contract_data_and_the_data_stays_protected()
    {
        using var factory = new Factory(true, "true");
        await Add(factory, "orders.secret-thing", "1.0", """{"type":"object","description":"INTERNAL-ONLY-MARKER"}""");
        var anonymous = factory.CreateClient();

        foreach (var path in new[] { "/catalog/", "/catalog/catalog.js", "/catalog/catalog.css" })
        {
            var response = await anonymous.GetAsync(path);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            var text = await response.Content.ReadAsStringAsync();
            Assert.DoesNotContain("INTERNAL-ONLY-MARKER", text);
            Assert.DoesNotContain("secret-thing", text);
        }
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.GetAsync("/contracts")).StatusCode);

        // The token is only ever sent as a header by the page's own code; the server never echoes it.
        var client = WithToken(factory, "contracts:read", "orders");
        var response2 = await client.GetAsync("/contracts");
        Assert.DoesNotContain(client.DefaultRequestHeaders.Authorization!.Parameter!, await response2.Content.ReadAsStringAsync());
    }
}
