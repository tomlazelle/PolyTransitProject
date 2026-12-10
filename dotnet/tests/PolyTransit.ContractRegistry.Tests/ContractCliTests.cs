using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.ContractCli;
using PolyTransit.ContractRegistry.Api.Persistence;

namespace PolyTransit.ContractRegistry.Tests;

public sealed class ContractCliTests : IDisposable
{
    private sealed class Factory(string mode) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?> { ["Compatibility:Mode"] = mode, ["Auth:Mode"] = "Disabled" }));
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"contracts-{Guid.NewGuid():N}");
    private readonly Factory _factory = new("backward");

    public void Dispose()
    {
        _factory.Dispose();
        if (Directory.Exists(_root)) Directory.Delete(_root, true);
    }

    private void Write(string relative, string json)
    {
        var path = Path.Combine(_root, relative);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllText(path, json);
    }

    private static string Schema(string id, string extraRequired = "") =>
        $$$$"""{"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"{{{{id}}}}","type":"object","additionalProperties":false,"required":["id"{{{{extraRequired}}}}],"properties":{"id":{"type":"string"},"note":{"type":"string"}}}""";

    private async Task<(int Code, string Out, string Err)> Run(HttpClient? http, params string[] args)
    {
        var o = new StringWriter();
        var e = new StringWriter();
        var code = await ContractCliApp.RunAsync([..args, "--contracts", _root], o, e, http, default);
        return (code, o.ToString(), e.ToString());
    }

    [Fact]
    public async Task Lint_accepts_good_files_and_reports_malformed_ones_without_a_registry()
    {
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        Assert.Equal(0, (await Run(null, "lint")).Code);

        Write("shop/bad-json/1.0.json", "{ nope");
        Write("shop/wrong-id/1.0.json", Schema("shop.something-else:1.0"));
        Write("shop/bad-schema/1.0.json", """{"type":"not-a-type"}""");
        Write("loose.json", "{}");
        var (code, output, _) = await Run(null, "lint");
        Assert.Equal(1, code);
        Assert.Contains("Not valid JSON", output);
        Assert.Contains("""$id is "shop.something-else:1.0" but the file defines 'shop.wrong-id:1.0'""", output);
        Assert.Contains("Invalid JSON Schema 2020-12", output);
        Assert.Contains("must be at <domain>/<message-name>/<version>.json", output);
        Assert.Contains("shop.order:1.0  [ok]", output);
    }

    [Fact]
    public async Task The_repository_contracts_pass_lint()
    {
        var dir = AppContext.BaseDirectory;
        while (dir is not null && !Directory.Exists(Path.Combine(dir, "contracts"))) dir = Path.GetDirectoryName(dir);
        var o = new StringWriter();
        Assert.Equal(0, await ContractCliApp.RunAsync(["lint", "--contracts", Path.Combine(dir!, "contracts")], o, new StringWriter(), null, default));
    }

    [Fact]
    public async Task Unavailable_registry_exits_3_and_a_missing_url_is_a_usage_error()
    {
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        var down = new HttpClient(new ThrowingHandler()) { BaseAddress = new Uri("http://registry.invalid/") };
        var (code, _, err) = await Run(down, "publish");
        Assert.Equal(3, code);
        Assert.Contains("registry is unavailable", err);

        Environment.SetEnvironmentVariable("POLYTRANSIT_REGISTRY_URL", null);
        Assert.Equal(2, (await Run(null, "publish")).Code);
    }

    private sealed class ThrowingHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) =>
            throw new HttpRequestException("connection refused");
    }

    [Fact]
    public async Task Publish_is_idempotent_and_dry_run_stores_nothing()
    {
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        var http = _factory.CreateClient();

        var dry = await Run(http, "publish", "--dry-run");
        Assert.Equal(0, dry.Code);
        Assert.Contains("[wouldCreate]", dry.Out);
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/contracts/shop.order/1.0")).StatusCode);

        Assert.Contains("[created]", (await Run(http, "publish")).Out);
        Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/contracts/shop.order/1.0")).StatusCode);
        var again = await Run(http, "publish");
        Assert.Equal(0, again.Code);
        Assert.Contains("[alreadyPublished]", again.Out);
    }

    [Fact]
    public async Task Verify_passes_only_when_every_file_is_published_with_identical_content_and_prints_the_registry_hash()
    {
        var http = _factory.CreateClient();
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));

        var before = await Run(http, "verify");                       // nothing published yet
        Assert.Equal(1, before.Code);
        Assert.Contains("[missing]", before.Out);

        var published = await Run(http, "publish", "--json");
        var hash = JsonDocument.Parse(published.Out).RootElement.GetProperty("results")[0].GetProperty("hash").GetString();
        Assert.StartsWith("sha256:", hash);

        var verified = await Run(http, "verify");
        Assert.Equal(0, verified.Code);
        Assert.Contains("[verified]", verified.Out);
        Assert.Contains($"hash {hash}", verified.Out);

        // The file is edited after publication (not allowed: the version is immutable).
        Write("shop/order/1.0.json", Schema("shop.order:1.0", ",\"note\""));
        var edited = await Run(http, "verify");
        Assert.Equal(1, edited.Code);
        Assert.Contains("[mismatch]", edited.Out);
        Assert.Contains($"hash {hash}", edited.Out);                    // the registry's, so the pipeline can show what is live
    }

    [Fact]
    public async Task A_dry_run_reports_the_same_hash_that_publish_then_stores()
    {
        var http = _factory.CreateClient();
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        var dry = JsonDocument.Parse((await Run(http, "publish", "--dry-run", "--json")).Out).RootElement.GetProperty("results")[0];
        Assert.Equal("wouldCreate", dry.GetProperty("status").GetString());
        var real = JsonDocument.Parse((await Run(http, "publish", "--json")).Out).RootElement.GetProperty("results")[0];
        Assert.Equal(dry.GetProperty("hash").GetString(), real.GetProperty("hash").GetString());   // what a dry run says is what is stored
    }

    [Fact]
    public async Task An_incompatible_version_fails_publish_validate_and_compatibility_and_stores_nothing()
    {
        var http = _factory.CreateClient();
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        Assert.Equal(0, (await Run(http, "publish")).Code);

        Write("shop/order/2.0.json", Schema("shop.order:2.0", ",\"note\""));
        var compat = await Run(http, "compatibility");
        Assert.Equal(1, compat.Code);
        Assert.Contains("[incompatible]", compat.Out);
        Assert.Contains("required-added", compat.Out);
        Assert.Contains("compared with 1.0", compat.Out);

        var validate = await Run(http, "validate");
        Assert.Equal(1, validate.Code);
        Assert.Contains("[incompatible]", validate.Out);

        var publish = await Run(http, "publish");
        Assert.Equal(1, publish.Code);
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/contracts/shop.order/2.0")).StatusCode);

        // diff reports the same findings but is informational
        var diff = await Run(http, "diff");
        Assert.Equal(0, diff.Code);
        Assert.Contains("required-added", diff.Out);
    }

    [Fact]
    public async Task Compatible_versions_pass_and_published_content_cannot_change()
    {
        var http = _factory.CreateClient();
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        await Run(http, "publish");
        Write("shop/order/1.1.json", Schema("shop.order:1.1"));
        var ok = await Run(http, "compatibility");
        Assert.Equal(0, ok.Code);
        Assert.Contains("shop.order:1.1  [compatible]", ok.Out);
        Assert.Contains("shop.order:1.0  [published]", ok.Out);

        Write("shop/order/1.0.json", Schema("shop.order:1.0", ",\"note\""));
        var changed = await Run(http, "compatibility");
        Assert.Equal(1, changed.Code);
        Assert.Contains("[conflict]", changed.Out);
    }

    [Fact]
    public async Task Json_output_is_machine_readable()
    {
        var http = _factory.CreateClient();
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        await Run(http, "publish");
        Write("shop/order/2.0.json", Schema("shop.order:2.0", ",\"note\""));

        var (code, output, _) = await Run(http, "compatibility", "--json");
        Assert.Equal(1, code);
        using var doc = JsonDocument.Parse(output);
        Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
        var bad = doc.RootElement.GetProperty("results").EnumerateArray().Single(r => r.GetProperty("contract").GetString() == "shop.order:2.0");
        Assert.Equal("incompatible", bad.GetProperty("status").GetString());
        Assert.Equal("required-added", bad.GetProperty("compatibility").GetProperty("findings")[0].GetProperty("code").GetString());
    }

    [Fact]
    public async Task Versions_are_processed_in_numeric_order()
    {
        var http = _factory.CreateClient();
        Write("shop/order/1.9.json", Schema("shop.order:1.9"));
        Write("shop/order/1.10.json", Schema("shop.order:1.10", ",\"note\""));
        var (code, output, _) = await Run(http, "publish");
        Assert.Equal(1, code);
        Assert.Contains("shop.order:1.10  [incompatible]", output);
        Assert.Equal(HttpStatusCode.OK, (await http.GetAsync("/contracts/shop.order/1.9")).StatusCode);
    }

    [Fact]
    public async Task Publish_refuses_to_start_when_any_file_is_malformed()
    {
        var http = _factory.CreateClient();
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        Write("shop/broken/1.0.json", "{ nope");
        Assert.Equal(1, (await Run(http, "publish")).Code);
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/contracts/shop.order/1.0")).StatusCode);
    }

    [Fact]
    public async Task A_new_contract_and_its_incompatible_next_version_in_one_change_is_caught_everywhere()
    {
        var http = _factory.CreateClient();
        Write("shop/fresh/1.0.json", Schema("shop.fresh:1.0"));
        Write("shop/fresh/2.0.json", Schema("shop.fresh:2.0", ",\"note\""));

        foreach (var command in new[] { new[] { "compatibility" }, ["validate"], ["publish", "--dry-run"] })
        {
            var (code, output, _) = await Run(http, command);
            Assert.True(code == 1, string.Join(' ', command) + "\n" + output);
            Assert.Contains("shop.fresh:2.0  [incompatible]", output);
            Assert.Contains("compared with 1.0", output);
        }
        Assert.Equal(HttpStatusCode.NotFound, (await http.GetAsync("/contracts/shop.fresh/1.0")).StatusCode);
        Assert.Equal(1, (await Run(http, "publish")).Code); // the real publish agrees
    }

    [Fact]
    public async Task Server_errors_exit_3_not_1()
    {
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        var http = new HttpClient(new StatusHandler(HttpStatusCode.ServiceUnavailable)) { BaseAddress = new Uri("http://registry.invalid/") };
        foreach (var command in new[] { "publish", "compatibility", "validate" })
            Assert.Equal(3, (await Run(http, command)).Code);
    }

    private sealed class StatusHandler(HttpStatusCode status) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) =>
            Task.FromResult(new HttpResponseMessage(status) { Content = new StringContent("busy") });
    }

    private HttpClient Authed(RegistryAuthTests.Factory factory, string? scope, string? namespaces)
    {
        var client = factory.CreateClient();
        if (scope is not null)
        {
            var spec = JsonSerializer.Serialize(new { state = "valid", scope, namespaces });
            client.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue(
                "Bearer", RegistryAuthTests.Token(JsonDocument.Parse(spec).RootElement));
        }
        return client;
    }

    [Fact]
    public async Task Credentials_are_honoured_rejected_with_3_and_namespace_denials_are_per_file_failures()
    {
        using var secured = new RegistryAuthTests.Factory();
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));

        // no token: the registry cannot be used
        var (code, _, err) = await Run(Authed(secured, null, null), "publish");
        Assert.Equal(3, code);
        Assert.Contains("rejected the credentials", err);

        // a token for another namespace: a failed check, not an outage
        var (denied, output, _) = await Run(Authed(secured, "contracts:publish contracts:read", "payments"), "publish");
        Assert.Equal(1, denied);
        Assert.Contains("shop.order:1.0  [forbidden]", output);
        Assert.Contains("namespace 'shop'", output);

        // a token without the read scope cannot list published contracts
        Assert.Equal(3, (await Run(Authed(secured, "contracts:publish", "shop"), "compatibility")).Code);

        // reading a contract in another namespace is denied per file, not treated as "new"
        var (readDenied, deniedOut, _) = await Run(Authed(secured, "contracts:read", "payments"), "compatibility");
        Assert.Equal(1, readDenied);
        Assert.Contains("shop.order:1.0  [forbidden]", deniedOut);

        // the right token publishes
        var good = Authed(secured, "contracts:publish contracts:read", "shop");
        Assert.Equal(0, (await Run(good, "publish")).Code);
        Assert.Equal(0, (await Run(good, "compatibility")).Code);
    }

    [Fact]
    public async Task An_unreadable_token_file_is_a_usage_error()
    {
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        Assert.Equal(2, (await Run(null, "publish", "--registry-url", "http://localhost:1", "--token-file", _root)).Code); // a directory
        Assert.Equal(2, (await Run(null, "publish", "--registry-url", "http://localhost:1", "--token-file", "/nonexistent/token")).Code);
    }

    [Fact]
    public async Task A_malformed_registry_url_is_a_usage_error()
    {
        Write("shop/order/1.0.json", Schema("shop.order:1.0"));
        Assert.Equal(2, (await Run(null, "publish", "--registry-url", "not-a-url")).Code);
        Assert.Equal(2, (await Run(null, "publish", "--registry-url", "ftp://host")).Code);
    }

    [Fact]
    public async Task Non_string_dialect_or_id_is_a_lint_error_not_a_crash()
    {
        Write("shop/odd/1.0.json", """{"$schema":42,"$id":7,"type":"object"}""");
        var (code, output, _) = await Run(null, "lint", "--json");
        Assert.Equal(1, code);
        using var doc = JsonDocument.Parse(output);
        Assert.False(doc.RootElement.GetProperty("ok").GetBoolean());
    }

    [Fact]
    public async Task Number_spelling_counts_as_different_published_content()
    {
        var http = _factory.CreateClient();
        Write("shop/order/1.0.json", """{"type":"object","properties":{"n":{"type":"number","minimum":1}}}""");
        await Run(http, "publish");
        Write("shop/order/1.0.json", """{"type":"object","properties":{"n":{"type":"number","minimum":1.0}}}""");
        var (code, output, _) = await Run(http, "compatibility");
        Assert.Equal(1, code);
        Assert.Contains("[conflict]", output);
    }

    [Theory]
    [InlineData("frobnicate")]
    [InlineData("lint --bogus")]
    [InlineData("lint --mode sideways")]
    [InlineData("lint --dry-run")]
    public async Task Usage_errors_exit_2(string commandLine)
    {
        Assert.Equal(2, (await Run(null, commandLine.Split(' '))).Code);
    }
}
