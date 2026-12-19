using System.Net;
using System.Net.Http.Json;
using System.Text;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.ContractRegistry.Api.Persistence;

namespace PolyTransit.ContractRegistry.Tests;

/// <summary>Untrusted input limits (docs/registry-security.md, "Request limits"): what the registry accepts and what it refuses with a 4xx, never a hang or a 500.</summary>
public class RegistryLimitsTests
{
    private sealed class F(Dictionary<string, string?>? extra = null) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder b)
        {
            b.UseEnvironment("Development");
            b.ConfigureAppConfiguration((_, c) =>
            {
                c.AddInMemoryCollection(new Dictionary<string, string?> { ["Auth:Mode"] = "Disabled" });
                if (extra is not null) c.AddInMemoryCollection(extra);
            });
            b.ConfigureServices(s => { s.RemoveAll<IContractRepository>(); s.AddSingleton<IContractRepository, InMemoryContractRepository>(); });
        }
    }

    private static int _n;

    private static async Task<HttpResponseMessage> Post(HttpClient c, string schemaJson, string? name = null, string version = "1.0")
    {
        var body = $"{{\"name\":\"{name ?? $"limits.c{Interlocked.Increment(ref _n)}"}\",\"version\":\"{version}\",\"schemaType\":\"json-schema\",\"schemaVersion\":\"2020-12\",\"schema\":{schemaJson}}}";
        return await c.PostAsync("/contracts", new StringContent(body, Encoding.UTF8, "application/json"));
    }

    [Fact]
    public async Task A_body_over_the_limit_is_413_and_one_under_it_is_accepted()
    {
        using var f = new F();
        var c = f.CreateClient();
        using var big = await Post(c, $"{{\"type\":\"object\",\"description\":\"{new string('a', 1_100_000)}\"}}");
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, big.StatusCode);
        using var ok = await Post(c, $"{{\"type\":\"object\",\"description\":\"{new string('a', 900_000)}\"}}");
        Assert.Equal(HttpStatusCode.Created, ok.StatusCode);
    }

    [Fact]
    public async Task The_body_limit_is_configurable()
    {
        using var f = new F(new() { ["Registry:Limits:MaxBodyBytes"] = "2000" });
        var c = f.CreateClient();
        using var big = await Post(c, $"{{\"type\":\"object\",\"description\":\"{new string('a', 3000)}\"}}");
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, big.StatusCode);
    }

    [Theory]
    [InlineData("MaxSchemaNodes", "0")]
    [InlineData("MaxSchemaNodes", "-5")]
    [InlineData("MaxSchemaNodes", "many")]
    [InlineData("MaxBodyBytes", "0")]
    [InlineData("MaxBodyBytes", "lots")]
    public void An_invalid_limit_fails_startup(string setting, string value)
    {
        using var f = new F(new() { [$"Registry:Limits:{setting}"] = value });
        var ex = Assert.ThrowsAny<Exception>(() => f.CreateClient());
        Assert.Contains($"Registry:Limits:{setting}", ex.ToString());
    }

    [Fact]
    public async Task A_schema_with_too_many_values_is_a_400_before_it_is_validated()
    {
        using var f = new F();
        var c = f.CreateClient();
        using var many = await Post(c, "{\"type\":\"object\",\"properties\":{" + string.Join(",", Enumerable.Range(0, 12000).Select(i => $"\"p{i}\":{{\"type\":\"string\"}}")) + "}}");
        Assert.Equal(HttpStatusCode.BadRequest, many.StatusCode);
        Assert.Contains("Registry:Limits:MaxSchemaNodes", await many.Content.ReadAsStringAsync());
        using var fine = await Post(c, "{\"type\":\"object\",\"properties\":{" + string.Join(",", Enumerable.Range(0, 1000).Select(i => $"\"p{i}\":{{\"type\":\"string\"}}")) + "}}");
        Assert.Equal(HttpStatusCode.Created, fine.StatusCode);
    }

    [Fact]
    public async Task The_same_limit_applies_to_the_compatibility_check()
    {
        using var f = new F(new() { ["Registry:Limits:MaxSchemaNodes"] = "50" });
        var c = f.CreateClient();
        var schema = "{\"type\":\"object\",\"properties\":{" + string.Join(",", Enumerable.Range(0, 100).Select(i => $"\"p{i}\":{{\"type\":\"string\"}}")) + "}}";
        using var r = await c.PostAsync("/contracts/limits.x/compatibility", new StringContent($"{{\"schema\":{schema}}}", Encoding.UTF8, "application/json"));
        Assert.Equal(HttpStatusCode.BadRequest, r.StatusCode);
    }

    [Theory]
    [InlineData(60)]
    [InlineData(1000)]
    [InlineData(20000)]
    public async Task A_deeply_nested_schema_is_a_400_not_a_crash(int depth)
    {
        using var f = new F();
        var c = f.CreateClient();
        using var r = await Post(c, string.Concat(Enumerable.Repeat("{\"type\":\"object\",\"properties\":{\"a\":", depth)) + "{\"type\":\"string\"}" + new string('}', depth * 2));
        Assert.Equal(HttpStatusCode.BadRequest, r.StatusCode);
    }

    [Fact]
    public async Task A_very_long_name_or_version_is_refused_and_path_characters_never_reach_a_file_name()
    {
        using var f = new F();
        var c = f.CreateClient();
        Assert.Equal(HttpStatusCode.BadRequest, (await Post(c, "{\"type\":\"object\"}", name: new string('a', 100_000) + ".b")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await Post(c, "{\"type\":\"object\"}", version: "1." + new string('0', 100))).StatusCode);
        foreach (var name in new[] { "../../etc.passwd", "a.b/../c", "a.b\\u0000", "A.B", "a.b c" })
            Assert.Equal(HttpStatusCode.BadRequest, (await Post(c, "{\"type\":\"object\"}", name: name)).StatusCode);
        Assert.Equal(HttpStatusCode.Created, (await Post(c, "{\"type\":\"object\"}", name: "limits.ok-name")).StatusCode);
    }

    [Fact]
    public async Task Recursive_and_remote_references_are_stored_without_being_followed()
    {
        using var f = new F();
        var c = f.CreateClient();
        var sw = System.Diagnostics.Stopwatch.StartNew();
        Assert.Equal(HttpStatusCode.Created, (await Post(c, "{\"$defs\":{\"a\":{\"$ref\":\"#/$defs/a\"}},\"$ref\":\"#/$defs/a\"}")).StatusCode);
        Assert.Equal(HttpStatusCode.Created, (await Post(c, "{\"$ref\":\"http://127.0.0.1:9/x.json\"}")).StatusCode);
        Assert.Equal(HttpStatusCode.Created, (await Post(c, "{\"type\":\"string\",\"pattern\":\"^(a+)+$\"}")).StatusCode);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(10), $"took {sw.Elapsed}");
    }

    [Fact]
    public async Task Many_concurrent_registrations_all_succeed()
    {
        using var f = new F();
        var c = f.CreateClient();
        var responses = await Task.WhenAll(Enumerable.Range(0, 200).Select(i =>
            c.PostAsync("/contracts", JsonContent.Create(new { name = $"conc.c{i}", version = "1.0", schemaType = "json-schema", schemaVersion = "2020-12", schema = new { type = "object" } }))));
        Assert.All(responses, r => Assert.Equal(HttpStatusCode.Created, r.StatusCode));
    }
}
