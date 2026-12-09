using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Api.Services;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Tests;

/// <summary>Registry authorization, driven by /conformance/registry-auth/decisions.json.</summary>
public class RegistryAuthTests
{
    internal const string Key = "test-signing-key-test-signing-key-0123456789";
    internal const string Issuer = "https://issuer.test";
    internal const string Audience = "polytransit-registry";

    internal sealed class Factory(string environment = "Development") : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment(environment);
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Auth:Mode"] = "Jwt", ["Auth:Jwt:SymmetricKey"] = Key, ["Auth:Jwt:Issuer"] = Issuer, ["Auth:Jwt:Audience"] = Audience,
            }));
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    internal static string Token(JsonElement spec)
    {
        var state = spec.GetProperty("state").GetString();
        if (state == "malformed") return "not.a.jwt";
        var claims = new List<Claim> { new("sub", "svc-test") };
        foreach (var name in new[] { "scope", "scp", "namespaces" })
            if (spec.TryGetProperty(name, out var v)) claims.Add(new Claim(name, v.GetString()!));
        var now = DateTime.UtcNow;
        var key = new SymmetricSecurityKey(Encoding.UTF8.GetBytes(state == "wrongKey" ? "another-signing-key-another-signing-key-99" : Key));
        return new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
        {
            Subject = new ClaimsIdentity(claims),
            Issuer = Issuer,
            Audience = state == "wrongAudience" ? "someone-else" : Audience,
            NotBefore = state == "expired" ? now.AddHours(-2) : now.AddMinutes(-1),
            Expires = state == "expired" ? now.AddHours(-1) : now.AddHours(1),
            SigningCredentials = new SigningCredentials(key, SecurityAlgorithms.HmacSha256),
        });
    }

    private static string Dir()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, "conformance", "registry-auth")))
                return Path.Combine(dir.FullName, "conformance", "registry-auth");
        throw new DirectoryNotFoundException("conformance/registry-auth not found");
    }

    public static IEnumerable<object[]> Cases()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Dir(), "decisions.json")));
        foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray())
            yield return [c.GetProperty("name").GetString()!, c.GetRawText()];
    }

    internal static JsonContent Contract(string name, string version = "1.0") => JsonContent.Create(new
    {
        name, version, schemaType = "json-schema", schemaVersion = "2020-12",
        schema = JsonDocument.Parse("""{"type":"object"}""").RootElement,
    });

    private static async Task Seed(Factory factory)
    {
        var repo = factory.Services.GetRequiredService<IContractRepository>();
        foreach (var name in new[] { "orders.order-submitted", "payments.payment-authorized" })
        {
            using var schema = JsonDocument.Parse("""{"type":"object"}""");
            await repo.AddAsync(new ContractDefinition(new ContractIdentity(name, "1.0"), "json-schema", "2020-12",
                schema.RootElement.Clone(), SchemaHasher.Hash(schema.RootElement)), default);
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task Decision(string name, string json)
    {
        _ = name;
        using var doc = JsonDocument.Parse(json);
        var c = doc.RootElement;
        using var factory = new Factory();
        await Seed(factory);
        var client = factory.CreateClient();
        if (c.GetProperty("token").ValueKind == JsonValueKind.Object)
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", Token(c.GetProperty("token")));

        var req = c.GetProperty("request");
        var method = new HttpMethod(req.GetProperty("method").GetString()!);
        var path = req.GetProperty("path").GetString()!;
        var message = new HttpRequestMessage(method, path);
        if (method == HttpMethod.Post)
        {
            message.Content = path.EndsWith("/compatibility")
                ? JsonContent.Create(new { schema = JsonDocument.Parse("""{"type":"object"}""").RootElement })
                : Contract(req.TryGetProperty("contract", out var n) ? n.GetString()! : "orders.x");
        }
        var response = await client.SendAsync(message);

        var expect = c.GetProperty("expect");
        Assert.Equal(expect.GetProperty("status").GetInt32(), (int)response.StatusCode);
        if (expect.TryGetProperty("visible", out var visible))
        {
            var names = (await response.Content.ReadFromJsonAsync<JsonElement>()).EnumerateArray()
                .Select(x => x.GetProperty("name").GetString()!).Order().ToArray();
            Assert.Equal(visible.EnumerateArray().Select(x => x.GetString()!).Order().ToArray(), names);
        }
        if (response.StatusCode == HttpStatusCode.Unauthorized)
            Assert.Contains(response.Headers.WwwAuthenticate, h => h.Scheme == "Bearer");
        if (response.StatusCode == HttpStatusCode.Forbidden)
            Assert.Equal("forbidden", (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
    }

    [Fact]
    public async Task Errors_never_echo_the_token()
    {
        using var factory = new Factory();
        var client = factory.CreateClient();
        var token = Token(JsonDocument.Parse("""{"state":"expired","scope":"contracts:read"}""").RootElement);
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        var response = await client.GetAsync("/contracts");
        Assert.DoesNotContain(token, await response.Content.ReadAsStringAsync());
        Assert.DoesNotContain(token, string.Join(" ", response.Headers.SelectMany(h => h.Value)));
    }

    [Fact]
    public void The_dev_bypass_is_explicit_and_refused_in_production()
    {
        var disabled = new Dictionary<string, string?> { ["Auth:Mode"] = "Disabled" };
        Assert.Contains("refused in the Production environment",
            Assert.Throws<InvalidOperationException>(() => StartWith(disabled, "Production")).Message);
        StartWith(disabled, "Development"); // allowed
    }

    [Theory]
    [InlineData(null, "Auth:Mode is not set")]
    [InlineData("Nope", "Use 'Jwt' or 'Disabled'")]
    public void A_missing_or_unknown_mode_fails_startup(string? mode, string expected)
    {
        var ex = Assert.Throws<InvalidOperationException>(() => StartWith(new Dictionary<string, string?> { ["Auth:Mode"] = mode }));
        Assert.Contains(expected, ex.Message);
    }

    [Theory]
    [InlineData("Auth:Jwt:Audience", "Audience is required")]
    [InlineData("Auth:Jwt:Issuer", "Issuer is required")]
    [InlineData("Auth:Jwt:SymmetricKey", "exactly one of")]
    public void Incomplete_jwt_settings_fail_startup(string remove, string expected)
    {
        var all = new Dictionary<string, string?>
        {
            ["Auth:Mode"] = "Jwt", ["Auth:Jwt:SymmetricKey"] = Key, ["Auth:Jwt:Issuer"] = Issuer, ["Auth:Jwt:Audience"] = Audience,
        };
        all.Remove(remove);
        Assert.Contains(expected, Assert.Throws<InvalidOperationException>(() => StartWith(all)).Message);
    }

    [Fact]
    public void Blank_settings_count_as_absent_so_an_authority_with_an_empty_key_selects_oidc()
    {
        // Passes validation as OIDC (and then fails only because the authority is unreachable at first use, not at startup).
        var settings = new Dictionary<string, string?>
        {
            ["Auth:Mode"] = "Jwt", ["Auth:Jwt:Authority"] = "https://login.example.test/", ["Auth:Jwt:SymmetricKey"] = "  ",
            ["Auth:Jwt:Issuer"] = "", ["Auth:Jwt:Audience"] = Audience,
        };
        StartWith(settings);
        settings["Auth:Jwt:Authority"] = "  ";
        Assert.Contains("exactly one of", Assert.Throws<InvalidOperationException>(() => StartWith(settings)).Message);
    }

    [Theory]
    [InlineData("not a url")]
    [InlineData("ftp://login.example.test")]
    public void A_malformed_authority_fails_startup(string authority) =>
        Assert.Contains("not an http(s) URL", Assert.Throws<InvalidOperationException>(() => StartWith(new Dictionary<string, string?>
        {
            ["Auth:Mode"] = "Jwt", ["Auth:Jwt:Authority"] = authority, ["Auth:Jwt:Audience"] = Audience,
        })).Message);

    [Fact]
    public void An_http_authority_fails_startup_not_the_first_request() =>
        Assert.Throws<InvalidOperationException>(() => StartWith(new Dictionary<string, string?>
        {
            ["Auth:Mode"] = "Jwt", ["Auth:Jwt:Authority"] = "http://login.example.test/", ["Auth:Jwt:Audience"] = Audience,
        }));

    [Fact]
    public void A_short_symmetric_key_fails_startup() =>
        Assert.Contains("32 bytes", Assert.Throws<InvalidOperationException>(() => StartWith(new Dictionary<string, string?>
        {
            ["Auth:Mode"] = "Jwt", ["Auth:Jwt:SymmetricKey"] = "short", ["Auth:Jwt:Issuer"] = Issuer, ["Auth:Jwt:Audience"] = Audience,
        })).Message);

    private sealed class Bare(Dictionary<string, string?> settings, string environment) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment(environment);
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(settings));
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    private static void StartWith(Dictionary<string, string?> settings, string environment = "Development")
    {
        using var f = new Bare(settings, environment);
        _ = f.CreateClient();
    }
}

/// <summary>Startup seeding goes through Program, so it is covered here (and works with authentication on: it is server-local).</summary>
public class StartupSeedingTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"seed-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, true);
    }

    private sealed class Seeded(string root) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Auth:Mode"] = "Jwt", ["Auth:Jwt:SymmetricKey"] = RegistryAuthTests.Key, ["Auth:Jwt:Issuer"] = RegistryAuthTests.Issuer,
                ["Auth:Jwt:Audience"] = RegistryAuthTests.Audience, ["Seeding:Directory"] = root,
            }));
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    [Fact]
    public async Task Contracts_in_the_seed_directory_are_registered_at_startup()
    {
        Directory.CreateDirectory(Path.Combine(_root, "orders", "order-submitted"));
        File.WriteAllText(Path.Combine(_root, "orders", "order-submitted", "1.0.json"), """{"type":"object"}""");
        using var factory = new Seeded(_root);
        var client = factory.CreateClient();
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer",
            RegistryAuthTests.Token(JsonDocument.Parse("""{"state":"valid","scope":"contracts:read","namespaces":"orders"}""").RootElement));
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/contracts/orders.order-submitted/1.0")).StatusCode);
    }
}
