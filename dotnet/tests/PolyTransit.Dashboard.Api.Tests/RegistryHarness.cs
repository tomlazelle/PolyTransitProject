extern alias registry;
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
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using PolyTransit.Dashboard.Api.Contracts;
using RegistryPersistence = registry::PolyTransit.ContractRegistry.Api.Persistence;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>The real Contract Registry, in memory, with or without token checks (the same settings its own tests use).</summary>
public sealed class RegistryHost : WebApplicationFactory<registry::Program>
{
    public const string Key = "dashboard-test-signing-key-dashboard-test-0123456789";
    public const string Issuer = "https://issuer.test";
    public const string Audience = "polytransit-registry";

    private readonly bool _jwt;
    private readonly string? _compatibilityMode;
    public RegistryHost(bool jwt = false, string? compatibilityMode = null) => (_jwt, _compatibilityMode) = (jwt, compatibilityMode);

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseEnvironment("Development");
        builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(_jwt
            ? new Dictionary<string, string?> { ["Auth:Mode"] = "Jwt", ["Auth:Jwt:SymmetricKey"] = Key, ["Auth:Jwt:Issuer"] = Issuer, ["Auth:Jwt:Audience"] = Audience }
            : new Dictionary<string, string?> { ["Auth:Mode"] = "Disabled" }));
        if (_compatibilityMode is not null) builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?> { ["Compatibility:Mode"] = _compatibilityMode }));
        builder.ConfigureServices(s =>
        {
            s.RemoveAll<RegistryPersistence.IContractRepository>();
            s.AddSingleton<RegistryPersistence.IContractRepository, RegistryPersistence.InMemoryContractRepository>();
        });
    }

    public static string Token(string scope, string namespaces = "*")
    {
        var now = DateTime.UtcNow;
        return new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
        {
            Subject = new ClaimsIdentity([new Claim("sub", "dashboard"), new Claim("scope", scope), new Claim("namespaces", namespaces)]),
            Issuer = Issuer, Audience = Audience, NotBefore = now.AddMinutes(-1), Expires = now.AddHours(1),
            SigningCredentials = new SigningCredentials(new SymmetricSecurityKey(Encoding.UTF8.GetBytes(Key)), SecurityAlgorithms.HmacSha256),
        });
    }

    /// <summary>Publishes straight to the registry (not through the dashboard), as seed data.</summary>
    public async Task SeedAsync(string name, string version, string schema, string? token = null)
    {
        using var client = CreateClient();
        if (token is not null) client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        var response = await client.PostAsJsonAsync("/contracts", new { name, version, schemaType = "json-schema", schemaVersion = "2020-12", schema = JsonDocument.Parse(schema).RootElement });
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
    }

    /// <summary>What the registry holds: every contract it lists.</summary>
    public async Task<List<(string Name, string Version, string Hash)>> HeldAsync(string? token = null)
    {
        using var client = CreateClient();
        if (token is not null) client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        var all = await client.GetFromJsonAsync<JsonElement>("/contracts");
        return [.. all.EnumerateArray().Select(c => (c.GetProperty("name").GetString()!, c.GetProperty("version").GetString()!, c.GetProperty("hash").GetString()!))];
    }

    public async Task<JsonElement> SchemaOfAsync(string name, string version, string? token = null)
    {
        using var client = CreateClient();
        if (token is not null) client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return (await client.GetFromJsonAsync<JsonElement>($"/contracts/{name}/{version}")).GetProperty("schema").Clone();
    }
}

/// <summary>Sits between the dashboard and the registry: records every request, and can answer instead of the registry.</summary>
public sealed class RegistryTap(HttpMessageHandler inner) : DelegatingHandler(inner)
{
    private readonly object _gate = new();
    private readonly List<Seen> _seen = [];

    public sealed record Seen(HttpMethod Method, string PathAndQuery, string? Authorization, string? Body);

    /// <summary>Returns a response to answer with, or null to let the real registry answer.</summary>
    public Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage?>>? Intercept { get; set; }

    public IReadOnlyList<Seen> Requests { get { lock (_gate) return [.. _seen]; } }

    /// <summary>Requests that could have stored something: every POST that is not a dry run or a compatibility check.</summary>
    public int Writes => Requests.Count(r => r.Method == HttpMethod.Post && r.PathAndQuery == "/contracts");

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
    {
        var body = request.Content is null ? null : await request.Content.ReadAsStringAsync(ct);
        lock (_gate) _seen.Add(new Seen(request.Method, request.RequestUri!.PathAndQuery, request.Headers.Authorization?.ToString(), body));
        if (Intercept is { } intercept && await intercept(request, ct) is { } answer) return answer;
        return await base.SendAsync(request, ct);
    }
}

/// <summary>The dashboard wired to a real registry. Dispose it to stop both.</summary>
public sealed class CatalogApp : IAsyncDisposable
{
    public const string DashboardToken = "dashboard-registry-token-secret";

    public required DashApp App { get; init; }
    public required RegistryHost Registry { get; init; }
    public required RegistryTap Tap { get; init; }
    public HttpClient Client => App.Client;

    public static async Task<CatalogApp> StartAsync(FakeIdp idp, string[] groups, bool registryJwt = false, string? token = null, Action<Dictionary<string, string?>>? tune = null, string? registryMode = null, Action<IServiceCollection>? more = null)
    {
        idp.Groups = [.. groups];
        var registry = new RegistryHost(registryJwt, registryMode);
        _ = registry.Server;   // start it
        var tap = new RegistryTap(registry.Server.CreateHandler());
        var app = DashApp.Create(idp, settings =>
        {
            settings["Dashboard:Environments:0:Registry:BaseUrl"] = "http://registry.test/";
            settings["Dashboard:Environments:0:Registry:AllowInsecureHttp"] = "true";
            settings["Dashboard:Environments:0:Registry:Token"] = token ?? DashboardToken;
            tune?.Invoke(settings);
        }, configureServices: services =>
        {
            services.AddHttpClient(RegistryGateway.ClientName).ConfigurePrimaryHttpMessageHandler(() => tap);
            more?.Invoke(services);
        });
        await app.SignInAsync();
        return new CatalogApp { App = app, Registry = registry, Tap = tap };
    }

    public async Task<HttpResponseMessage> PostAsync(string url, object body)
    {
        var csrf = (await App.SessionAsync()).GetProperty("csrfToken").GetString()!;
        // A body with a known length, as a browser sends one (the size limit is checked from it).
        using var request = new HttpRequestMessage(HttpMethod.Post, url) { Content = new StringContent(JsonSerializer.Serialize(body), Encoding.UTF8, "application/json") };
        request.Headers.Add("X-CSRF-TOKEN", csrf);
        return await Client.SendAsync(request);
    }

    public static string Schema(params string[] optional) =>
        JsonSerializer.Serialize(new Dictionary<string, object>
        {
            ["$schema"] = "https://json-schema.org/draft/2020-12/schema",
            ["type"] = "object",
            ["required"] = new[] { "orderId" },
            // Optional properties are untyped: a typed property added to an open schema narrows what the old version accepted, which the registry rightly calls incompatible.
            ["properties"] = new[] { "orderId" }.Concat(optional).ToDictionary(p => p, p => p == "orderId" ? (object)new { type = "string" } : new { }),
        });

    public static object Publish(string name, string version, string schema, string? expectedHash = null) =>
        new { name, version, schema = JsonDocument.Parse(schema).RootElement, expectedHash };

    public async ValueTask DisposeAsync()
    {
        await App.DisposeAsync();
        await Registry.DisposeAsync();
    }
}
