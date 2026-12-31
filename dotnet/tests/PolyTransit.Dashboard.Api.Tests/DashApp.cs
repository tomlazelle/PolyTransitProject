using Microsoft.AspNetCore.Hosting;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Dashboard.Api.Audit;
using PolyTransit.Dashboard.Audit;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>The dashboard host under test, wired to a <see cref="FakeIdp"/>. Cookies are kept by the client, so a signed-in client stays signed in.</summary>
public sealed class DashApp : IAsyncDisposable
{
    public static readonly Uri Base = new("https://localhost");

    private readonly WebApplicationFactory<Program> _factory;

    public HttpClient Client { get; }
    public FakeIdp Idp { get; }
    public IServiceProvider Services => _factory.Services;
    public InMemoryAuditTrail Audit { get; } = new();
    public TestSensitiveEndpoints Sensitive { get; } = new();

    private DashApp(FakeIdp idp, Dictionary<string, string?> settings, TimeProvider? clock, Action<IServiceCollection>? configureServices, string? webRoot)
    {
        Idp = idp;
        _factory = new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
        {
            foreach (var (k, v) in settings) if (v is not null) b.UseSetting(k, v);
            if (webRoot is not null) b.UseWebRoot(webRoot);
            b.ConfigureTestServices(services =>
            {
                if (clock is not null) services.AddSingleton(clock);
                services.RemoveAll<IAuditTrail>();
                services.RemoveAll<IAuditRetention>();
                services.AddSingleton<IAuditTrail>(Audit);
                services.AddSingleton<IAuditRetention>(Audit);
                services.AddSingleton<IDashboardEndpointModule>(Sensitive);
                configureServices?.Invoke(services);
            });
        });
        Client = _factory.CreateClient(new WebApplicationFactoryClientOptions { AllowAutoRedirect = false, BaseAddress = Base, HandleCookies = true });
    }

    public static Dictionary<string, string?> Settings(FakeIdp idp, string? refresh = null, string? requestsPerMinute = null) => new()
    {
        ["Dashboard:Auth:Authority"] = idp.Authority,
        ["Dashboard:Auth:RequireHttpsMetadata"] = "false",
        ["Dashboard:Auth:ClientId"] = FakeIdp.ClientId,
        ["Dashboard:Auth:ClientSecret"] = FakeIdp.ClientSecret,
        ["Dashboard:Auth:RoleClaim"] = "groups",
        ["Dashboard:Auth:RoleMap:viewer:0"] = "ops-viewers",
        ["Dashboard:Auth:RoleMap:payload-reader:0"] = "ops-payload",
        ["Dashboard:Auth:RoleMap:replayer:0"] = "ops-replayers",
        ["Dashboard:Auth:RoleMap:contract-publisher:0"] = "ops-publishers",
        ["Dashboard:Auth:RoleMap:audit-reader:0"] = "ops-audit",
        ["Dashboard:Auth:RoleMap:repairer:0"] = "ops-repairers",
        ["Dashboard:Auth:RoleRefreshInterval"] = refresh,
        ["Dashboard:Audit:ConnectionString"] = "Host=localhost;Database=audit;Username=dashboard;Password=audit-db-password",
        ["Dashboard:Audit:RetentionConnectionString"] = "Host=localhost;Database=audit;Username=retention;Password=audit-retention-password",
        ["Dashboard:Audit:RetentionDays"] = "365",
        ["Dashboard:Audit:Keys:k1"] = Convert.ToBase64String(Enumerable.Range(1, 32).Select(i => (byte)i).ToArray()),
        ["Dashboard:Audit:CurrentKeyId"] = "k1",
        ["Dashboard:Limits:RequestsPerMinute"] = requestsPerMinute,
        ["Dashboard:Environments:0:Name"] = "prod",
        ["Dashboard:Environments:0:Providers:0:Type"] = "rabbitmq",
        ["Dashboard:Environments:0:Providers:0:AmqpUri"] = "amqp://user:amqp-secret-value@localhost:5672/",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Id"] = "orders-error",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Kind"] = "event",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Queue"] = "billing.OrderPlaced._error",
        ["Dashboard:Environments:1:Name"] = "staging",
        ["Dashboard:Environments:1:Roles:0"] = "replayer",
        ["Dashboard:Environments:1:Providers:0:Type"] = "rabbitmq",
        ["Dashboard:Environments:1:Providers:0:AmqpUri"] = "amqp://user:amqp-secret-value@localhost:5672/",
        ["Dashboard:Environments:1:Providers:0:AllowReplay"] = "true",
        ["Dashboard:Environments:1:Providers:0:Destinations:0:Id"] = "orders-invalid",
        ["Dashboard:Environments:1:Providers:0:Destinations:0:Kind"] = "event",
        ["Dashboard:Environments:1:Providers:0:Destinations:0:Queue"] = "billing.OrderPlaced._invalid",
    };

    public static DashApp Create(FakeIdp idp, Action<Dictionary<string, string?>>? tune = null, TimeProvider? clock = null, Action<IServiceCollection>? configureServices = null, string? webRoot = null)
    {
        var settings = Settings(idp);
        tune?.Invoke(settings);
        return new DashApp(idp, settings, clock, configureServices, webRoot);
    }

    /// <summary>Runs the whole authorization-code flow with PKCE against the fake provider and returns the dashboard's reply to the callback.</summary>
    public async Task<HttpResponseMessage> SignInAsync(string returnUrl = "/")
    {
        var login = await Client.GetAsync("/auth/login?returnUrl=" + Uri.EscapeDataString(returnUrl));
        Assert.Equal(HttpStatusCode.Redirect, login.StatusCode);
        using var idpClient = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false });
        var authorize = await idpClient.GetAsync(login.Headers.Location!);
        Assert.Equal(HttpStatusCode.Redirect, authorize.StatusCode);
        var callback = authorize.Headers.Location!;
        return await Client.GetAsync(callback.PathAndQuery);
    }

    public async Task<JsonElement> SessionAsync()
    {
        var response = await Client.GetAsync("/api/session");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return (await response.Content.ReadFromJsonAsync<JsonElement>());
    }

    public async ValueTask DisposeAsync()
    {
        Client.Dispose();
        await _factory.DisposeAsync();
    }
}
