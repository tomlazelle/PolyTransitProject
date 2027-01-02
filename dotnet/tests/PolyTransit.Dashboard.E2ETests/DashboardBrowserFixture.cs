using System.Text;
using Microsoft.AspNetCore.Hosting;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Net.Sockets;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Playwright;
using PolyTransit.Dashboard.Api.Audit;
using PolyTransit.Dashboard.Audit;
using PolyTransit.Messages;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>
/// The whole stack behind one real browser: the dashboard host on a real loopback port (serving the built web app from its web root), a loopback OpenID Connect provider, and a RabbitMQ container.
/// A missing piece is a failure with the command that fixes it, never a skip: a skipped test is not evidence.
/// </summary>
public sealed class DashboardBrowserFixture : IAsyncLifetime
{
    public const string JourneyQueue = "e2e.Journey._error";
    public const string ViewerQueue = "e2e.Viewer._error";
    public const string RedactedSentinel = "4111-1111-1111-1111";

    private readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4-management-alpine").Build();
    private WebApplicationFactory<Program>? _root;
    private WebApplicationFactory<Program>? _factory;
    private IPlaywright? _playwright;
    private X509Certificate2 _certificate = null!;

    public FakeIdp Idp { get; private set; } = null!;
    public InMemoryAuditTrail Audit { get; } = new();
    public IBrowser Browser { get; private set; } = null!;
    public string BaseUrl { get; private set; } = "";

    public async Task InitializeAsync()
    {
        try { await StartAsync(); }
        catch
        {
            await DisposeAsync();   // xUnit does not dispose a fixture whose initialisation failed: do not leave the container and the listeners running
            throw;
        }
    }

    private async Task StartAsync()
    {
        var webRoot = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "src", "PolyTransit.Dashboard.Api", "wwwroot"));
        if (!File.Exists(Path.Combine(webRoot, "index.html")))
            throw new InvalidOperationException($"The web app is not built ({webRoot}). Run `npm ci && npm run build` in dashboard/web first.");

        _certificate = SelfSigned();
        Idp = await FakeIdp.StartAsync();
        await _rabbit.StartAsync();
        await SeedAsync();

        _root = new WebApplicationFactory<Program>();
        var port = FreePort();
        _factory = _root.WithWebHostBuilder(b =>
        {
            foreach (var (k, v) in Settings()) b.UseSetting(k, v);
            b.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, port, l => l.UseHttps(_certificate)));   // the host insists on TLS: its cookies are Secure
            b.ConfigureTestServices(services =>
            {
                services.RemoveAll<IAuditTrail>();
                services.RemoveAll<IAuditRetention>();
                services.AddSingleton<IAuditTrail>(Audit);
                services.AddSingleton<IAuditRetention>(Audit);
            });
        });
        _factory.UseKestrel();   // a real socket: a browser cannot talk to the in-memory test server
        _factory.StartServer();
        BaseUrl = $"https://127.0.0.1:{port}";

        _playwright = await Playwright.CreateAsync();
        try { Browser = await _playwright.Chromium.LaunchAsync(new BrowserTypeLaunchOptions { Headless = true }); }
        catch (PlaywrightException e) when (e.Message.Contains("install", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException("The Playwright browser is not installed. From the test project's bin/<Configuration>/net10.0 folder run `./.playwright/node/linux-x64/node ./.playwright/package/cli.js install chromium` (or `pwsh playwright.ps1 install chromium`).", e);
        }
    }

    public async Task DisposeAsync()
    {
        // Every step runs even if an earlier one throws (a browser that already crashed must not leak the container), and the certificate goes last: the host is still using it until it is disposed.
        var errors = new List<Exception>();
        async Task Step(Func<ValueTask> dispose) { try { await dispose(); } catch (Exception e) { errors.Add(e); } }
        if (Browser is not null) await Step(() => Browser.DisposeAsync());
        await Step(() => { _playwright?.Dispose(); return ValueTask.CompletedTask; });
        if (_factory is not null) await Step(() => _factory.DisposeAsync());
        if (_root is not null) await Step(() => _root.DisposeAsync());
        await Step(() => _rabbit.DisposeAsync());
        if (Idp is not null) await Step(() => Idp.DisposeAsync());
        await Step(() => { _certificate?.Dispose(); return ValueTask.CompletedTask; });
        if (errors.Count > 0) throw new AggregateException(errors);
    }

    /// <summary>A throwaway certificate for the loopback address; the browser is told to accept it, nothing else is.</summary>
    private static X509Certificate2 SelfSigned()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=dashboard-e2e", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        names.AddDnsName("localhost");
        request.CertificateExtensions.Add(names.Build());
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([new Oid("1.3.6.1.5.5.7.3.1")], critical: false));
        using var created = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddDays(1));
        return X509CertificateLoader.LoadPkcs12(created.Export(X509ContentType.Pfx), null);
    }

    private static int FreePort()
    {
        using var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        return ((IPEndPoint)probe.LocalEndpoint).Port;
    }

    private Dictionary<string, string> Settings() => new()
    {
        ["Dashboard:Auth:Authority"] = Idp.Authority,
        ["Dashboard:Auth:RequireHttpsMetadata"] = "false",
        ["Dashboard:Auth:ClientId"] = FakeIdp.ClientId,
        ["Dashboard:Auth:ClientSecret"] = FakeIdp.ClientSecret,
        ["Dashboard:Auth:RoleClaim"] = "groups",
        ["Dashboard:Auth:RoleMap:viewer:0"] = "ops-viewers",
        ["Dashboard:Auth:RoleMap:payload-reader:0"] = "ops-payload",
        ["Dashboard:Auth:RoleMap:replayer:0"] = "ops-replayers",
        ["Dashboard:Auth:RoleMap:repairer:0"] = "ops-repairers",
        ["Dashboard:Auth:RoleMap:audit-reader:0"] = "ops-audit",
        ["Dashboard:Audit:ConnectionString"] = "Host=localhost;Database=audit;Username=dashboard;Password=audit-db-password",
        ["Dashboard:Audit:RetentionConnectionString"] = "Host=localhost;Database=audit;Username=retention;Password=audit-retention-password",
        ["Dashboard:Audit:RetentionDays"] = "365",
        ["Dashboard:Audit:Keys:k1"] = Convert.ToBase64String(Enumerable.Range(1, 32).Select(i => (byte)i).ToArray()),
        ["Dashboard:Audit:CurrentKeyId"] = "k1",
        ["Dashboard:Environments:0:Name"] = "prod",
        ["Dashboard:Environments:0:RedactPaths:0"] = "$.card.number",
        ["Dashboard:Environments:0:Providers:0:Type"] = "rabbitmq",
        ["Dashboard:Environments:0:Providers:0:AmqpUri"] = _rabbit.GetConnectionString(),
        ["Dashboard:Environments:0:Providers:0:AllowReplay"] = "true",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Id"] = "journey",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Kind"] = "event",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Queue"] = JourneyQueue,
        ["Dashboard:Environments:0:Providers:0:Destinations:1:Id"] = "viewer",
        ["Dashboard:Environments:0:Providers:0:Destinations:1:Kind"] = "event",
        ["Dashboard:Environments:0:Providers:0:Destinations:1:Queue"] = ViewerQueue,
    };

    /// <summary>The body of the seeded message: a card number the environment redacts, and markup that must stay inert text.</summary>
    public const string Body = """{"orderId":"o-42","card":{"number":"4111-1111-1111-1111"},"note":"<img src=x onerror=\"window.__pwned=1\">"}""";

    private async Task SeedAsync()
    {
        await using var connection = await new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        foreach (var (failed, original) in new[] { (JourneyQueue, "e2e.Journey"), (ViewerQueue, "e2e.Viewer") })
        {
            await channel.QueueDeclareAsync(original, durable: true, exclusive: false, autoDelete: false);
            await channel.QueueDeclareAsync(failed, durable: true, exclusive: false, autoDelete: false);
            var id = failed == JourneyQueue ? JourneyMessageId : ViewerMessageId;
            var props = new BasicProperties
            {
                ContentType = "application/json",
                MessageId = id,
                Headers = new Dictionary<string, object?>
                {
                    [MessageHeaders.MessageId] = id,
                    [MessageHeaders.MessageType] = "orders.order-submitted",
                    [MessageHeaders.ErrorReason] = "Handler failed: boom",
                    [MessageHeaders.RetryCount] = "4",
                    [MessageHeaders.OriginalQueue] = original,
                },
            };
            await channel.BasicPublishAsync(string.Empty, failed, mandatory: false, props, Encoding.UTF8.GetBytes(Body));
        }
    }

    public const string JourneyMessageId = "e2e-journey-1";
    public const string ViewerMessageId = "e2e-viewer-1";

    /// <summary>
    /// The number of messages waiting in a queue once it has settled on <paramref name="expected"/>, or what it last was after ten seconds. Looking at RabbitMQ takes messages and puts them back, so a single reading
    /// straight after a look can catch one in flight.
    /// </summary>
    public async Task<int> DepthAsync(string queue, int expected)
    {
        var until = DateTime.UtcNow.AddSeconds(10);
        var depth = await ReadDepthAsync(queue);
        while (depth != expected && DateTime.UtcNow < until) { await Task.Delay(200); depth = await ReadDepthAsync(queue); }
        return depth;
    }

    private async Task<int> ReadDepthAsync(string queue)
    {
        await using var connection = await new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        return (int)(await channel.QueueDeclarePassiveAsync(queue)).MessageCount;
    }
}
