using System.Net.Http.Json;
using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Runtime;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>The same message, one version later: a newer version of the contract appears while a consumer is running.</summary>
[MessageContract("orders.order-submitted", Version = "1.1")]
public sealed record OrderSubmittedV11(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);

/// <summary>Runtime contract refresh against a real broker and a real (in-process) registry that announces publications.</summary>
[Collection("rabbit")]
public class ContractRefreshTests(RabbitMqFixture rabbit) : IAsyncLifetime
{
    private readonly List<IAsyncDisposable> _cleanup = [];

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        foreach (var c in Enumerable.Reverse(_cleanup)) await c.DisposeAsync();
    }

    private sealed class Registry(string amqpUrl) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Auth:Mode"] = "Disabled", ["Notifications:AmqpUrl"] = amqpUrl,
            }));
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    private sealed class Outage(HttpMessageHandler inner) : DelegatingHandler(inner)
    {
        public volatile bool Down;

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) =>
            Down ? throw new HttpRequestException("connection refused") : base.SendAsync(request, ct);
    }

    private sealed class Host_(IHost host, Received received) : IAsyncDisposable
    {
        public IServiceProvider Services => host.Services;
        public Received Received => received;
        public async ValueTask DisposeAsync()
        {
            try { await host.StopAsync(); } catch { /* best-effort */ }
            host.Dispose();
        }
    }

    private async Task<Host_> StartAsync(Registry registry, string prefix, Action<MessagingOptions> configure, HttpClient? http = null)
    {
        var received = new Received();
        var host = Microsoft.Extensions.Hosting.Host.CreateDefaultBuilder()
            .ConfigureLogging(l => l.SetMinimumLevel(LogLevel.Warning))
            .ConfigureServices(s =>
            {
                s.AddSingleton(received);
                s.AddMessaging(o =>
                {
                    o.ApplicationName = $"{prefix}-{Guid.NewGuid():N}"[..24];
                    o.UseContractRegistry("http://registry");
                    o.UseRabbitMq(rabbit.Configure);
                    configure(o);
                });
                s.AddSingleton<IContractRegistryClient>(new HttpContractRegistryClient(http ?? registry.CreateClient()));
            })
            .Build();
        await host.StartAsync();
        var app = new Host_(host, received);
        _cleanup.Add(app);
        return app;
    }

    private static async Task<string> RegisterAsync(HttpClient http, string version)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "..", "contracts", "orders", "order-submitted", "1.0.json");
        var json = (await File.ReadAllTextAsync(Path.GetFullPath(path))).Replace("order-submitted:1.0", $"order-submitted:{version}");
        var response = await http.PostAsJsonAsync("/contracts", new
        {
            name = "orders.order-submitted", version, schemaType = "json-schema", schemaVersion = "2020-12",
            schema = JsonDocument.Parse(json).RootElement,
        });
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("hash").GetString()!;
    }

    private static async Task<bool> UntilAsync(Func<bool> condition)
    {
        for (var i = 0; i < 200; i++)
        {
            if (condition()) return true;
            await Task.Delay(50);
        }
        return false;
    }

    private string AmqpUrl => $"amqp://test:test@{rabbit.Host}:{rabbit.Port}/";

    [Fact]
    public async Task A_version_published_after_startup_is_loaded_from_the_notification_and_then_consumed()
    {
        using var registry = new Registry(AmqpUrl);
        await RegisterAsync(registry.CreateClient(), "1.0");
        var consumer = await StartAsync(registry, "refresh-sub", o =>
        {
            o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().AcceptContractVersions<OrderSubmitted>("1.1").RefreshContractsOnNotification();
        });
        var runtime = consumer.Services.GetRequiredService<MessagingRuntime>();
        Assert.False(runtime.Contracts.TryGet(new ContractIdentity("orders.order-submitted", "1.1"), out _));

        var hash = await RegisterAsync(registry.CreateClient(), "1.1");
        Assert.True(await UntilAsync(() => runtime.Contracts.TryGet(new ContractIdentity("orders.order-submitted", "1.1"), out var d) && d.Hash == hash));

        var producer = await StartAsync(registry, "refresh-pub", o => o.AddPublisher<OrderSubmittedV11>());
        var orderId = Guid.NewGuid();
        await producer.Services.GetRequiredService<IMessagePublisher>().PublishAsync(new OrderSubmittedV11(orderId, 5m, DateTimeOffset.UtcNow));

        Assert.True(await UntilAsync(() => consumer.Received.Messages.Count == 1));
        var message = consumer.Received.Messages.Single();
        Assert.Equal(orderId, message.Message.OrderId);
        Assert.Equal("1.1", message.Contract.Version);
    }

    [Fact]
    public async Task Registering_a_new_version_never_widens_what_a_running_client_accepts_unless_it_was_configured_to()
    {
        using var registry = new Registry(AmqpUrl);
        await RegisterAsync(registry.CreateClient(), "1.0");
        // Notifications and the reconcile are on, but 1.1 is not among the accepted versions of this consumer.
        var app = await StartAsync(registry, "refresh-fixed", o =>
            o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().RefreshContractsOnNotification());
        var runtime = app.Services.GetRequiredService<MessagingRuntime>();
        var v10 = new ContractIdentity("orders.order-submitted", "1.0");
        var v11 = new ContractIdentity("orders.order-submitted", "1.1");
        var before = runtime.Contracts;

        // A second client that DID opt in to 1.1 acts as the signal that the announcement went round: once it has loaded 1.1, the
        // notification was delivered and handled, and the fixed client had the same chance to react.
        var opted = await StartAsync(registry, "refresh-opted", o =>
            o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().AcceptContractVersions<OrderSubmitted>("1.1").RefreshContractsOnNotification());
        await RegisterAsync(registry.CreateClient(), "1.1");
        Assert.True(await UntilAsync(() => opted.Services.GetRequiredService<MessagingRuntime>().Contracts.TryGet(v11, out _)));
        await runtime.ReconcileContractsAsync();                            // and an explicit reconcile as well

        Assert.False(runtime.Contracts.TryGet(v11, out _));                 // 1.1 exists in the registry but this client does not accept it
        Assert.True(runtime.Contracts.TryGet(v10, out _));
        Assert.Same(before, runtime.Contracts);                             // the loaded set was never replaced
    }

    [Fact]
    public async Task A_forced_refresh_loads_a_missed_version_and_a_registry_outage_changes_nothing()
    {
        using var registry = new Registry(AmqpUrl);
        await RegisterAsync(registry.CreateClient(), "1.0");
        var outage = new Outage(registry.Server.CreateHandler());
        var app = await StartAsync(registry, "refresh-force", o =>
            o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().AcceptContractVersions<OrderSubmitted>("1.1"),   // no notifications, no timer
            new HttpClient(outage) { BaseAddress = new Uri("http://localhost/") });
        var runtime = app.Services.GetRequiredService<MessagingRuntime>();
        var v11 = new ContractIdentity("orders.order-submitted", "1.1");

        Assert.Equal(RefreshOutcome.NotFound, (await runtime.RefreshContractAsync(v11)).Outcome);
        var hash = await RegisterAsync(registry.CreateClient(), "1.1");
        var result = await runtime.RefreshContractAsync(v11);
        Assert.Equal((RefreshOutcome.Loaded, hash), (result.Outcome, result.Hash));

        var before = runtime.Contracts;
        outage.Down = true;   // the registry becomes unreachable
        Assert.All(await runtime.ReconcileContractsAsync(), r => Assert.Equal(RefreshOutcome.Unavailable, r.Outcome));
        Assert.Same(before, runtime.Contracts);
        Assert.True(runtime.Contracts.TryGet(v11, out var kept) && kept.Hash == hash);
    }
}
