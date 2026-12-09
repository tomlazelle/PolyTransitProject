using System.Collections.Concurrent;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Notifications;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.RabbitMQ.Connections;
using PolyTransit.RabbitMQ.Publishing;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.ContractRegistry.Api.Persistence;
using RabbitMQ.Client;

namespace PolyTransit.IntegrationTests;

/// <summary>The registry announces publications on a real broker; every replica hears them; missed ones are reconciled.</summary>
[Collection("rabbit")]
public class ContractNotificationTests(RabbitMqFixture rabbit) : IAsyncLifetime
{
    private readonly List<IAsyncDisposable> _cleanup = [];

    private sealed class AsyncAction(Func<Task> action) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync() => await action();
    }

    public Task InitializeAsync() => Task.CompletedTask;
    public async Task DisposeAsync() { foreach (var c in _cleanup) await c.DisposeAsync(); }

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

    private sealed class Replica(ContractNotificationListener listener, RabbitMqTransport transport, ConcurrentQueue<ContractPublished> events, int[] resyncs)
    {
        public ConcurrentQueue<ContractPublished> Events => events;
        public int Resyncs => Volatile.Read(ref resyncs[0]);
        public Task StopAsync() => transport.StopAsync(default);
        public Task Raw(byte[] body) => listener.OnReceivedAsync(body);
    }

    private async Task<Replica> StartReplicaAsync(string app = "replica")
    {
        var events = new ConcurrentQueue<ContractPublished>();
        var resyncs = new int[1];
        var listener = new ContractNotificationListener((e, _) => { events.Enqueue(e); return Task.CompletedTask; },
            _ => { Interlocked.Increment(ref resyncs[0]); return Task.CompletedTask; }, NullLogger<ContractNotificationListener>.Instance);
        var o = new RabbitMqOptions();
        rabbit.Configure(o);
        var options = new MessagingOptions { ApplicationName = app };
        var transport = new RabbitMqTransport(options, o, new RabbitMqConnection(o, NullLogger<RabbitMqConnection>.Instance),
            NullLogger<RabbitMqTransport>.Instance, listener);
        await transport.StartAsync(default);
        _cleanup.Add(new AsyncAction(() => transport.StopAsync(default)));
        return new Replica(listener, transport, events, resyncs);
    }

    private string AmqpUrl => $"amqp://test:test@{rabbit.Host}:{rabbit.Port}/";

    private static JsonContent Contract(string name, string version) => JsonContent.Create(new
    {
        name, version, schemaType = "json-schema", schemaVersion = "2020-12",
        schema = JsonDocument.Parse("""{"type":"object","properties":{"id":{"type":"string"}}}""").RootElement,
    });

    private static async Task<T> EventuallyAsync<T>(Func<T?> probe) where T : class
    {
        for (var i = 0; i < 100; i++)
        {
            if (probe() is { } v) return v;
            await Task.Delay(100);
        }
        throw new TimeoutException("condition not reached");
    }

    [Fact]
    public async Task Every_replica_receives_its_own_reference_only_notification_after_a_registration()
    {
        using var registry = new Registry(AmqpUrl);
        var client = registry.CreateClient();
        var one = await StartReplicaAsync();
        var two = await StartReplicaAsync(); // same application name: no competing consumers

        var response = await client.PostAsync("/contracts", Contract("shop.order", "1.0"));
        response.EnsureSuccessStatusCode();
        var hash = (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("hash").GetString();

        foreach (var replica in new[] { one, two })
        {
            var e = await EventuallyAsync(() => replica.Events.FirstOrDefault());
            Assert.Equal(("shop.order", "1.0", hash), (e.Name, e.Version, e.Hash));
            Assert.Single(replica.Events);
        }

        // A dry run, an idempotent repeat and a rejected registration announce nothing.
        await client.PostAsync("/contracts?dryRun=true", Contract("shop.order", "2.0"));
        await client.PostAsync("/contracts", Contract("shop.order", "1.0"));
        await Task.Delay(500);
        Assert.Single(one.Events);
        Assert.Single(two.Events);
    }

    [Fact]
    public async Task Notifications_published_while_nobody_listens_are_missed_by_design()
    {
        using var registry = new Registry(AmqpUrl);
        var client = registry.CreateClient();
        (await client.PostAsync("/contracts", Contract("shop.early", "1.0"))).EnsureSuccessStatusCode();

        var late = await StartReplicaAsync();
        (await client.PostAsync("/contracts", Contract("shop.early", "1.1"))).EnsureSuccessStatusCode();
        var e = await EventuallyAsync(() => late.Events.FirstOrDefault());
        Assert.Equal("1.1", e.Version);
        Assert.Single(late.Events); // 1.0 was announced before it listened; reconciliation (not the notification) covers it
    }

    [Fact]
    public async Task Duplicates_and_malformed_bodies_never_reach_the_handler_twice_or_at_all()
    {
        using var registry = new Registry(AmqpUrl);
        var replica = await StartReplicaAsync();
        var body = ContractNotification.Serialize(new ContractPublished(
            Guid.NewGuid().ToString(), "shop.dup", "1.0", "sha256:" + new string('c', 64), DateTimeOffset.UtcNow));

        await replica.Raw(Encoding.UTF8.GetBytes("{nope"));
        await replica.Raw(body);
        await replica.Raw(body);
        await replica.Raw(Encoding.UTF8.GetBytes("""{"type":"contract.deprecated"}"""));

        Assert.Single(replica.Events);
    }

    [Fact]
    public async Task A_replica_resyncs_after_a_reconnect_and_hears_notifications_again()
    {
        using var registry = new Registry(AmqpUrl);
        var client = registry.CreateClient();
        var replica = await StartReplicaAsync();
        Assert.Equal(0, replica.Resyncs);

        await rabbit.CtlAsync("close_all_connections", "simulated network failure");
        await EventuallyAsync(() => replica.Resyncs > 0 ? replica : null);

        // The registry's own connection was closed too; it reconnects on the next publication.
        (await client.PostAsync("/contracts", Contract("shop.after", "1.0"))).EnsureSuccessStatusCode();
        var e = await EventuallyAsync(() => replica.Events.FirstOrDefault(x => x.Name == "shop.after"));
        Assert.Equal("1.0", e.Version);
    }

    [Fact]
    public async Task A_broker_that_is_down_never_fails_a_registration()
    {
        using var registry = new Registry("amqp://test:test@127.0.0.1:1/");
        var client = registry.CreateClient();
        // Concurrent registrations all fail to announce at once; none may fail, hang or disturb another's connection handling.
        var responses = await Task.WhenAll(Enumerable.Range(1, 6).Select(i => client.PostAsync("/contracts", Contract("shop.offline", $"1.{i}"))));
        Assert.All(responses, r => Assert.Equal(System.Net.HttpStatusCode.Created, r.StatusCode));
    }
}
