using System.Collections.Concurrent;
using System.Text;
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.RabbitMQ.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using Sample.Contracts;
using Testcontainers.RabbitMq;
using PolyTransit.Client.Configuration;

namespace PolyTransit.IntegrationTests;

/// <summary>One real RabbitMQ broker shared by every test in the "rabbit" collection.</summary>
public sealed class RabbitMqFixture : IAsyncLifetime
{
    private readonly RabbitMqContainer _container = new RabbitMqBuilder("rabbitmq:4-management-alpine")
        .WithUsername("test").WithPassword("test").Build();

    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    public string Host => _container.Hostname;
    public int Port => _container.GetMappedPublicPort(5672);

    public void Configure(RabbitMqOptions o)
    {
        o.Host = Host;
        o.Port = Port;
        o.UserName = "test";
        o.Password = "test";
        o.ConnectionTimeout = TimeSpan.FromSeconds(15);
    }

    public async Task<IConnection> OpenRawConnectionAsync() =>
        await new ConnectionFactory { HostName = Host, Port = Port, UserName = "test", Password = "test" }.CreateConnectionAsync();
}

[CollectionDefinition("rabbit")]
public sealed class RabbitCollection : ICollectionFixture<RabbitMqFixture>;

/// <summary>Shared sink so tests can observe what a consumer received.</summary>
public sealed class Received
{
    public ConcurrentQueue<MessageContext<OrderSubmitted>> Messages { get; } = new();
    public int Attempts;
    public int FailFirst;
}

public sealed class RecordingOrderConsumer(Received received) : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken cancellationToken)
    {
        var attempt = Interlocked.Increment(ref received.Attempts);
        if (attempt <= received.FailFirst) throw new InvalidOperationException("simulated consumer failure");
        received.Messages.Enqueue(context);
        return Task.CompletedTask;
    }
}

/// <summary>A complete application host (real DI, real runtime, real broker, real in-process registry).</summary>
public sealed class TestApp : IAsyncDisposable
{
    private readonly IHost _host;
    public Received Received { get; }
    public string Name { get; }

    private TestApp(IHost host, string name, Received received) => (_host, Name, Received) = (host, name, received);

    public IServiceProvider Services => _host.Services;

    public static async Task<TestApp> StartAsync(
        TestRegistry registry, RabbitMqFixture rabbit, string namePrefix, Action<MessagingOptions> configure,
        Received? received = null)
    {
        await registry.SeedOrderSubmittedAsync();
        var name = $"{namePrefix}-{Guid.NewGuid():N}"[..24];
        received ??= new Received();
        var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l => l.SetMinimumLevel(LogLevel.Warning))
            .ConfigureServices(s =>
            {
                s.AddSingleton(received);
                s.AddMessaging(o =>
                {
                    o.ApplicationName = name;
                    o.UseContractRegistry("http://registry");
                    o.UseRabbitMq(rabbit.Configure);
                    configure(o);
                });
                s.AddSingleton<IContractRegistryClient>(new HttpContractRegistryClient(registry.CreateClient()));
            })
            .Build();
        await host.StartAsync();
        return new TestApp(host, name, received);
    }

    public async ValueTask DisposeAsync()
    {
        try { await _host.StopAsync(); } catch { /* best-effort */ }
        _host.Dispose();
    }
}

public static class Raw
{
    public static string ValidEnvelope(Guid? orderId = null, string version = "1.0", string type = "orders.order-submitted") => $$$"""
        {"messageId":"{{{Guid.NewGuid()}}}","messageType":"{{{type}}}","contractVersion":"{{{version}}}",
         "timestamp":"2026-10-02T20:30:00Z","correlationId":null,"causationId":null,"source":"raw-test",
         "payload":{"orderId":"{{{orderId ?? Guid.NewGuid()}}}","total":10,"submittedAt":"2026-10-02T20:30:00Z"}}
        """;

    public static Dictionary<string, object?> Headers(string protocol = "1") => new()
    {
        ["x-messaging-protocol-version"] = protocol,
        ["x-message-type"] = "orders.order-submitted",
    };

    /// <summary>Publishes arbitrary bytes straight to the contract exchange, bypassing the framework.</summary>
    public static async Task PublishAsync(IConnection connection, string contractName, string body, Dictionary<string, object?> headers)
    {
        await using var channel = await connection.CreateChannelAsync();
        await channel.BasicPublishAsync(
            $"message.{contractName}", string.Empty, mandatory: false,
            new BasicProperties { ContentType = "application/json", DeliveryMode = DeliveryModes.Persistent, Headers = headers },
            Encoding.UTF8.GetBytes(body));
    }

    public static async Task<BasicGetResult?> WaitForAsync(IChannel channel, string queue, TimeSpan wait)
    {
        var deadline = DateTime.UtcNow + wait;
        while (DateTime.UtcNow < deadline)
        {
            var result = await channel.BasicGetAsync(queue, autoAck: true);
            if (result is not null) return result;
            await Task.Delay(50);
        }
        return null;
    }

    public static async Task<bool> UntilAsync(Func<bool> condition, TimeSpan wait)
    {
        var deadline = DateTime.UtcNow + wait;
        while (DateTime.UtcNow < deadline)
        {
            if (condition()) return true;
            await Task.Delay(50);
        }
        return condition();
    }
}
