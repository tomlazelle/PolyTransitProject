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

    /// <summary>Runs <c>rabbitmqctl</c> inside the broker container (used to simulate outages).</summary>
    public async Task CtlAsync(params string[] args)
    {
        var result = await _container.ExecAsync(["rabbitmqctl", .. args]);
        if (result.ExitCode != 0) throw new InvalidOperationException($"rabbitmqctl {string.Join(' ', args)} failed: {result.Stderr}");
    }

    /// <summary>Runs <c>rabbitmqctl</c> and returns its stdout.</summary>
    public async Task<string> CtlOutputAsync(params string[] args)
    {
        var result = await _container.ExecAsync(["rabbitmqctl", .. args]);
        if (result.ExitCode != 0) throw new InvalidOperationException($"rabbitmqctl {string.Join(' ', args)} failed: {result.Stderr}");
        return result.Stdout;
    }

    /// <summary>
    /// Freezes the broker process (docker pause): connections stay open but nothing is read or answered, so a publish
    /// is sent and its confirm never arrives. The harshest, most realistic way to get an "ambiguous" publish.
    /// </summary>
    public Task PauseAsync() => DockerAsync("pause");

    public Task UnpauseAsync() => DockerAsync("unpause");

    private async Task DockerAsync(string verb)
    {
        using var process = System.Diagnostics.Process.Start(new System.Diagnostics.ProcessStartInfo("docker", [verb, _container.Id])
        {
            RedirectStandardError = true, RedirectStandardOutput = true,
        })!;
        await process.WaitForExitAsync();
        if (process.ExitCode != 0) throw new InvalidOperationException($"docker {verb} failed: {await process.StandardError.ReadToEndAsync()}");
    }

    public async Task<IConnection> OpenRawConnectionAsync() =>
        await new ConnectionFactory { HostName = Host, Port = Port, UserName = "test", Password = "test" }.CreateConnectionAsync();
}

[CollectionDefinition("rabbit")]
public sealed class RabbitCollection : ICollectionFixture<RabbitMqFixture>, ICollectionFixture<PostgresFixture>;

/// <summary>Shared sink so tests can observe, slow down, block and fail a consumer.</summary>
public sealed class Received
{
    public ConcurrentQueue<MessageContext<OrderSubmitted>> Messages { get; } = new();
    public int Attempts;
    public int FailFirst;
    public int Entered;
    public int Concurrent;
    public int MaxConcurrent;
    public TimeSpan HandlerDelay;

    /// <summary>When set, handlers wait here (cancellable) before finishing.</summary>
    public volatile TaskCompletionSource? Gate;
}

public sealed class RecordingOrderConsumer(Received received) : IMessageConsumer<OrderSubmitted>
{
    public async Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken cancellationToken)
    {
        var attempt = Interlocked.Increment(ref received.Attempts);
        Interlocked.Increment(ref received.Entered);
        var now = Interlocked.Increment(ref received.Concurrent);
        int max;
        while ((max = received.MaxConcurrent) < now && Interlocked.CompareExchange(ref received.MaxConcurrent, now, max) != max) { }
        try
        {
            if (received.Gate is { } gate) await gate.Task.WaitAsync(cancellationToken);
            if (received.HandlerDelay > TimeSpan.Zero) await Task.Delay(received.HandlerDelay, cancellationToken);
            if (attempt <= received.FailFirst) throw new InvalidOperationException("simulated consumer failure");
            received.Messages.Enqueue(context);
        }
        finally
        {
            Interlocked.Decrement(ref received.Concurrent);
        }
    }
}

public sealed class CancelledSink
{
    public ConcurrentQueue<MessageContext<OrderCancelled>> Messages { get; } = new();
}

public sealed class RecordingCancelledConsumer(CancelledSink sink) : IMessageConsumer<OrderCancelled>
{
    public Task ConsumeAsync(MessageContext<OrderCancelled> context, CancellationToken cancellationToken)
    {
        sink.Messages.Enqueue(context);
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
        Received? received = null, string? name = null, Action<RabbitMqOptions>? tune = null)
    {
        await registry.SeedOrderSubmittedAsync();
        await registry.SeedAsync("orders.order-cancelled", "1.0");
        name ??= $"{namePrefix}-{Guid.NewGuid():N}"[..24];
        received ??= new Received();
        var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l => l.SetMinimumLevel(LogLevel.Warning))
            .ConfigureServices(s =>
            {
                s.AddSingleton(received);
                s.AddSingleton<CancelledSink>();
                s.AddMessaging(o =>
                {
                    o.ApplicationName = name;
                    o.UseContractRegistry("http://registry");
                    o.UseRabbitMq(r => { rabbit.Configure(r); tune?.Invoke(r); });
                    configure(o);
                });
                s.AddSingleton<IContractRegistryClient>(new HttpContractRegistryClient(registry.CreateClient()));
            })
            .Build();
        await host.StartAsync();
        return new TestApp(host, name, received);
    }

    public Task StopAsync() => _host.StopAsync();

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
