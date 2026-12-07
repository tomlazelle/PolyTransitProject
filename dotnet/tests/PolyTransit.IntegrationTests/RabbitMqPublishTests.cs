using System.Text;
using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Contracts;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.RabbitMQ.Connections;
using PolyTransit.RabbitMQ.Publishing;
using Microsoft.Extensions.Logging.Abstractions;
using RabbitMQ.Client;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>Real RabbitMQ (Testcontainers) + real registry. Inspects raw broker messages, not .NET types.</summary>
[Collection("rabbit")]
public class RabbitMqPublishTests : IClassFixture<TestRegistry>, IAsyncLifetime
{
    private readonly TestRegistry _registry;
    private readonly RabbitMqFixture _rabbit;
    private readonly List<IAsyncDisposable> _cleanup = [];

    public RabbitMqPublishTests(TestRegistry registry, RabbitMqFixture rabbit) => (_registry, _rabbit) = (registry, rabbit);

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        foreach (var c in _cleanup) await c.DisposeAsync();
    }

    private sealed record Harness(MessagingRuntime Runtime, MessagePublisher Publisher, RabbitMqTransport Transport);

    private async Task<Harness> StartProducerAsync(RabbitMqOptions rabbit, bool start = true)
    {
        await _registry.SeedOrderSubmittedAsync();
        var options = new MessagingOptions { ApplicationName = "sample-producer" };
        options.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();

        var connection = new RabbitMqConnection(rabbit, NullLogger<RabbitMqConnection>.Instance);
        var transport = new RabbitMqTransport(options, rabbit, connection, NullLogger<RabbitMqTransport>.Instance);
        var runtime = new MessagingRuntime(options, new HttpContractRegistryClient(_registry.CreateClient()),
            NullLogger<MessagingRuntime>.Instance, transport);
        var publisher = new MessagePublisher(runtime, options, new SystemTextJsonMessageSerializer(), transport,
            NullLogger<MessagePublisher>.Instance);
        _cleanup.Add(new AsyncAction(() => runtime.StopAsync(default)));
        if (start) await runtime.StartAsync(default);
        return new Harness(runtime, publisher, transport);
    }

    private RabbitMqOptions Broker() { var o = new RabbitMqOptions(); _rabbit.Configure(o); return o; }

    /// <summary>An independent raw AMQP client with a queue bound to the contract exchange.</summary>
    private async Task<(IChannel Channel, string Queue)> BindRawQueueAsync(string contractName)
    {
        var connection = await _rabbit.OpenRawConnectionAsync();
        _cleanup.Add(new AsyncAction(async () => await connection.CloseAsync()));
        var channel = await connection.CreateChannelAsync();
        var queue = (await channel.QueueDeclareAsync(exclusive: true)).QueueName;
        await channel.QueueBindAsync(queue, $"message.{contractName}", string.Empty);
        return (channel, queue);
    }

    private static async Task<BasicGetResult?> GetAsync(IChannel channel, string queue, TimeSpan wait)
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

    private static string Header(IDictionary<string, object?> headers, string key) =>
        Encoding.UTF8.GetString((byte[])headers[key]!);

    [Fact]
    public async Task Valid_message_is_published_and_raw_wire_is_language_neutral()
    {
        var h = await StartProducerAsync(Broker());
        var (channel, queue) = await BindRawQueueAsync("orders.order-submitted");
        var orderId = Guid.NewGuid();

        await h.Publisher.PublishAsync(new OrderSubmitted(orderId, 125.50m, DateTimeOffset.UtcNow));

        var msg = await GetAsync(channel, queue, TimeSpan.FromSeconds(10));
        Assert.NotNull(msg);
        Assert.Equal("message.orders.order-submitted", msg.Exchange);

        var props = msg.BasicProperties;
        Assert.Equal("application/json", props.ContentType);
        Assert.Equal(DeliveryModes.Persistent, props.DeliveryMode);
        Assert.Equal("1", Header(props.Headers!, "x-messaging-protocol-version"));
        Assert.Equal("orders.order-submitted", Header(props.Headers!, "x-message-type"));
        Assert.Equal("1.0", Header(props.Headers!, "x-contract-version"));
        Assert.Equal("sample-producer", Header(props.Headers!, "x-source"));

        var body = Encoding.UTF8.GetString(msg.Body.Span);
        using var doc = JsonDocument.Parse(body);
        var root = doc.RootElement;
        Assert.Equal(Header(props.Headers!, "x-message-id"), root.GetProperty("messageId").GetString());
        Assert.Equal("orders.order-submitted", root.GetProperty("messageType").GetString());
        Assert.Equal("1.0", root.GetProperty("contractVersion").GetString());
        Assert.Equal(orderId.ToString(), root.GetProperty("payload").GetProperty("orderId").GetString());
        Assert.Equal(125.50m, root.GetProperty("payload").GetProperty("total").GetDecimal());

        // Exact header whitelist: any extra header (e.g. a client library's "x-dotnet-*" bookkeeping) fails this test.
        Assert.Equal(
            ["x-contract-version", "x-message-id", "x-message-type", "x-messaging-protocol-version", "x-source"],
            props.Headers!.Keys.Order().ToArray());

        // The wire must be understandable from protocol spec + envelope + schema alone.
        var allWire = body + string.Join("|", props.Headers!.Keys) + props.Type + props.AppId;
        foreach (var forbidden in new[] { "$type", "Sample.Contracts", ".dll", "Version=", "PublicKeyToken", "System.", "PolyTransit.Abstractions" })
            Assert.DoesNotContain(forbidden, allWire);
        Assert.Equal(
            ["messageId", "messageType", "contractVersion", "timestamp", "correlationId", "causationId", "source", "payload"],
            root.EnumerateObject().Select(p => p.Name).ToArray());
    }

    [Fact]
    public async Task Invalid_message_is_rejected_before_it_reaches_rabbitmq()
    {
        var h = await StartProducerAsync(Broker());
        var (channel, queue) = await BindRawQueueAsync("orders.order-submitted");

        var ex = await Assert.ThrowsAsync<ContractValidationException>(() =>
            h.Publisher.PublishAsync(new OrderSubmitted(Guid.NewGuid(), -5m, DateTimeOffset.UtcNow)));

        Assert.Contains(ex.Errors, e => e.Path == "$.total");
        Assert.Null(await GetAsync(channel, queue, TimeSpan.FromSeconds(1)));
    }

    [Fact]
    public async Task Multiple_bound_queues_each_receive_the_message()
    {
        var h = await StartProducerAsync(Broker());
        var (c1, q1) = await BindRawQueueAsync("orders.order-submitted");
        var (c2, q2) = await BindRawQueueAsync("orders.order-submitted");

        await h.Publisher.PublishAsync(new OrderSubmitted(Guid.NewGuid(), 1m, DateTimeOffset.UtcNow));

        Assert.NotNull(await GetAsync(c1, q1, TimeSpan.FromSeconds(10)));
        Assert.NotNull(await GetAsync(c2, q2, TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task Concurrent_publishes_all_arrive()
    {
        var h = await StartProducerAsync(Broker());
        var (channel, queue) = await BindRawQueueAsync("orders.order-submitted");

        await Task.WhenAll(Enumerable.Range(0, 25).Select(_ =>
            h.Publisher.PublishAsync(new OrderSubmitted(Guid.NewGuid(), 1m, DateTimeOffset.UtcNow))));

        var received = 0;
        while (await GetAsync(channel, queue, TimeSpan.FromSeconds(2)) is not null) received++;
        Assert.Equal(25, received);
    }

    [Fact]
    public async Task Unreachable_rabbitmq_fails_startup_naming_the_broker()
    {
        var broker = new RabbitMqOptions { Host = "127.0.0.1", Port = 1, ConnectionTimeout = TimeSpan.FromSeconds(3) };
        var h = await StartProducerAsync(broker, start: false);

        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => h.Runtime.StartAsync(default));

        Assert.Contains("RabbitMQ at 127.0.0.1:1", ex.Message);
        Assert.Equal(MessagingRuntimeState.Faulted, h.Runtime.State);
    }

    private sealed class AsyncAction(Func<Task> action) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            try { await action(); } catch { /* best-effort test cleanup */ }
        }
    }
}
