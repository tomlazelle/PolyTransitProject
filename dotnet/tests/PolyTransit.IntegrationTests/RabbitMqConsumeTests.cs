using System.Text;
using System.Text.Json;
using PolyTransit.Publishing;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Client.Configuration;
using RabbitMQ.Client;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>Producer -> real RabbitMQ -> consumer, plus raw hostile inputs injected straight onto the exchange.</summary>
[Collection("rabbit")]
public class RabbitMqConsumeTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>, IAsyncLifetime
{
    private const string Contract = "orders.order-submitted";
    private readonly List<IAsyncDisposable> _cleanup = [];
    private IConnection _raw = null!;

    public async Task InitializeAsync() => _raw = await rabbit.OpenRawConnectionAsync();

    public async Task DisposeAsync()
    {
        foreach (var c in _cleanup) await c.DisposeAsync();
        await _raw.CloseAsync();
    }

    private async Task<TestApp> StartConsumerAsync(
        Received? received = null, ConsumerFailureBehavior onFailure = ConsumerFailureBehavior.Requeue)
    {
        var app = await TestApp.StartAsync(registry, rabbit, "consumer", o =>
        {
            o.OnConsumerFailure = onFailure;
            o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>();
        }, received);
        _cleanup.Add(app);
        return app;
    }

    private async Task<TestApp> StartProducerAsync()
    {
        var app = await TestApp.StartAsync(registry, rabbit, "producer", o => o.AddPublisher<OrderSubmitted>());
        _cleanup.Add(app);
        return app;
    }

    private static string Queue(TestApp app) => $"{app.Name}.{Contract}";
    private static string InvalidQueue(TestApp app) => Queue(app) + "._invalid";

    private async Task<uint> CountAsync(string queue)
    {
        await using var ch = await _raw.CreateChannelAsync();
        return (await ch.QueueDeclarePassiveAsync(queue)).MessageCount;
    }

    private async Task<BasicGetResult?> TakeInvalidAsync(TestApp app)
    {
        var ch = await _raw.CreateChannelAsync();
        _cleanup.Add(new Closer(ch));
        return await Raw.WaitForAsync(ch, InvalidQueue(app), TimeSpan.FromSeconds(10));
    }

    private static string Header(BasicGetResult r, string key) =>
        Encoding.UTF8.GetString((byte[])r.BasicProperties.Headers![key]!);

    [Fact]
    public async Task Valid_message_flows_from_producer_to_consumer_and_is_acked()
    {
        var consumer = await StartConsumerAsync();
        var producer = await StartProducerAsync();
        var orderId = Guid.NewGuid();

        await producer.Services.GetRequiredService<IMessagePublisher>()
            .PublishAsync(new OrderSubmitted(orderId, 125.50m, DateTimeOffset.UtcNow));

        Assert.True(await Raw.UntilAsync(() => !consumer.Received.Messages.IsEmpty, TimeSpan.FromSeconds(10)));
        var ctx = Assert.Single(consumer.Received.Messages);
        Assert.Equal(orderId, ctx.Message.OrderId);
        Assert.Equal(125.50m, ctx.Message.Total);
        Assert.Equal(producer.Name, ctx.Source);
        Assert.Equal(new PolyTransit.Contracts.ContractIdentity(Contract, "1.0"), ctx.Contract);
        Assert.NotEqual(Guid.Empty, ctx.MessageId);

        Assert.True(await Raw.UntilAsync(() => CountAsync(Queue(consumer)).GetAwaiter().GetResult() == 0, TimeSpan.FromSeconds(5)));
        Assert.Equal(0u, await CountAsync(InvalidQueue(consumer)));
    }

    [Fact]
    public async Task Malformed_inbound_body_never_reaches_handler_and_is_preserved_in_invalid_queue()
    {
        var consumer = await StartConsumerAsync();
        const string body = "{this is not json";
        var headers = Raw.Headers();
        headers["x-custom"] = "kept";

        await Raw.PublishAsync(_raw, Contract, body, headers);

        var invalid = await TakeInvalidAsync(consumer);
        Assert.NotNull(invalid);
        Assert.Equal(body, Encoding.UTF8.GetString(invalid.Body.Span));                 // original body
        Assert.Equal("kept", Header(invalid, "x-custom"));                              // original headers
        Assert.Equal("1", Header(invalid, "x-messaging-protocol-version"));
        Assert.Contains("not valid JSON", Header(invalid, "x-invalid-reason"));         // validation errors
        Assert.False(string.IsNullOrEmpty(Header(invalid, "x-invalid-errors")));
        Assert.True(DateTimeOffset.TryParse(Header(invalid, "x-invalid-timestamp"), out _)); // failure timestamp
        Assert.Equal(consumer.Name, Header(invalid, "x-invalid-consumer"));             // consumer/application
        Assert.Empty(consumer.Received.Messages);
        Assert.Equal(0u, await CountAsync(Queue(consumer)));                            // original acked, no requeue loop
    }

    [Fact]
    public async Task Contract_invalid_payload_goes_to_invalid_queue_with_path_errors()
    {
        var consumer = await StartConsumerAsync();
        var body = Raw.ValidEnvelope().Replace("\"total\":10", "\"total\":\"ten\"");

        await Raw.PublishAsync(_raw, Contract, body, Raw.Headers());

        var invalid = await TakeInvalidAsync(consumer);
        Assert.NotNull(invalid);
        using var errors = JsonDocument.Parse(Header(invalid, "x-invalid-errors"));
        Assert.Contains(errors.RootElement.EnumerateArray(), e => e.GetProperty("path").GetString() == "$.total");
        Assert.Empty(consumer.Received.Messages);
    }

    [Theory]
    [InlineData("9.0", "orders.order-submitted")]   // unknown version of a known contract
    [InlineData("1.0", "orders.order-cancelled")]   // different contract name on this exchange
    public async Task Unknown_contract_is_invalid_and_not_deserialized(string version, string type)
    {
        var consumer = await StartConsumerAsync();

        await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(version: version, type: type), Raw.Headers());

        Assert.NotNull(await TakeInvalidAsync(consumer));
        Assert.Empty(consumer.Received.Messages);
    }

    [Theory]
    [InlineData("2")]
    [InlineData("")]
    public async Task Unsupported_protocol_version_is_invalid(string protocol)
    {
        var consumer = await StartConsumerAsync();

        await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(), Raw.Headers(protocol));

        var invalid = await TakeInvalidAsync(consumer);
        Assert.NotNull(invalid);
        Assert.Contains("rotocol", Header(invalid, "x-invalid-reason"));
        Assert.Empty(consumer.Received.Messages);
    }

    [Fact]
    public async Task Poison_messages_do_not_block_subsequent_valid_messages()
    {
        var consumer = await StartConsumerAsync();
        await Raw.PublishAsync(_raw, Contract, "garbage", Raw.Headers());
        var good = Guid.NewGuid();

        await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(good), Raw.Headers());

        Assert.True(await Raw.UntilAsync(() => !consumer.Received.Messages.IsEmpty, TimeSpan.FromSeconds(10)));
        Assert.Equal(good, consumer.Received.Messages.Single().Message.OrderId);
    }

    [Fact]
    public async Task Independent_consumers_each_receive_the_same_published_message()
    {
        var a = await StartConsumerAsync();
        var b = await StartConsumerAsync();
        var producer = await StartProducerAsync();
        var orderId = Guid.NewGuid();

        await producer.Services.GetRequiredService<IMessagePublisher>()
            .PublishAsync(new OrderSubmitted(orderId, 1m, DateTimeOffset.UtcNow));

        Assert.True(await Raw.UntilAsync(
            () => !a.Received.Messages.IsEmpty && !b.Received.Messages.IsEmpty, TimeSpan.FromSeconds(10)));
        Assert.Equal(orderId, a.Received.Messages.Single().Message.OrderId);
        Assert.Equal(orderId, b.Received.Messages.Single().Message.OrderId);
        Assert.NotEqual(Queue(a), Queue(b));
    }

    [Fact]
    public async Task Consumer_exception_requeues_and_message_is_redelivered()
    {
        var consumer = await StartConsumerAsync(new Received { FailFirst = 1 });

        await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(), Raw.Headers());

        Assert.True(await Raw.UntilAsync(() => !consumer.Received.Messages.IsEmpty, TimeSpan.FromSeconds(10)));
        Assert.Equal(2, consumer.Received.Attempts);                         // failed once, then succeeded
        Assert.Equal(0u, await CountAsync(InvalidQueue(consumer)));          // a consumer fault is not a contract fault
    }

    [Fact]
    public async Task Consumer_exception_with_discard_drops_the_message()
    {
        var consumer = await StartConsumerAsync(new Received { FailFirst = 1 }, ConsumerFailureBehavior.Discard);

        await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(), Raw.Headers());

        Assert.True(await Raw.UntilAsync(() => consumer.Received.Attempts >= 1, TimeSpan.FromSeconds(10)));
        await Task.Delay(500);
        Assert.Equal(1, consumer.Received.Attempts);
        Assert.Empty(consumer.Received.Messages);
        Assert.Equal(0u, await CountAsync(Queue(consumer)));
        Assert.Equal(0u, await CountAsync(InvalidQueue(consumer)));
    }

    private sealed class Closer(IChannel channel) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            try { await channel.CloseAsync(); } catch { /* best-effort */ }
        }
    }
}
