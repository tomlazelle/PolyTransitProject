using System.Diagnostics;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Contracts;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.RabbitMQ.Connections;
using PolyTransit.RabbitMQ.Publishing;
using PolyTransit.Transport;
using Microsoft.Extensions.Logging.Abstractions;
using RabbitMQ.Client;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// PT-104: what PublishAsync promises, proven against a real broker with injected faults. See docs/delivery-semantics.md.
/// </summary>
[Collection("rabbit")]
public class PublishSemanticsTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>, IAsyncLifetime
{
    private const string Exchange = "message.orders.order-submitted";
    private readonly List<IAsyncDisposable> _cleanup = [];
    private IConnection _raw = null!;
    private IChannel _channel = null!;

    public async Task InitializeAsync()
    {
        _raw = await rabbit.OpenRawConnectionAsync();
        _channel = await _raw.CreateChannelAsync();
        // Start every test from an exchange nobody is bound to (deleting it also unbinds other tests' queues).
        await _channel.ExchangeDeleteAsync(Exchange);
        _cleanup.Add(new AsyncAction(async () => await _raw.CloseAsync()));
    }

    public async Task DisposeAsync()
    {
        try { await rabbit.UnpauseAsync(); } catch { /* not paused */ }
        foreach (var c in _cleanup) await c.DisposeAsync();
    }

    private async Task<MessagePublisher> ProducerAsync(Action<RabbitMqOptions>? tune = null)
    {
        await registry.SeedOrderSubmittedAsync();
        var broker = new RabbitMqOptions();
        rabbit.Configure(broker);
        tune?.Invoke(broker);
        var options = new MessagingOptions { ApplicationName = "sample-producer" };
        options.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();
        var connection = new RabbitMqConnection(broker, NullLogger<RabbitMqConnection>.Instance);
        var transport = new RabbitMqTransport(options, broker, connection, NullLogger<RabbitMqTransport>.Instance);
        var runtime = new MessagingRuntime(options, new HttpContractRegistryClient(registry.CreateClient()),
            NullLogger<MessagingRuntime>.Instance, transport);
        var publisher = new MessagePublisher(runtime, options, new SystemTextJsonMessageSerializer(), transport,
            NullLogger<MessagePublisher>.Instance);
        await runtime.StartAsync(default);
        _cleanup.Add(new AsyncAction(async () => { try { await runtime.StopAsync(default); } catch { /* broker may be paused */ } }));
        return publisher;
    }

    private static OrderSubmitted Order(decimal total = 10m) => new(Guid.NewGuid(), total, DateTimeOffset.UtcNow);

    private async Task<string> BindQueueAsync(string name, Dictionary<string, object?>? arguments = null)
    {
        await _channel.QueueDeclareAsync(name, durable: true, exclusive: false, autoDelete: false, arguments);
        await _channel.QueueBindAsync(name, Exchange, string.Empty);
        return name;
    }

    private async Task<uint> CountAsync(string queue) => (await _channel.QueueDeclarePassiveAsync(queue)).MessageCount;

    private static async Task<bool> UntilAsync(Func<Task<bool>> condition, TimeSpan timeout)
    {
        var end = Stopwatch.StartNew();
        while (end.Elapsed < timeout)
        {
            if (await condition()) return true;
            await Task.Delay(100);
        }
        return false;
    }

    // ---- success means "the broker holds it durably" ----------------------------------------------------------

    [Fact]
    public async Task A_confirmed_publish_sits_in_a_durable_queue_on_a_durable_exchange_as_a_persistent_message()
    {
        var producer = await ProducerAsync();
        var queue = await BindQueueAsync("pt104.durable");

        await producer.PublishAsync(Order());

        Assert.Equal(1u, await CountAsync(queue));
        var message = await _channel.BasicGetAsync(queue, autoAck: true);
        Assert.Equal(DeliveryModes.Persistent, message!.BasicProperties.DeliveryMode);

        var exchanges = await rabbit.CtlOutputAsync("list_exchanges", "name", "type", "durable", "--quiet");
        Assert.Contains(exchanges.Split('\n'), l => l.StartsWith(Exchange) && l.Contains("fanout") && l.Contains("true"));
        var queues = await rabbit.CtlOutputAsync("list_queues", "name", "durable", "--quiet");
        Assert.Contains(queues.Split('\n'), l => l.StartsWith(queue) && l.Contains("true"));
    }

    // ---- unroutable: by delivery policy -----------------------------------------------------------------------

    [Fact]
    public async Task With_nobody_subscribed_a_publish_succeeds_by_default_because_pub_sub_has_no_subscriber_requirement()
    {
        var producer = await ProducerAsync();
        await producer.PublishAsync(Order());   // confirmed by the broker, then dropped: no queue is bound
    }

    [Fact]
    public async Task With_FailOnUnroutable_a_publish_nobody_is_subscribed_to_throws_UnroutableMessageException()
    {
        var producer = await ProducerAsync(o => o.FailOnUnroutable = true);

        await Assert.ThrowsAsync<UnroutableMessageException>(() => producer.PublishAsync(Order()));
    }

    [Fact]
    public async Task With_FailOnUnroutable_a_publish_with_a_bound_queue_succeeds_and_the_flag_does_not_leak_between_publishes()
    {
        var producer = await ProducerAsync(o => o.FailOnUnroutable = true);
        var queue = await BindQueueAsync("pt104.routable");

        await producer.PublishAsync(Order());
        await producer.PublishAsync(Order());

        Assert.Equal(2u, await CountAsync(queue));
    }

    // ---- nack ---------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_broker_that_refuses_the_message_gives_PublishRejectedException_and_nothing_more_is_queued()
    {
        var producer = await ProducerAsync();
        // A full queue with overflow=reject-publish makes the broker nack the next publish: a real negative acknowledgement.
        var queue = await BindQueueAsync("pt104.full", new() { ["x-max-length"] = 1, ["x-overflow"] = "reject-publish" });

        await producer.PublishAsync(Order());
        await Assert.ThrowsAsync<PublishRejectedException>(() => producer.PublishAsync(Order()));

        Assert.Equal(1u, await CountAsync(queue));
    }

    // ---- ambiguous outcomes -------------------------------------------------------------------------------

    [Fact]
    public async Task No_confirm_in_time_is_PublishOutcomeUnknown_and_the_message_may_in_fact_have_been_accepted()
    {
        var producer = await ProducerAsync(o => o.ConfirmTimeout = TimeSpan.FromSeconds(1.5));
        var queue = await BindQueueAsync("pt104.timeout");

        await rabbit.PauseAsync();
        var failure = await Assert.ThrowsAsync<PublishOutcomeUnknownException>(() => producer.PublishAsync(Order()));
        await rabbit.UnpauseAsync();

        Assert.IsAssignableFrom<TransportUnavailableException>(failure);   // existing handling for "broker unavailable" still applies
        // The ambiguity is real: the broker had the message after all. A retry here would create a duplicate.
        Assert.True(await UntilAsync(async () => await CountAsync(queue) == 1, TimeSpan.FromSeconds(15)),
            "the 'unknown' publish should have been delivered once the broker came back");
    }

    [Fact]
    public async Task Cancelling_while_waiting_for_the_confirm_leaves_the_outcome_unknown_the_message_is_still_delivered()
    {
        var producer = await ProducerAsync();
        var queue = await BindQueueAsync("pt104.cancel");

        await rabbit.PauseAsync();
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(700));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => producer.PublishAsync(Order(), cts.Token));
        await rabbit.UnpauseAsync();

        Assert.True(await UntilAsync(async () => await CountAsync(queue) == 1, TimeSpan.FromSeconds(15)),
            "cancellation after the send does not recall the message");
    }

    [Fact]
    public async Task Cancelling_before_the_send_publishes_nothing()
    {
        var producer = await ProducerAsync();
        var queue = await BindQueueAsync("pt104.precancel");

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => producer.PublishAsync(Order(), new CancellationToken(canceled: true)));

        Assert.Equal(0u, await CountAsync(queue));
    }

    [Fact]
    public async Task A_publish_with_the_connection_already_down_is_definitely_not_sent()
    {
        var producer = await ProducerAsync();
        await rabbit.CtlAsync("close_all_connections", "pt104");
        await Task.Delay(300);

        var failure = await Assert.ThrowsAnyAsync<TransportUnavailableException>(() => producer.PublishAsync(Order()));

        // "Down" before the send is the safe-to-retry case, distinct from the unknown outcome.
        Assert.IsNotType<PublishOutcomeUnknownException>(failure);
    }

    // ---- no exactly-once promise ------------------------------------------------------------------------

    [Fact]
    public async Task Retrying_after_an_unknown_outcome_can_deliver_twice_so_consumers_must_deduplicate_on_message_id()
    {
        var producer = await ProducerAsync(o => o.ConfirmTimeout = TimeSpan.FromSeconds(1));
        var queue = await BindQueueAsync("pt104.duplicate");
        var order = Order();

        await rabbit.PauseAsync();
        await Assert.ThrowsAsync<PublishOutcomeUnknownException>(() => producer.PublishAsync(order));
        await rabbit.UnpauseAsync();
        await Task.Delay(1500);
        await producer.PublishAsync(order);   // the caller's retry

        Assert.True(await UntilAsync(async () => await CountAsync(queue) == 2, TimeSpan.FromSeconds(15)));
        var ids = new List<string?>();
        for (var m = await _channel.BasicGetAsync(queue, true); m is not null; m = await _channel.BasicGetAsync(queue, true))
            ids.Add(m.BasicProperties.MessageId);
        Assert.Equal(2, ids.Count);
        Assert.NotEqual(ids[0], ids[1]);   // each publish gets a fresh messageId: the framework does not deduplicate for you
    }

    private sealed class AsyncAction(Func<Task> action) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => new(action());
    }
}
