using System.Text;
using PolyTransit.Publishing;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>One application publishing and consuming several contracts: each contract has its own exchange and queues.</summary>
[Collection("rabbit")]
public class MultiContractTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>, IAsyncLifetime
{
    private readonly List<IAsyncDisposable> _cleanup = [];
    private IConnection _raw = null!;

    public async Task InitializeAsync() => _raw = await rabbit.OpenRawConnectionAsync();

    public async Task DisposeAsync()
    {
        foreach (var c in _cleanup) await c.DisposeAsync();
        await _raw.CloseAsync();
    }

    private async Task<TestApp> StartAsync(string prefix, Action<PolyTransit.Client.Configuration.MessagingOptions> configure)
    {
        var app = await TestApp.StartAsync(registry, rabbit, prefix, configure);
        _cleanup.Add(app);
        return app;
    }

    [Fact]
    public async Task Each_contract_is_routed_to_its_own_consumer_on_its_own_queue()
    {
        var consumer = await StartAsync("both", o =>
        {
            o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>();
            o.AddConsumer<OrderCancelled, RecordingCancelledConsumer>();
        });
        var producer = await StartAsync("pub", o => { o.AddPublisher<OrderSubmitted>(); o.AddPublisher<OrderCancelled>(); });
        var publisher = producer.Services.GetRequiredService<IMessagePublisher>();
        var orderId = Guid.NewGuid();

        await publisher.PublishAsync(new OrderSubmitted(orderId, 10m, DateTimeOffset.UtcNow));
        await publisher.PublishAsync(new OrderCancelled(orderId, "changed my mind", DateTimeOffset.UtcNow));

        var cancelled = consumer.Services.GetRequiredService<CancelledSink>();
        Assert.True(await Raw.UntilAsync(
            () => consumer.Received.Messages.Count == 1 && cancelled.Messages.Count == 1, TimeSpan.FromSeconds(10)));
        Assert.Equal(orderId, consumer.Received.Messages.Single().Message.OrderId);
        Assert.Equal("changed my mind", cancelled.Messages.Single().Message.Reason);
        Assert.Equal("orders.order-cancelled", cancelled.Messages.Single().Contract.Name);

        // Two queues, one per contract, each with its own invalid and error companions.
        await using var ch = await _raw.CreateChannelAsync();
        foreach (var contract in new[] { "orders.order-submitted", "orders.order-cancelled" })
            foreach (var suffix in new[] { "", "._invalid", "._error" })
                Assert.Equal(0u, (await ch.QueueDeclarePassiveAsync($"{consumer.Name}.{contract}{suffix}")).MessageCount);
    }

    [Fact]
    public async Task A_contract_violation_on_one_contract_does_not_affect_the_other()
    {
        var consumer = await StartAsync("both", o =>
        {
            o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>();
            o.AddConsumer<OrderCancelled, RecordingCancelledConsumer>();
        });
        var producer = await StartAsync("pub", o => o.AddPublisher<OrderCancelled>());

        // Producer side: an empty reason violates minLength 1 and is never published.
        await Assert.ThrowsAsync<PolyTransit.Contracts.ContractValidationException>(() =>
            producer.Services.GetRequiredService<IMessagePublisher>()
                .PublishAsync(new OrderCancelled(Guid.NewGuid(), "", DateTimeOffset.UtcNow)));

        // Consumer side: a hand-written bad cancellation goes to ITS invalid queue only.
        var bad = $$$"""
            {"messageId":"{{{Guid.NewGuid()}}}","messageType":"orders.order-cancelled","contractVersion":"1.0",
             "timestamp":"2026-10-02T20:30:00Z","source":"raw","payload":{"orderId":"{{{Guid.NewGuid()}}}","reason":"","cancelledAt":"2026-10-02T20:30:00Z"}}
            """;
        await Raw.PublishAsync(_raw, "orders.order-cancelled", bad, Raw.Headers());
        await Raw.PublishAsync(_raw, "orders.order-submitted", Raw.ValidEnvelope(), Raw.Headers());

        Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Count == 1, TimeSpan.FromSeconds(10)));
        var ch = await _raw.CreateChannelAsync();
        _cleanup.Add(new Closer(ch));
        Assert.NotNull(await Raw.WaitForAsync(ch, $"{consumer.Name}.orders.order-cancelled._invalid", TimeSpan.FromSeconds(10)));
        Assert.Empty(consumer.Services.GetRequiredService<CancelledSink>().Messages);
        Assert.Equal(0u, (await ch.QueueDeclarePassiveAsync($"{consumer.Name}.orders.order-submitted._invalid")).MessageCount);
    }

    private sealed class Closer(IChannel channel) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            try { await channel.CloseAsync(); } catch { /* best-effort */ }
        }
    }
}
