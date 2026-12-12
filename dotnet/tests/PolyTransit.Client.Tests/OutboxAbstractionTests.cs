using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Outbox;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.Messages;
using PolyTransit.Outbox;

namespace PolyTransit.Client.Tests;

public class OutboxAbstractionTests
{
    private static readonly OrderSubmitted Order = new(Guid.Parse("f779d3b7-7792-4e25-b93f-90eac0658ef4"), 125.50m, new DateTimeOffset(2026, 10, 2, 20, 30, 0, TimeSpan.Zero));

    private static async Task<MessagePublisher> PublisherAsync()
    {
        var registry = new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
        var options = new MessagingOptions { ApplicationName = "orders" };
        options.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();
        var transport = new FakeTransport();
        var runtime = new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, transport);
        await runtime.StartAsync(default);
        return new MessagePublisher(runtime, options, new SystemTextJsonMessageSerializer(), transport, NullLogger<MessagePublisher>.Instance);
    }

    [Fact]
    public async Task Enqueue_stores_the_prepared_message_only_when_the_callers_transaction_commits()
    {
        var provider = new FakeOutbox();
        var outbox = new MessageOutbox(await PublisherAsync(), provider, provider);

        var rolledBack = provider.Begin();
        await outbox.EnqueueAsync(rolledBack, Order);
        rolledBack.Rollback();
        Assert.Empty(await provider.ClaimAsync(10, TimeSpan.FromMinutes(1), default));

        var committed = provider.Begin();
        await outbox.EnqueueAsync(committed, Order, new OutboxEnqueueOptions { OrderingKey = "order-1", CorrelationId = "c-1" });
        Assert.Empty(await provider.ClaimAsync(10, TimeSpan.FromMinutes(1), default));   // not visible before commit
        committed.Commit();

        var row = Assert.Single(await provider.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
        Assert.Equal("orders.order-submitted", row.Contract);
        Assert.Equal("order-1", row.OrderingKey);
        Assert.Null(row.Endpoint);
        Assert.Equal("c-1", System.Text.Json.JsonDocument.Parse(row.Body).RootElement.GetProperty("correlationId").GetString());
    }

    [Fact]
    public async Task A_foreign_transaction_is_rejected_before_anything_is_written()
    {
        var provider = new FakeOutbox();
        var outbox = new MessageOutbox(await PublisherAsync(), provider, provider);

        var ex = await Assert.ThrowsAsync<OutboxTransactionMismatchException>(() => outbox.EnqueueAsync(new object(), Order));
        Assert.Equal("fake", ex.Provider);
        await Assert.ThrowsAsync<ArgumentNullException>(() => outbox.EnqueueAsync<OrderSubmitted>(null!, Order));
        Assert.Empty(await provider.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
    }

    [Fact]
    public async Task A_message_that_fails_its_contract_fails_the_callers_transaction_step()
    {
        var provider = new FakeOutbox();
        var outbox = new MessageOutbox(await PublisherAsync(), provider, provider);
        var tx = provider.Begin();
        await Assert.ThrowsAsync<InvalidOperationException>(() => outbox.EnqueueAsync(tx, new UnregisteredMessage()));   // not registered with AddPublisher
        tx.Commit();
        Assert.Empty(await provider.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
    }

    private sealed record UnregisteredMessage;

    [Fact]
    public async Task Writer_and_store_must_use_the_same_scope()
    {
        var publisher = await PublisherAsync();
        var ex = Assert.Throws<InvalidOperationException>(() => new MessageOutbox(publisher, new FakeOutbox("a"), new FakeOutbox("b")));
        Assert.Contains("scope", ex.Message);
    }

    [Fact]
    public async Task A_dispatcher_claims_only_its_own_scope_in_a_shared_database()
    {
        var orders = new FakeOutbox("orders");
        var billing = orders.ForScope("billing");
        var publisher = await PublisherAsync();
        var tx1 = orders.Begin(); await new MessageOutbox(publisher, orders, orders).EnqueueAsync(tx1, Order, new OutboxEnqueueOptions { OrderingKey = "k" }); tx1.Commit();
        var tx2 = billing.Begin(); await new MessageOutbox(publisher, billing, billing).EnqueueAsync(tx2, Order, new OutboxEnqueueOptions { OrderingKey = "k" }); tx2.Commit();

        var ordersClaim = Assert.Single(await orders.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
        var billingClaim = Assert.Single(await billing.ClaimAsync(10, TimeSpan.FromMinutes(1), default));   // the same ordering key does not block across scopes
        Assert.NotEqual(ordersClaim.MessageId, billingClaim.MessageId);

        Assert.False(await billing.MarkSentAsync(ordersClaim, default));       // cannot record a result for another scope's row
        Assert.True(await orders.MarkSentAsync(ordersClaim, default));
        Assert.Equal(0, await billing.PurgeSentAsync(TimeSpan.Zero, default));
        Assert.Equal(1, await orders.PurgeSentAsync(TimeSpan.Zero, default));
    }

    [Fact]
    public async Task A_claim_is_exclusive_and_ordering_keys_hold_later_rows_back()
    {
        var provider = new FakeOutbox();
        var outbox = new MessageOutbox(await PublisherAsync(), provider, provider);
        var tx = provider.Begin();
        await outbox.EnqueueAsync(tx, Order, new OutboxEnqueueOptions { OrderingKey = "k" });
        await outbox.EnqueueAsync(tx, Order, new OutboxEnqueueOptions { OrderingKey = "k" });
        tx.Commit();

        var first = Assert.Single(await provider.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
        Assert.Empty(await provider.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
        await provider.MarkSentAsync(first, default);
        Assert.Single(await provider.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
    }

    [Fact]
    public void Plain_publish_and_consume_registers_no_outbox_and_needs_no_database()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMessaging(o => { o.ApplicationName = "orders"; o.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>(); });
        Assert.DoesNotContain(services, d => d.ServiceType == typeof(IMessageOutbox) || d.ServiceType == typeof(IOutboxStore) || d.ServiceType == typeof(IOutboxWriter));
        Assert.DoesNotContain(services, d => d.ImplementationType == typeof(OutboxDispatcher));
    }

    [Fact]
    public void UseOutbox_registers_the_neutral_api_and_the_dispatcher_for_any_provider()
    {
        var provider = new FakeOutbox();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMessaging(o => { o.ApplicationName = "orders"; o.AddPublisher<OrderSubmitted>(); o.UseOutbox(b => b.UseProvider(_ => provider, _ => provider)); });
        Assert.Contains(services, d => d.ServiceType == typeof(IMessageOutbox));
        Assert.Contains(services, d => d.ServiceType == typeof(IOutboxStore));
        Assert.Contains(services, d => d.ServiceType == typeof(IOutboxWriter));
        Assert.Contains(services, d => d.ServiceType == typeof(Microsoft.Extensions.Hosting.IHostedService));
        using var sp = services.BuildServiceProvider();
        Assert.Same(provider, sp.GetRequiredService<IOutboxStore>());
        Assert.Same(provider, sp.GetRequiredService<IOutboxWriter>());
    }

    [Fact]
    public void UseOutbox_without_a_provider_or_twice_fails_fast()
    {
        var none = new ServiceCollection();
        Assert.Throws<InvalidOperationException>(() => none.AddMessaging(o => o.UseOutbox(_ => { })));

        var provider = new FakeOutbox();
        var twice = new ServiceCollection();
        Assert.Throws<InvalidOperationException>(() => twice.AddMessaging(o =>
        {
            o.UseOutbox(b => b.UseProvider(_ => provider, _ => provider));
            o.UseOutbox(b => b.UseProvider(_ => provider, _ => provider));
        }));
        var setTwice = new ServiceCollection();
        Assert.Throws<InvalidOperationException>(() => setTwice.AddMessaging(o => o.UseOutbox(b => { b.UseProvider(_ => provider, _ => provider); b.UseProvider(_ => provider, _ => provider); })));
    }

    [Fact]
    public void Invalid_options_fail_at_registration()
    {
        var provider = new FakeOutbox();
        Assert.Throws<ArgumentException>(() => new MessagingOptions().UseOutbox(b => b.UseProvider(_ => provider, _ => provider), x => x.MaxAttempts = 0));
    }
}
