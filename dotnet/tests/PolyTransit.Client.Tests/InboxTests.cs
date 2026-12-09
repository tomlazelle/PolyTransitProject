using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Consuming;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Inbox;
using PolyTransit.Client.Serialization;
using PolyTransit.Contracts;
using PolyTransit.Inbox;
using PolyTransit.Transport;

namespace PolyTransit.Client.Tests;

public static class InboxTestExtensions
{
    public static async Task<InboxBeginResult> BeginAsync(this IInboxStore store, string consumer, string messageId, TimeSpan lease, CancellationToken ct) =>
        (await store.TryBeginAsync(consumer, messageId, lease, ct)).Result;
}

public class InboxTests
{
    private static readonly ContractIdentity Id = new("orders.order-submitted", "1.0");
    private static readonly Dictionary<string, string> Headers = new() { ["x-messaging-protocol-version"] = "1" };

    private static string Envelope(string messageId) =>
        $$$"""
        {"messageId":"{{{messageId}}}","messageType":"orders.order-submitted","contractVersion":"1.0","timestamp":"2026-10-02T20:30:00Z",
         "correlationId":null,"causationId":null,"source":"s",
         "payload":{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":125.50,"submittedAt":"2026-10-02T20:30:00Z"}}
        """;

    private static InboundTransportMessage Msg(string id) => new(Encoding.UTF8.GetBytes(Envelope(id)), Headers);

    private static (ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer> Handler, Recorder Recorder) Create(
        IInboxStore store, string consumerKey = "app.orders.order-submitted", FakeTimeProvider? time = null, InboxOptions? options = null)
    {
        var recorder = new Recorder();
        var services = new ServiceCollection();
        services.AddSingleton(recorder);
        services.AddScoped<RecordingConsumer>();
        var sp = services.BuildServiceProvider();
        var descriptor = new ContractDescriptor(Id, "json-schema", "2020-12", "sha256:x", JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted)));
        var guard = new InboxGuard(store, options ?? new InboxOptions(), time);
        return (new ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer>(
            descriptor, ConsumerFailureBehavior.Retry, 5, new SystemTextJsonMessageSerializer(),
            sp.GetRequiredService<IServiceScopeFactory>(), NullLogger.Instance, guard, consumerKey), recorder);
    }

    private const string Mid = "a55d10e8-c722-41e8-970a-4e693640ce3d";

    [Fact]
    public async Task A_successful_duplicate_is_acked_without_running_the_handler()
    {
        var (handler, recorder) = Create(new InMemoryInboxStore());
        Assert.Equal(InboundDisposition.Ack, (await handler.HandleAsync(Msg(Mid), default)).Disposition);
        Assert.Equal(InboundDisposition.Ack, (await handler.HandleAsync(Msg(Mid), default)).Disposition);
        Assert.Single(recorder.Received);
    }

    [Fact]
    public async Task A_failed_handler_releases_the_claim_so_the_retry_runs_it_again()
    {
        var (handler, recorder) = Create(new InMemoryInboxStore());
        recorder.Throw = new InvalidOperationException("boom");
        Assert.Equal(InboundDisposition.Retry, (await handler.HandleAsync(Msg(Mid), default)).Disposition);

        recorder.Throw = null;
        Assert.Equal(InboundDisposition.Ack, (await handler.HandleAsync(Msg(Mid), default)).Disposition);
        Assert.Single(recorder.Received);
    }

    [Fact]
    public async Task Distinct_consumers_each_process_the_same_message_once()
    {
        var store = new InMemoryInboxStore();
        var (a, ra) = Create(store, "app-a.orders.order-submitted");
        var (b, rb) = Create(store, "app-b.orders.order-submitted");
        await a.HandleAsync(Msg(Mid), default);
        await b.HandleAsync(Msg(Mid), default);
        await a.HandleAsync(Msg(Mid), default);
        Assert.Single(ra.Received);
        Assert.Single(rb.Received);
    }

    [Fact]
    public async Task Concurrent_duplicates_run_the_handler_once_and_the_others_are_deferred()
    {
        var (handler, recorder) = Create(new InMemoryInboxStore());
        var results = await Task.WhenAll(Enumerable.Range(0, 20).Select(_ => Task.Run(() => handler.HandleAsync(Msg(Mid), default))));
        Assert.Single(recorder.Received);
        Assert.All(results, r => Assert.Contains(r.Disposition, new[] { InboundDisposition.Ack, InboundDisposition.Defer }));
        Assert.Contains(results, r => r.Disposition == InboundDisposition.Ack);
    }

    [Fact]
    public async Task A_crashed_workers_lease_expires_and_another_worker_takes_over()
    {
        var time = new FakeTimeProvider();
        var store = new InMemoryInboxStore(time);
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync("c", "m", TimeSpan.FromMinutes(5), default));   // never completed: crashed
        Assert.Equal(InboxBeginResult.InProgress, await store.BeginAsync("c", "m", TimeSpan.FromMinutes(5), default));
        time.Advance(TimeSpan.FromMinutes(6));
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync("c", "m", TimeSpan.FromMinutes(5), default));
    }

    [Fact]
    public async Task Records_older_than_the_retention_are_purged_and_the_duplicate_then_runs_again()
    {
        var time = new FakeTimeProvider();
        var store = new InMemoryInboxStore(time);
        var options = new InboxOptions { Retention = TimeSpan.FromDays(1), PurgeInterval = TimeSpan.FromMinutes(1) };
        var (handler, recorder) = Create(store, time: time, options: options);
        await handler.HandleAsync(Msg(Mid), default);

        time.Advance(TimeSpan.FromHours(12));
        await handler.HandleAsync(Msg(Mid), default);
        Assert.Single(recorder.Received);                    // inside retention: still suppressed

        time.Advance(TimeSpan.FromDays(2));
        await handler.HandleAsync(Msg(Mid), default);        // purge runs first, then the message is new again
        Assert.Equal(2, recorder.Received.Count);
    }

    [Fact]
    public async Task Without_an_inbox_nothing_changes()
    {
        var recorder = new Recorder();
        var services = new ServiceCollection();
        services.AddSingleton(recorder);
        services.AddScoped<RecordingConsumer>();
        var descriptor = new ContractDescriptor(Id, "json-schema", "2020-12", "sha256:x", JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted)));
        var handler = new ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer>(
            descriptor, ConsumerFailureBehavior.Retry, 5, new SystemTextJsonMessageSerializer(),
            services.BuildServiceProvider().GetRequiredService<IServiceScopeFactory>(), NullLogger.Instance);
        await handler.HandleAsync(Msg(Mid), default);
        await handler.HandleAsync(Msg(Mid), default);
        Assert.Equal(2, recorder.Received.Count);
    }

    [Fact]
    public async Task An_in_progress_duplicate_is_deferred_without_spending_an_attempt()
    {
        var store = new InMemoryInboxStore();
        await store.TryBeginAsync("app.orders.order-submitted", Mid, TimeSpan.FromMinutes(5), default);   // another worker, not yet finished
        var (handler, recorder) = Create(store);
        var result = await handler.HandleAsync(Msg(Mid), default);
        Assert.Equal(InboundDisposition.Defer, result.Disposition);
        Assert.Empty(recorder.Received);
    }

    [Fact]
    public async Task A_late_abandon_by_a_replaced_worker_keeps_the_new_workers_claim()
    {
        var time = new FakeTimeProvider();
        var store = new InMemoryInboxStore(time);
        var a = await store.TryBeginAsync("c", "m", TimeSpan.FromMinutes(1), default);
        time.Advance(TimeSpan.FromMinutes(2));
        var b = await store.TryBeginAsync("c", "m", TimeSpan.FromMinutes(1), default);
        await store.AbandonAsync("c", "m", a.Token!, default);
        Assert.Equal(InboxBeginResult.InProgress, await store.BeginAsync("c", "m", TimeSpan.FromMinutes(1), default));
        await store.AbandonAsync("c", "m", b.Token!, default);
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync("c", "m", TimeSpan.FromMinutes(1), default));
    }

    [Fact]
    public async Task Message_ids_that_differ_only_in_case_are_the_same_message()
    {
        var (handler, recorder) = Create(new InMemoryInboxStore());
        await handler.HandleAsync(Msg(Mid), default);
        await handler.HandleAsync(Msg(Mid.ToUpperInvariant()), default);
        Assert.Single(recorder.Received);
    }
}
