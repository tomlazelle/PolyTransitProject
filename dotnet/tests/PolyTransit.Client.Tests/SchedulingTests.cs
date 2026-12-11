using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Scheduling;
using PolyTransit.Client.Serialization;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Scheduling;
using PolyTransit.Transport;

namespace PolyTransit.Client.Tests;

/// <summary>The scheduling abstraction (docs/adr/008-scheduling-abstraction.md), exercised through the in-memory fake provider.</summary>
public class SchedulingTests
{
    private static readonly OrderSubmitted Order = new(Guid.Parse("f779d3b7-7792-4e25-b93f-90eac0658ef4"), 125.50m, DateTimeOffset.UtcNow);

    private sealed record Fixture(
        MessageScheduler Scheduler, MessagePublisher Publisher, FakeScheduleProvider Provider, FakeTransport Transport, ScheduledMessageDispatcher Dispatcher, FakeTimeProvider Time);

    private static async Task<Fixture> CreateAsync(SchedulerCapabilities? capabilities = null, string? owner = null, Action<MessagingOptions>? configure = null, bool declareOrder = true)
    {
        var registry = new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
        var options = new MessagingOptions { ApplicationName = "scheduler-app" };
        options.UseContractRegistry("http://registry");
        if (declareOrder) options.AddPublisher<OrderSubmitted>();
        configure?.Invoke(options);
        var transport = new FakeTransport();
        var runtime = new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, transport);
        await runtime.StartAsync(default);
        var publisher = new MessagePublisher(runtime, options, new SystemTextJsonMessageSerializer(), transport, NullLogger<MessagePublisher>.Instance);
        var time = new FakeTimeProvider(DateTimeOffset.Parse("2030-01-01T00:00:00Z"));
        var provider = new FakeScheduleProvider(time, capabilities);
        var scheduler = new MessageScheduler(publisher, provider, new SchedulingOptions { Owner = owner }, NullLogger<MessageScheduler>.Instance, time);
        return new Fixture(scheduler, publisher, provider, transport, new ScheduledMessageDispatcher(transport, NullLogger<ScheduledMessageDispatcher>.Instance), time);
    }

    private static DateTimeOffset In(Fixture f, TimeSpan delay) => f.Time.GetUtcNow() + delay;

    [Fact]
    public async Task Scheduling_stores_a_frozen_message_and_never_touches_the_transport()
    {
        var f = await CreateAsync();
        var result = await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromHours(1)), new ScheduleOptions { CorrelationId = "order-42" });

        Assert.Equal(CreateOutcome.Created, result.Outcome);
        Assert.Equal(ScheduleStatus.Scheduled, result.Status);
        Assert.Empty(f.Transport.Sent);                                  // no fallback to an immediate publish
        var stored = Assert.Single(f.Provider.Submissions);
        Assert.Equal(ScheduleKind.Event, stored.Kind);
        Assert.Equal("orders.order-submitted", stored.Contract);
        Assert.Equal("1.0", stored.ContractVersion);
        Assert.Null(stored.Endpoint);
        Assert.Equal(stored.MessageId.ToString(), stored.Headers[MessageHeaders.MessageId]);
        Assert.Equal("order-42", stored.Headers[MessageHeaders.CorrelationId]);
        using var envelope = JsonDocument.Parse(stored.Body);
        Assert.Equal("scheduler-app", envelope.RootElement.GetProperty("source").GetString());
    }

    [Fact]
    public async Task A_due_event_is_dispatched_with_the_exact_bytes_and_message_id_frozen_at_submission()
    {
        var f = await CreateAsync();
        var result = await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromMinutes(10)));
        var frozen = f.Provider.Submissions.Single().Body.ToArray();

        f.Time.Advance(TimeSpan.FromMinutes(10));
        Assert.Equal(1, await f.Provider.RunDueAsync(f.Dispatcher));

        var sent = Assert.Single(f.Transport.Sent);
        Assert.Equal(frozen, sent.Body.ToArray());
        Assert.Equal(result.MessageId.ToString(), sent.Headers[MessageHeaders.MessageId]);
        Assert.Null(sent.Endpoint);
        var info = (await f.Scheduler.GetStatusAsync(result.Id))!;
        Assert.Equal(ScheduleStatus.Dispatched, info.Status);
        Assert.Equal(f.Time.GetUtcNow(), info.DispatchedAtUtc);
    }

    [Fact]
    public async Task Nothing_is_dispatched_before_the_due_time()
    {
        var f = await CreateAsync();
        await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromMinutes(10)));

        f.Time.Advance(TimeSpan.FromMinutes(10) - TimeSpan.FromTicks(1));
        Assert.Equal(0, await f.Provider.RunDueAsync(f.Dispatcher));
        Assert.Empty(f.Transport.Sent);
        f.Time.Advance(TimeSpan.FromTicks(1));
        Assert.Equal(1, await f.Provider.RunDueAsync(f.Dispatcher));
    }

    [Fact]
    public async Task A_scheduled_command_is_sent_to_its_endpoint()
    {
        var f = await CreateAsync(configure: o => o.AddCommandSender<OrderSubmitted>());
        var result = await f.Scheduler.ScheduleCommandAsync("billing", Order, In(f, TimeSpan.FromSeconds(5)));
        f.Time.Advance(TimeSpan.FromSeconds(5));
        await f.Provider.RunDueAsync(f.Dispatcher);

        var sent = Assert.Single(f.Transport.Sent);
        Assert.Equal("billing", sent.Endpoint);
        Assert.Equal("command", sent.Headers[MessageHeaders.MessageKind]);
        Assert.Equal(ScheduleKind.Command, (await f.Scheduler.GetStatusAsync(result.Id))!.Kind);
    }

    [Fact]
    public async Task An_invalid_payload_undeclared_type_bad_endpoint_or_non_utc_time_stores_nothing()
    {
        var f = await CreateAsync(configure: o => o.AddCommandSender<OrderSubmitted>());
        await Assert.ThrowsAsync<InvalidOperationException>(() => f.Scheduler.ScheduleEventAsync(new NoContract(1), In(f, TimeSpan.FromHours(1))));
        await Assert.ThrowsAsync<ArgumentException>(() => f.Scheduler.ScheduleCommandAsync("bad endpoint", Order, In(f, TimeSpan.FromHours(1))));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            f.Scheduler.ScheduleEventAsync(Order, new DateTimeOffset(2030, 1, 1, 1, 0, 0, TimeSpan.FromHours(2))));
        await Assert.ThrowsAsync<ArgumentException>(() =>
            f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromHours(1)), new ScheduleOptions { IdempotencyKey = "bad\nkey" }));
        Assert.Empty(f.Provider.Submissions);
    }

    [Fact]
    public async Task A_message_violating_its_contract_is_rejected_at_submission_not_at_dispatch()
    {
        var f = await CreateAsync(configure: o => o.AddPublisher<WrongShape>(), declareOrder: false);
        await Assert.ThrowsAsync<ContractValidationException>(() => f.Scheduler.ScheduleEventAsync(new WrongShape(1), In(f, TimeSpan.FromHours(1))));
        Assert.Empty(f.Provider.Submissions);
    }

    [Fact]
    public async Task A_past_due_time_is_dispatched_on_the_next_run()
    {
        var f = await CreateAsync();
        await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromHours(-1)));
        Assert.Equal(1, await f.Provider.RunDueAsync(f.Dispatcher));
    }

    [Fact]
    public async Task Creation_is_idempotent_for_identical_content_and_a_conflict_otherwise()
    {
        var f = await CreateAsync();
        var due = In(f, TimeSpan.FromHours(1));
        var first = await f.Scheduler.ScheduleEventAsync(Order, due, new ScheduleOptions { IdempotencyKey = "order-42-reminder" });
        var again = await f.Scheduler.ScheduleEventAsync(Order, due, new ScheduleOptions { IdempotencyKey = "order-42-reminder" });

        Assert.Equal(CreateOutcome.Created, first.Outcome);
        Assert.Equal(CreateOutcome.AlreadyExists, again.Outcome);
        Assert.Equal(first.Id, again.Id);
        Assert.Equal(first.MessageId, again.MessageId);                  // the original frozen message wins
        Assert.Single(f.Provider.Submissions);

        await Assert.ThrowsAsync<ScheduleConflictException>(() =>
            f.Scheduler.ScheduleEventAsync(Order, due.AddMinutes(1), new ScheduleOptions { IdempotencyKey = "order-42-reminder" }));
        await Assert.ThrowsAsync<ScheduleConflictException>(() =>
            f.Scheduler.ScheduleEventAsync(Order with { Total = 1m }, due, new ScheduleOptions { IdempotencyKey = "order-42-reminder" }));
        Assert.Single(f.Provider.Submissions);
    }

    [Fact]
    public async Task Cancel_is_idempotent_and_a_cancelled_schedule_is_never_dispatched_or_revived()
    {
        var f = await CreateAsync();
        var result = await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromMinutes(1)));

        Assert.Equal(CancelOutcome.Cancelled, await f.Scheduler.CancelAsync(result.Id));
        Assert.Equal(CancelOutcome.AlreadyCancelled, await f.Scheduler.CancelAsync(result.Id));
        Assert.Equal(RescheduleOutcome.Cancelled, (await f.Scheduler.RescheduleAsync(result.Id, In(f, TimeSpan.FromMinutes(2)))).Outcome);
        f.Time.Advance(TimeSpan.FromHours(1));
        Assert.Equal(0, await f.Provider.RunDueAsync(f.Dispatcher));
        Assert.Equal(ScheduleStatus.Cancelled, (await f.Scheduler.GetStatusAsync(result.Id))!.Status);
        Assert.Equal(CancelOutcome.NotFound, await f.Scheduler.CancelAsync(new ScheduleId("sch_missing")));
        Assert.Null(await f.Scheduler.GetStatusAsync(new ScheduleId("sch_missing")));
    }

    [Fact]
    public async Task Reschedule_moves_the_due_time_without_changing_the_message()
    {
        var f = await CreateAsync();
        var result = await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromMinutes(1)));
        var frozen = f.Provider.Submissions.Single().Body.ToArray();

        var moved = await f.Scheduler.RescheduleAsync(result.Id, In(f, TimeSpan.FromHours(2)));
        Assert.Equal(RescheduleOutcome.Rescheduled, moved.Outcome);
        Assert.Equal(In(f, TimeSpan.FromHours(2)), moved.DueAtUtc);

        f.Time.Advance(TimeSpan.FromHours(1));
        Assert.Equal(0, await f.Provider.RunDueAsync(f.Dispatcher));      // the old time passed; nothing fires
        f.Time.Advance(TimeSpan.FromHours(1));
        Assert.Equal(1, await f.Provider.RunDueAsync(f.Dispatcher));
        Assert.Equal(frozen, f.Transport.Sent.Single().Body.ToArray());
        await Assert.ThrowsAsync<ArgumentException>(() =>
            f.Scheduler.RescheduleAsync(result.Id, new DateTimeOffset(2031, 1, 1, 0, 0, 0, TimeSpan.FromHours(1))));
    }

    [Fact]
    public async Task Cancel_and_reschedule_during_dispatch_or_after_are_too_late_and_change_nothing()
    {
        var f = await CreateAsync();
        var result = await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromMinutes(1)));
        f.Time.Advance(TimeSpan.FromMinutes(1));

        CancelOutcome? duringCancel = null;
        RescheduleOutcome? duringReschedule = null;
        ScheduleStatus? duringStatus = null;
        var racing = new RacingDispatcher(f.Dispatcher, async () =>
        {
            duringStatus = (await f.Scheduler.GetStatusAsync(result.Id))!.Status;
            duringCancel = await f.Scheduler.CancelAsync(result.Id);
            duringReschedule = (await f.Scheduler.RescheduleAsync(result.Id, In(f, TimeSpan.FromDays(1)))).Outcome;
        });
        await f.Provider.RunDueAsync(racing);

        Assert.Equal(ScheduleStatus.Dispatching, duringStatus);
        Assert.Equal(CancelOutcome.TooLate, duringCancel);
        Assert.Equal(RescheduleOutcome.TooLate, duringReschedule);
        Assert.Single(f.Transport.Sent);
        Assert.Equal(CancelOutcome.TooLate, await f.Scheduler.CancelAsync(result.Id));            // and after: still too late
        Assert.Equal(ScheduleStatus.Dispatched, (await f.Scheduler.GetStatusAsync(result.Id))!.Status);
    }

    private sealed class RacingDispatcher(IScheduledMessageDispatcher inner, Func<Task> during) : IScheduledMessageDispatcher
    {
        public async Task DispatchAsync(ScheduleSubmission submission, CancellationToken cancellationToken)
        {
            await during();
            await inner.DispatchAsync(submission, cancellationToken);
        }
    }

    [Fact]
    public async Task A_failed_dispatch_is_retried_then_marked_failed_and_never_silently_dropped()
    {
        var f = await CreateAsync();
        var result = await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromMinutes(1)));
        f.Time.Advance(TimeSpan.FromMinutes(1));
        f.Transport.Connected = true;

        var failing = new RacingDispatcher(f.Dispatcher, () => throw new TimeoutException("broker confirm timed out"));
        Assert.Equal(0, await f.Provider.RunDueAsync(failing));
        var info = (await f.Scheduler.GetStatusAsync(result.Id))!;
        Assert.Equal(ScheduleStatus.Scheduled, info.Status);               // back to scheduled for retry
        Assert.Equal(1, info.Attempts);
        Assert.Equal("broker confirm timed out", info.LastError);

        Assert.Equal(1, await f.Provider.RunDueAsync(f.Dispatcher));       // the broker is back; the same frozen message goes out
        Assert.Equal(ScheduleStatus.Dispatched, (await f.Scheduler.GetStatusAsync(result.Id))!.Status);

        var g = await CreateAsync();
        var doomed = await g.Scheduler.ScheduleEventAsync(Order, In(g, TimeSpan.FromMinutes(1)));
        g.Time.Advance(TimeSpan.FromMinutes(1));
        for (var i = 0; i < 3; i++) await g.Provider.RunDueAsync(new RacingDispatcher(g.Dispatcher, () => throw new TimeoutException("down")));
        Assert.Equal(ScheduleStatus.Failed, (await g.Scheduler.GetStatusAsync(doomed.Id))!.Status);
        Assert.Empty(g.Transport.Sent);
    }

    [Fact]
    public async Task An_unsupported_capability_fails_explicitly_and_stores_nothing()
    {
        var f = await CreateAsync(new SchedulerCapabilities { Provider = "limited", Reschedule = false, Commands = false, IdempotentCreate = false });
        var result = await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromHours(1)));

        var ex = await Assert.ThrowsAsync<SchedulerCapabilityException>(() => f.Scheduler.RescheduleAsync(result.Id, In(f, TimeSpan.FromHours(2))));
        Assert.Equal("limited", ex.Provider);
        await Assert.ThrowsAsync<SchedulerCapabilityException>(() => f.Scheduler.ScheduleCommandAsync("billing", Order, In(f, TimeSpan.FromHours(1))));
        await Assert.ThrowsAsync<SchedulerCapabilityException>(() =>
            f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromHours(1)), new ScheduleOptions { IdempotencyKey = "k" }));
        Assert.Single(f.Provider.Submissions);
        Assert.Empty(f.Transport.Sent);
    }

    [Fact]
    public async Task Schedules_are_visible_only_to_their_owner_when_the_provider_enforces_it()
    {
        var f = await CreateAsync();
        var shared = new FakeScheduleProvider(f.Time);
        var scheduleA = new MessageScheduler(f.Publisher, shared, new SchedulingOptions { Owner = "svc-a" }, NullLogger<MessageScheduler>.Instance, f.Time);
        var scheduleB = new MessageScheduler(f.Publisher, shared, new SchedulingOptions { Owner = "svc-b" }, NullLogger<MessageScheduler>.Instance, f.Time);
        var result = await scheduleA.ScheduleEventAsync(Order, In(f, TimeSpan.FromHours(1)));

        Assert.NotNull(await scheduleA.GetStatusAsync(result.Id));
        Assert.Null(await scheduleB.GetStatusAsync(result.Id));
        Assert.Equal(CancelOutcome.NotFound, await scheduleB.CancelAsync(result.Id));
        Assert.Equal(RescheduleOutcome.NotFound, (await scheduleB.RescheduleAsync(result.Id, In(f, TimeSpan.FromHours(2)))).Outcome);
        Assert.Equal(CancelOutcome.Cancelled, await scheduleA.CancelAsync(result.Id));
    }

    [Fact]
    public async Task A_command_without_an_endpoint_is_refused_rather_than_stored_as_an_event()
    {
        var f = await CreateAsync(configure: o => o.AddCommandSender<OrderSubmitted>());
        await Assert.ThrowsAsync<ArgumentException>(() => f.Scheduler.ScheduleCommandAsync(null!, Order, In(f, TimeSpan.FromHours(1))));
        Assert.Empty(f.Provider.Submissions);
    }

    [Fact]
    public async Task Cancellation_releases_the_claim_and_a_cancel_of_a_not_yet_started_schedule_still_wins()
    {
        var f = await CreateAsync();
        var first = await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromMinutes(1)));
        var second = await f.Scheduler.ScheduleEventAsync(Order with { Total = 2m }, In(f, TimeSpan.FromMinutes(2)));
        f.Time.Advance(TimeSpan.FromMinutes(2));

        // While the first is being dispatched, the second has not begun: cancel wins.
        CancelOutcome? cancelOfSecond = null;
        await f.Provider.RunDueAsync(new RacingDispatcher(f.Dispatcher, async () => cancelOfSecond = await f.Scheduler.CancelAsync(second.Id)));
        Assert.Equal(CancelOutcome.Cancelled, cancelOfSecond);
        Assert.Single(f.Transport.Sent);

        // A cancelled run releases the claim instead of stranding the schedule in Dispatching.
        var third = await f.Scheduler.ScheduleEventAsync(Order with { Total = 3m }, In(f, TimeSpan.FromMinutes(1)));
        f.Time.Advance(TimeSpan.FromMinutes(1));
        using var cts = new CancellationTokenSource();
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            f.Provider.RunDueAsync(new RacingDispatcher(f.Dispatcher, () => { cts.Cancel(); cts.Token.ThrowIfCancellationRequested(); return Task.CompletedTask; }), cts.Token));
        var info = (await f.Scheduler.GetStatusAsync(third.Id))!;
        Assert.Equal(ScheduleStatus.Scheduled, info.Status);
        Assert.Equal(0, info.Attempts);
        Assert.Equal(1, await f.Provider.RunDueAsync(f.Dispatcher));
        _ = first;
    }

    [Fact]
    public void Registering_a_provider_twice_keeps_the_last_provider_and_options()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var second = new FakeScheduleProvider();
        services.AddMessageScheduling(_ => new FakeScheduleProvider(), o => o.Owner = "one");
        services.AddMessageScheduling(_ => second, o => o.Owner = "two");
        Assert.Single(services, d => d.ServiceType == typeof(IScheduleProvider));
        Assert.Single(services, d => d.ServiceType == typeof(IMessageScheduler));
        var options = (SchedulingOptions)services.Single(d => d.ServiceType == typeof(SchedulingOptions)).ImplementationInstance!;
        Assert.Equal("two", options.Owner);
    }

    private sealed class RouteTransport : IEventRouteTransport
    {
        public List<string> Routes { get; } = [];
        public List<OutboundTransportMessage> Sent { get; } = [];
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
        public Task EnsureEventRouteAsync(string contractName, CancellationToken ct) { Routes.Add(contractName); return Task.CompletedTask; }
        public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) { Sent.Add(m); return Task.CompletedTask; }
    }

    [Fact]
    public async Task A_dispatch_only_process_has_the_event_route_created_before_publishing()
    {
        var f = await CreateAsync();
        var transport = new RouteTransport();
        await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromSeconds(1)));
        f.Time.Advance(TimeSpan.FromSeconds(1));

        await f.Provider.RunDueAsync(new ScheduledMessageDispatcher(transport, NullLogger<ScheduledMessageDispatcher>.Instance));

        Assert.Equal(["orders.order-submitted"], transport.Routes);
        Assert.Single(transport.Sent);
    }

    [Fact]
    public void A_schedule_id_is_portable_and_validated()
    {
        Assert.True(ScheduleId.IsValid(ScheduleId.New().Value));
        Assert.StartsWith("sch_", ScheduleId.New().Value);
        foreach (var bad in new[] { "", "has space", "slash/inside", new string('a', 129), "new\nline" })
            Assert.Throws<ArgumentException>(() => new ScheduleId(bad));
        Assert.Equal(new ScheduleId("a-b_c.d:e"), new ScheduleId("a-b_c.d:e"));
    }

    [Fact]
    public async Task Ids_and_statuses_serialize_as_plain_strings_for_other_languages()
    {
        var f = await CreateAsync();
        var result = await f.Scheduler.ScheduleEventAsync(Order, In(f, TimeSpan.FromHours(1)));
        using var json = JsonDocument.Parse(JsonSerializer.Serialize((await f.Scheduler.GetStatusAsync(result.Id))!));

        Assert.Equal(result.Id.Value, json.RootElement.GetProperty("Id").GetString());
        Assert.Equal("Scheduled", json.RootElement.GetProperty("Status").GetString());
        Assert.Equal("Event", json.RootElement.GetProperty("Kind").GetString());
        Assert.Equal(result.Id, JsonSerializer.Deserialize<ScheduleId>($"\"{result.Id.Value}\""));
        Assert.Throws<ArgumentException>(() => JsonSerializer.Deserialize<ScheduleId>("\"not valid\""));
    }

    [Fact]
    public void Without_a_provider_registration_the_scheduler_does_not_resolve()
    {
        using var sp = new ServiceCollection().BuildServiceProvider();
        Assert.Null(sp.GetService<IMessageScheduler>());
    }

    [Fact]
    public void AddMessageScheduling_registers_the_scheduler_dispatcher_and_provider()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMessageScheduling(_ => new FakeScheduleProvider(), o => o.Owner = "svc");
        Assert.Contains(services, d => d.ServiceType == typeof(IMessageScheduler));
        Assert.Contains(services, d => d.ServiceType == typeof(IScheduledMessageDispatcher));
        Assert.Contains(services, d => d.ServiceType == typeof(IScheduleProvider));
    }

    [MessageContract("orders.order-submitted", Version = "1.0")]
    private sealed record WrongShape(int Foo);
}
