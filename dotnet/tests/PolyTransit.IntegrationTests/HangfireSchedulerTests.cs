using Hangfire;
using Hangfire.PostgreSql;
using Hangfire.PostgreSql.Factories;
using Hangfire.States;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.Client.Configuration;
using PolyTransit.Consumers;
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.Hangfire;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>Hangfire storage on PostgreSQL, built per test (no process-wide Hangfire configuration, so tests and hosts stay independent).</summary>
public static class HangfireTestStorage
{
    public static JobStorage Create(string connectionString)
    {
        var options = new PostgreSqlStorageOptions { PrepareSchemaIfNecessary = true, QueuePollInterval = TimeSpan.FromMilliseconds(200) };
        return new PostgreSqlStorage(new NpgsqlConnectionFactory(connectionString, options), options);
    }
}

/// <summary>Starts a real Hangfire server on the shared storage; jobs are activated from the host's DI container.</summary>
public sealed class HangfireServerHost(JobStorage storage, IServiceScopeFactory scopes) : IHostedService
{
    private BackgroundJobServer? _server;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _server = new BackgroundJobServer(
            new BackgroundJobServerOptions
            {
                WorkerCount = 2, SchedulePollingInterval = TimeSpan.FromMilliseconds(500),
                Activator = new Hangfire.AspNetCore.AspNetCoreJobActivator(scopes),
            }, storage);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken)
    {
        _server?.Dispose();
        return Task.CompletedTask;
    }
}

/// <summary>The Hangfire provider's store and job against a persistent Hangfire store (PostgreSQL), without a worker so job states can be driven by hand.</summary>
[Collection("postgres")]
public class HangfireStoreTests(PostgresFixture pg) : IAsyncLifetime
{
    private string _connectionString = null!;
    private JobStorage _storage = null!;
    private IBackgroundJobClient _client = null!;
    private HangfireScheduleStore _store = null!;
    private HangfireScheduleProvider _provider = null!;

    public async Task InitializeAsync()
    {
        _connectionString = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        _storage = HangfireTestStorage.Create(_connectionString);
        _client = new BackgroundJobClient(_storage);
        _store = new HangfireScheduleStore(_storage, _client, new HangfireSchedulingOptions { LockTimeout = TimeSpan.FromSeconds(20) });
        _provider = new HangfireScheduleProvider(_store);
    }

    public Task DisposeAsync() => Task.CompletedTask;

    private static ScheduleSubmission Submission(TimeSpan due, string? owner = null, string? key = null, string? fingerprint = null, ScheduleKind kind = ScheduleKind.Event, string? endpoint = null)
    {
        var messageId = Guid.NewGuid();
        var body = $$$"""{"messageId":"{{{messageId}}}","messageType":"orders.order-submitted","payload":{"secret":"do-not-leak"}}""";
        return new ScheduleSubmission(
            ScheduleId.New(), kind, "orders.order-submitted", "1.0", endpoint, DateTimeOffset.UtcNow + due, messageId,
            System.Text.Encoding.UTF8.GetBytes(body),
            new Dictionary<string, string> { ["x-message-id"] = messageId.ToString(), ["x-message-type"] = "orders.order-submitted" },
            DateTimeOffset.UtcNow, key, fingerprint ?? Guid.NewGuid().ToString("N"), owner);
    }

    private string JobIdOf(ScheduleId id) => _storage.GetConnection().GetAllEntriesFromHash("polytransit:schedule:" + id.Value)["jobId"];

    private async Task<ScheduleStatus> StatusAsync(ScheduleSubmission s) => (await _provider.GetAsync(s.Id, s.Owner, default))!.Status;

    [Fact]
    public async Task The_hangfire_job_carries_only_the_schedule_id_never_the_payload()
    {
        var s = Submission(TimeSpan.FromHours(1));
        var result = await _provider.CreateAsync(s, default);

        Assert.Equal(CreateOutcome.Created, result.Outcome);
        var job = _storage.GetConnection().GetJobData(JobIdOf(s.Id))!;
        Assert.Equal(typeof(HangfireDispatchJob), job.Job.Type);
        Assert.Equal(nameof(HangfireDispatchJob.RunAsync), job.Job.Method.Name);
        Assert.Equal(s.Id.Value, Assert.IsType<string>(job.Job.Args[0]));
        Assert.DoesNotContain("do-not-leak", Newtonsoft.Json.JsonConvert.SerializeObject(job.Job.Args));
        Assert.Equal(ScheduleStatus.Scheduled, await StatusAsync(s));
    }

    [Fact]
    public async Task The_frozen_message_is_read_back_exactly_from_the_polytransit_record()
    {
        var s = Submission(TimeSpan.FromHours(1), kind: ScheduleKind.Command, endpoint: "billing", owner: "svc");
        await _provider.CreateAsync(s, default);

        var loaded = _store.LoadSubmission(s.Id, out var state)!;
        Assert.Equal("scheduled", state);
        Assert.Equal(s.Body.ToArray(), loaded.Body.ToArray());
        Assert.Equal(s.MessageId, loaded.MessageId);
        Assert.Equal("billing", loaded.Endpoint);
        Assert.Equal(ScheduleKind.Command, loaded.Kind);
        Assert.Equal(s.Headers, loaded.Headers);
        Assert.Equal("svc", loaded.Owner);
    }

    [Fact]
    public async Task Cancel_deletes_the_job_is_idempotent_and_blocks_reschedule()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);

        Assert.Equal(CancelOutcome.Cancelled, await _provider.CancelAsync(s.Id, null, default));
        Assert.Equal(CancelOutcome.AlreadyCancelled, await _provider.CancelAsync(s.Id, null, default));
        Assert.Equal(DeletedState.StateName, _storage.GetConnection().GetJobData(JobIdOf(s.Id))!.State);
        Assert.Equal(RescheduleOutcome.Cancelled, (await _provider.RescheduleAsync(s.Id, null, DateTimeOffset.UtcNow.AddHours(2), default)).Outcome);
        Assert.Equal(ScheduleStatus.Cancelled, await StatusAsync(s));
        Assert.Equal(CancelOutcome.NotFound, await _provider.CancelAsync(ScheduleId.New(), null, default));
    }

    [Fact]
    public async Task Cancel_and_reschedule_once_a_worker_has_the_job_are_too_late_and_change_nothing()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);
        var jobId = JobIdOf(s.Id);
        Assert.True(_client.ChangeState(jobId, new WorkerHasIt(), ScheduledState.StateName));   // a worker took it

        Assert.Equal(ScheduleStatus.Dispatching, await StatusAsync(s));
        Assert.Equal(CancelOutcome.TooLate, await _provider.CancelAsync(s.Id, null, default));
        Assert.Equal(RescheduleOutcome.TooLate, (await _provider.RescheduleAsync(s.Id, null, DateTimeOffset.UtcNow.AddHours(2), default)).Outcome);
        Assert.Equal(ProcessingState.StateName, _storage.GetConnection().GetJobData(jobId)!.State);

        Assert.True(_client.ChangeState(jobId, new SucceededState(null, 1, 1), ProcessingState.StateName));
        Assert.Equal(ScheduleStatus.Dispatched, await StatusAsync(s));
        Assert.Equal(CancelOutcome.TooLate, await _provider.CancelAsync(s.Id, null, default));
    }

    [Fact]
    public async Task A_job_that_failed_for_good_is_reported_failed_with_its_error()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);
        var jobId = JobIdOf(s.Id);
        _storage.GetConnection().SetJobParameter(jobId, "RetryCount", "10");                 // attempts exhausted: AutomaticRetry now lets it fail for good
        _client.ChangeState(jobId, new FailedState(new InvalidOperationException("broker said no")), ScheduledState.StateName);

        var info = (await _provider.GetAsync(s.Id, null, default))!;
        Assert.Equal(ScheduleStatus.Failed, info.Status);
        Assert.Contains("broker said no", info.LastError);
        Assert.Equal(CancelOutcome.TooLate, await _provider.CancelAsync(s.Id, null, default));
    }

    [Fact]
    public async Task Reschedule_moves_the_job_and_the_reported_due_time()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);
        var later = DateTimeOffset.UtcNow.AddHours(5);

        var moved = await _provider.RescheduleAsync(s.Id, null, later, default);

        Assert.Equal(RescheduleOutcome.Rescheduled, moved.Outcome);
        Assert.Equal(later.UtcDateTime, (await _provider.GetAsync(s.Id, null, default))!.DueAtUtc.UtcDateTime, TimeSpan.FromMilliseconds(1));
        var data = _storage.GetConnection().GetStateData(JobIdOf(s.Id))!;
        Assert.Equal(ScheduledState.StateName, data.Name);
        Assert.Equal(later.UtcDateTime, Hangfire.Common.JobHelper.DeserializeDateTime(data.Data["EnqueueAt"]), TimeSpan.FromSeconds(1));
    }

    [Fact]
    public void The_hangfire_due_time_is_rounded_up_to_the_second_because_hangfire_truncates_its_schedule_index()
    {
        var due = new DateTimeOffset(2030, 1, 1, 12, 0, 5, 900, TimeSpan.Zero);
        Assert.Equal(new DateTimeOffset(2030, 1, 1, 12, 0, 6, TimeSpan.Zero), HangfireScheduleStore.CeilToSecond(due));
        Assert.Equal(due.AddMilliseconds(-900), HangfireScheduleStore.CeilToSecond(due.AddMilliseconds(-900)));   // already whole: unchanged
    }

    [Fact]
    public async Task A_job_that_starts_before_its_due_time_waits_and_a_far_early_start_is_retried()
    {
        var s = Submission(TimeSpan.FromSeconds(1));
        await _provider.CreateAsync(s, default);
        var dispatcher = new CountingDispatcher();
        var job = new HangfireDispatchJob(_store, dispatcher, NullLogger<HangfireDispatchJob>.Instance);
        await job.RunAsync(s.Id.Value, default);
        Assert.True(DateTimeOffset.UtcNow >= s.DueAtUtc - TimeSpan.FromMilliseconds(5));                  // waited out the gap
        Assert.Single(dispatcher.Sent);

        var far = Submission(TimeSpan.FromMinutes(10));
        await _provider.CreateAsync(far, default);
        await Assert.ThrowsAsync<InvalidOperationException>(() => job.RunAsync(far.Id.Value, default));  // fails loudly: Hangfire retries later
        Assert.Single(dispatcher.Sent);
    }

    [Fact]
    public async Task Creation_is_idempotent_for_the_same_content_and_a_conflict_otherwise()
    {
        var first = Submission(TimeSpan.FromHours(1), owner: "svc-a", key: "reminder-1", fingerprint: "fp-1");
        var created = await _provider.CreateAsync(first, default);
        var replay = await _provider.CreateAsync(first with { Id = ScheduleId.New(), MessageId = Guid.NewGuid() }, default);

        Assert.Equal(CreateOutcome.Created, created.Outcome);
        Assert.Equal(CreateOutcome.AlreadyExists, replay.Outcome);
        Assert.Equal(first.Id, replay.Id);
        Assert.Equal(first.MessageId, replay.MessageId);
        await Assert.ThrowsAsync<ScheduleConflictException>(() =>
            _provider.CreateAsync(Submission(TimeSpan.FromHours(1), owner: "svc-a", key: "reminder-1", fingerprint: "fp-2"), default));
        var other = await _provider.CreateAsync(Submission(TimeSpan.FromHours(1), owner: "svc-b", key: "reminder-1", fingerprint: "fp-2"), default);
        Assert.Equal(CreateOutcome.Created, other.Outcome);                              // keys are scoped per owner
        Assert.Equal(2, _storage.GetMonitoringApi().ScheduledCount());                   // exactly two jobs
    }

    [Fact]
    public async Task Concurrent_creates_with_one_key_store_one_schedule_and_one_job()
    {
        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ =>
            _provider.CreateAsync(Submission(TimeSpan.FromHours(1), key: "same", fingerprint: "fp"), default)));

        Assert.Equal(1, results.Count(r => r.Outcome == CreateOutcome.Created));
        Assert.Single(results.Select(r => r.Id).Distinct());
        Assert.Equal(1, _storage.GetMonitoringApi().ScheduledCount());
    }

    [Fact]
    public async Task A_body_that_is_not_utf8_text_round_trips_byte_for_byte()
    {
        var s = Submission(TimeSpan.FromHours(1)) with { Body = new byte[] { 0xFF, 0xFE, 0x00, 0x80, 0xC3, 0x28 } };
        await _provider.CreateAsync(s, default);
        Assert.Equal(s.Body.ToArray(), _store.LoadSubmission(s.Id, out _)!.Body.ToArray());
    }

    [Fact]
    public async Task An_idempotency_key_is_reusable_once_its_record_has_expired_and_a_half_created_schedule_is_completed()
    {
        var first = Submission(TimeSpan.FromHours(1), key: "k", fingerprint: "fp");
        await _provider.CreateAsync(first, default);
        // Hangfire's expiration manager deletes expired hashes on its own schedule; simulate that having happened.
        await using (var source = Npgsql.NpgsqlDataSource.Create(_connectionString))
        await using (var delete = source.CreateCommand("DELETE FROM hangfire.hash WHERE key = $1"))
        {
            delete.Parameters.AddWithValue("polytransit:schedule:" + first.Id.Value);
            Assert.True(await delete.ExecuteNonQueryAsync() > 0);   // one row per hash field
        }
        Assert.Null(await _provider.GetAsync(first.Id, null, default));                    // expired

        var again = await _provider.CreateAsync(Submission(TimeSpan.FromHours(1), key: "k", fingerprint: "fp"), default);
        Assert.Equal(CreateOutcome.Created, again.Outcome);                                // the key is free again, not an error forever
    }

    [Fact]
    public async Task A_failed_reschedule_leaves_the_recorded_due_time_unchanged()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);
        _client.ChangeState(JobIdOf(s.Id), new WorkerHasIt(), ScheduledState.StateName);   // a worker has it
        var before = (await _provider.GetAsync(s.Id, null, default))!.DueAtUtc;

        Assert.Equal(RescheduleOutcome.TooLate, (await _provider.RescheduleAsync(s.Id, null, DateTimeOffset.UtcNow.AddHours(9), default)).Outcome);
        Assert.Equal(before, (await _provider.GetAsync(s.Id, null, default))!.DueAtUtc);
    }

    [Fact]
    public async Task A_schedule_is_visible_only_to_its_owner()
    {
        var s = Submission(TimeSpan.FromHours(1), owner: "svc-a");
        await _provider.CreateAsync(s, default);

        Assert.NotNull(await _provider.GetAsync(s.Id, "svc-a", default));
        Assert.Null(await _provider.GetAsync(s.Id, "svc-b", default));
        Assert.Null(await _provider.GetAsync(s.Id, null, default));
        Assert.Equal(CancelOutcome.NotFound, await _provider.CancelAsync(s.Id, "svc-b", default));
        Assert.Equal(RescheduleOutcome.NotFound, (await _provider.RescheduleAsync(s.Id, "svc-b", DateTimeOffset.UtcNow, default)).Outcome);
    }

    [Fact]
    public async Task The_dispatch_job_publishes_the_frozen_bytes_once_marks_dispatched_and_skips_a_rerun_or_a_cancelled_schedule()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        var dispatcher = new CountingDispatcher();
        var job = new HangfireDispatchJob(_store, dispatcher, NullLogger<HangfireDispatchJob>.Instance);

        await job.RunAsync(s.Id.Value, default);
        await job.RunAsync(s.Id.Value, default);                                           // a re-run after success does nothing

        var sent = Assert.Single(dispatcher.Sent);
        Assert.Equal(s.Body.ToArray(), sent.Body.ToArray());
        Assert.Equal(s.MessageId, sent.MessageId);
        Assert.Equal(ScheduleStatus.Dispatched, await StatusAsync(s));

        var cancelled = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(cancelled, default);
        await _provider.CancelAsync(cancelled.Id, null, default);
        await job.RunAsync(cancelled.Id.Value, default);                                   // lost the race: skipped
        Assert.Single(dispatcher.Sent);

        await Assert.ThrowsAsync<InvalidOperationException>(() => job.RunAsync(ScheduleId.New().Value, default));   // no record: fail loudly, never a silent success
    }

    [Fact]
    public async Task A_failing_dispatch_throws_so_hangfire_retries_and_the_record_stays_scheduled()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        var job = new HangfireDispatchJob(_store, new CountingDispatcher { Fail = true }, NullLogger<HangfireDispatchJob>.Instance);

        await Assert.ThrowsAsync<TimeoutException>(() => job.RunAsync(s.Id.Value, default));

        _store.LoadSubmission(s.Id, out var state);
        Assert.Equal("scheduled", state);
    }

    [Fact]
    public async Task A_storage_failure_recording_the_dispatch_does_not_fail_the_job_or_republish()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        var dispatcher = new CountingDispatcher();
        var failing = new FailingMarkStore(_storage, _client);
        var job = new HangfireDispatchJob(failing, dispatcher, NullLogger<HangfireDispatchJob>.Instance);

        await job.RunAsync(s.Id.Value, default);                                          // the message is out; the failed bookkeeping is retried, then logged

        Assert.Single(dispatcher.Sent);
        Assert.Equal(6, failing.Attempts);
    }

    private sealed class FailingMarkStore(JobStorage storage, IBackgroundJobClient client) : HangfireScheduleStore(storage, client, new HangfireSchedulingOptions())
    {
        public int Attempts;
        public override void MarkDispatched(ScheduleId id) { Attempts++; throw new InvalidOperationException("could not serialize access"); }
    }

    [Fact]
    public void The_provider_reports_what_it_supports()
    {
        var c = _provider.Capabilities;
        Assert.Equal("hangfire", c.Provider);
        Assert.True(c.Events && c.Commands && c.Cancel && c.Reschedule && c.IdempotentCreate && c.Durable && c.OwnerChecks);
    }

    /// <summary>What a Hangfire worker moves a job to when it picks it up (the real state's constructor is internal to Hangfire).</summary>
    private sealed class WorkerHasIt : IState
    {
        public string Name => ProcessingState.StateName;
        public string? Reason => null;
        public bool IsFinal => false;
        public bool IgnoreJobLoadException => false;
        public Dictionary<string, string> SerializeData() => new() { ["ServerId"] = "server-1", ["WorkerId"] = "worker-1", ["StartedAt"] = Hangfire.Common.JobHelper.SerializeDateTime(DateTime.UtcNow) };
    }

    private sealed class CountingDispatcher : IScheduledMessageDispatcher
    {
        public List<ScheduleSubmission> Sent { get; } = [];
        public bool Fail { get; init; }

        public Task DispatchAsync(ScheduleSubmission submission, CancellationToken cancellationToken)
        {
            if (Fail) throw new TimeoutException("confirm timed out");
            Sent.Add(submission);
            return Task.CompletedTask;
        }
    }
}

/// <summary>Hangfire scheduling over a persistent Hangfire store and a real broker (ADR 010): a scheduling-only service and a separate Hangfire server.</summary>
[Collection("rabbit")]   // serialized with the other broker tests: they share one broker and process-wide trace listeners
public class HangfireEndToEndTests(TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg) : IClassFixture<TestRegistry>
{
    private static void UseStorage(IServiceCollection s, string connection)
    {
        var storage = HangfireTestStorage.Create(connection);
        s.AddSingleton(storage);
        s.AddSingleton<IBackgroundJobClient>(new BackgroundJobClient(storage));
    }

    private async Task<(string Connection, TestApp Scheduling)> SchedulerAsync()
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        var app = await TestApp.StartAsync(registry, rabbit, "scheduler", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.AddCommandSender<OrderSubmitted>();
            // Scheduling only: Hangfire storage, no Hangfire server in this process.
            o.ConfigureServices(s => { UseStorage(s, connection); s.AddHangfireScheduling(configureScheduling: x => x.Owner = "orders-service"); });
        });
        return (connection, app);
    }

    private async Task<TestApp> ServerAsync(string connection, Action<PolyTransit.RabbitMQ.Configuration.RabbitMqOptions>? rabbitTune = null) =>
        await TestApp.StartAsync(registry, rabbit, "hangfire-server", o =>
            o.ConfigureServices(s =>
            {
                UseStorage(s, connection);
                s.AddHangfireScheduling();
                s.AddHostedService<HangfireServerHost>();
            }), tune: rabbitTune);

    private static Task<bool> UntilAsync(Func<bool> cond, TimeSpan wait) => Raw.UntilAsync(cond, wait);

    [Fact]
    public async Task A_scheduled_event_reaches_a_consumer_after_the_due_time_and_not_before()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        await using var server = await ServerAsync(connection);
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();
        var order = new OrderSubmitted(Guid.NewGuid(), 42m, DateTimeOffset.UtcNow);
        var due = DateTimeOffset.UtcNow.AddSeconds(5);

        var result = await scheduler.ScheduleEventAsync(order, due, new ScheduleOptions { CorrelationId = "order-42", IdempotencyKey = $"order-42:{order.OrderId}" });
        Assert.Equal("hangfire", scheduler.Capabilities.Provider);

        await Task.Delay(2500);
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == order.OrderId);
        Assert.Equal(ScheduleStatus.Scheduled, (await scheduler.GetStatusAsync(result.Id))!.Status);

        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(40)));
        var received = consumer.Received.Messages.Single(m => m.Message.OrderId == order.OrderId);
        Assert.True(DateTimeOffset.UtcNow >= due - TimeSpan.FromMilliseconds(50));
        Assert.Equal(result.MessageId, received.MessageId);
        Assert.Equal("order-42", received.CorrelationId);
        Assert.Equal(scheduling.Name, received.Source);
        Assert.True(await UntilAsync(() => scheduler.GetStatusAsync(result.Id).Result?.Status == ScheduleStatus.Dispatched, TimeSpan.FromSeconds(15)));
    }

    [Fact]
    public async Task A_scheduled_command_goes_to_one_endpoint_and_a_cancelled_one_never_arrives()
    {
        CommandHandled.Seen.Clear();
        var endpoint = $"billing-{Guid.NewGuid():N}"[..20];
        await using var handler = await TestApp.StartAsync(registry, rabbit, "h", o => o.AddCommandHandler<OrderSubmitted, CommandHandled>(), name: endpoint);
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        await using var server = await ServerAsync(connection);
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();

        var keep = await scheduler.ScheduleCommandAsync(endpoint, new OrderSubmitted(Guid.NewGuid(), 1m, DateTimeOffset.UtcNow), DateTimeOffset.UtcNow.AddSeconds(3));
        var drop = await scheduler.ScheduleCommandAsync(endpoint, new OrderSubmitted(Guid.NewGuid(), 2m, DateTimeOffset.UtcNow), DateTimeOffset.UtcNow.AddSeconds(4));
        Assert.Equal(CancelOutcome.Cancelled, await scheduler.CancelAsync(drop.Id));

        Assert.True(await UntilAsync(() => CommandHandled.Seen.Count >= 1, TimeSpan.FromSeconds(40)));
        await Task.Delay(4000);
        Assert.Equal(keep.MessageId, Assert.Single(CommandHandled.Seen).MessageId);
        Assert.Equal(ScheduleStatus.Cancelled, (await scheduler.GetStatusAsync(drop.Id))!.Status);
    }

    [Fact]
    public async Task Scheduling_survives_a_restart_because_state_lives_in_the_hangfire_store()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        var (connection, scheduling) = await SchedulerAsync();
        var order = new OrderSubmitted(Guid.NewGuid(), 7m, DateTimeOffset.UtcNow);
        var result = await scheduling.Services.GetRequiredService<IMessageScheduler>().ScheduleEventAsync(order, DateTimeOffset.UtcNow.AddSeconds(3));
        await scheduling.DisposeAsync();                                                   // the scheduling service is gone; no Hangfire server existed yet

        await using var server = await ServerAsync(connection);                            // a server starts later and finds the job
        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(40)));

        await using var again = await TestApp.StartAsync(registry, rabbit, "scheduler2", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.ConfigureServices(s => { UseStorage(s, connection); s.AddHangfireScheduling(configureScheduling: x => x.Owner = "orders-service"); });
        });
        Assert.True(await UntilAsync(() => again.Services.GetRequiredService<IMessageScheduler>().GetStatusAsync(result.Id).Result?.Status == ScheduleStatus.Dispatched, TimeSpan.FromSeconds(15)));
    }

    [Fact]
    public async Task A_schedule_due_while_the_broker_is_down_is_retried_and_delivered_when_it_returns()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        await using var server = await ServerAsync(connection, r => r.ConfirmTimeout = TimeSpan.FromSeconds(2));
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();
        var order = new OrderSubmitted(Guid.NewGuid(), 9m, DateTimeOffset.UtcNow);

        await rabbit.PauseAsync();
        try
        {
            await scheduler.ScheduleEventAsync(order, DateTimeOffset.UtcNow.AddSeconds(1));       // scheduling needs only the Hangfire store
            await Task.Delay(6000);
            Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == order.OrderId);
        }
        finally { await rabbit.UnpauseAsync(); }

        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(90)));
    }

    [Fact]
    public async Task Two_hangfire_servers_never_dispatch_the_same_schedule_twice()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        await using var server1 = await ServerAsync(connection);
        await using var server2 = await ServerAsync(connection);
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();
        for (var i = 0; i < 20; i++)
            await scheduler.ScheduleEventAsync(new OrderSubmitted(Guid.NewGuid(), i, DateTimeOffset.UtcNow), DateTimeOffset.UtcNow.AddSeconds(3));

        Assert.True(await UntilAsync(() => consumer.Received.Messages.Count >= 20, TimeSpan.FromSeconds(60)));
        await Task.Delay(2500);
        Assert.Equal(20, consumer.Received.Messages.Select(m => m.MessageId).Distinct().Count());
        Assert.Equal(20, consumer.Received.Messages.Count);
    }

    [Fact]
    public async Task An_invalid_payload_is_rejected_at_schedule_time_and_no_job_is_created()
    {
        var (connection, scheduling) = await SchedulerAsync();
        await using var _ = scheduling;
        var scheduler = scheduling.Services.GetRequiredService<IMessageScheduler>();

        await Assert.ThrowsAsync<PolyTransit.Contracts.ContractValidationException>(() =>
            scheduler.ScheduleEventAsync(new OrderSubmitted(Guid.NewGuid(), -5m, DateTimeOffset.UtcNow), DateTimeOffset.UtcNow.AddMinutes(1)));
        Assert.Equal(0, HangfireTestStorage.Create(connection).GetMonitoringApi().ScheduledCount());
    }
}
