using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using PolyTransit.Consumers;
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.Quartz;
using Quartz;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>Quartz's persistent AdoJobStore on PostgreSQL, one database per test, schema from the shipped docs file.</summary>
public static class QuartzTestStore
{
    public static async Task<string> CreateDatabaseAsync(string adminConnectionString)
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(adminConnectionString);
        await using var source = NpgsqlDataSource.Create(connection);
        await using var command = source.CreateCommand(await File.ReadAllTextAsync(Path.Combine(AppContext.BaseDirectory, "scheduling-quartz-postgres.sql")));
        await command.ExecuteNonQueryAsync();
        return connection;
    }

    /// <summary>Each test has its own database and pool; keep the pools small and short-lived so the whole suite stays under the server's connection limit.</summary>
    private static string Small(string connection) => connection + ";Maximum Pool Size=6;Connection Idle Lifetime=2;Connection Pruning Interval=1";

    /// <summary>Quartz on the shared store. <paramref name="server"/> starts a scheduler that fires jobs; without it the process can only schedule.</summary>
    public static void Add(IServiceCollection services, string connection, bool server, string name = "polytransit-test", bool clustered = false)
    {
        services.AddQuartz(q =>
        {
            q.ConfigureScheduler(o => { o.InstanceName = name; o.MaxBatchSize = 5; if (clustered) o.GenerateInstanceId = true; });
            q.UsePersistentStore(s =>
            {
                s.ConfigureStore(o => o.StoreJobDataAsStrings = true);      // the job data map holds strings only (the data contract in ADR 011)
                s.UsePostgres(Small(connection));
                s.UseSystemTextJsonSerializer();
                if (clustered) s.UseClustering(c => { c.CheckinInterval = TimeSpan.FromSeconds(2); c.CheckinMisfireThreshold = TimeSpan.FromSeconds(4); });
            });
        });
        if (server) services.AddQuartzHostedService(o => o.WaitForJobsToComplete = true);
    }
}

[Collection("postgres")]
public class QuartzStoreTests(PostgresFixture pg) : IAsyncLifetime
{
    private ServiceProvider _services = null!;
    private QuartzScheduleStore _store = null!;
    private IScheduleProvider _provider = null!;
    private IScheduler _scheduler = null!;

    public async Task InitializeAsync()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var services = new ServiceCollection().AddLogging();
        QuartzTestStore.Add(services, connection, server: false);
        services.AddSingleton(new QuartzSchedulingOptions { Retention = TimeSpan.Zero });
        services.AddSingleton<QuartzScheduleStore>();
        _services = services.BuildServiceProvider();
        _store = _services.GetRequiredService<QuartzScheduleStore>();
        _provider = new QuartzScheduleProvider(_store);
        _scheduler = await _services.GetRequiredService<ISchedulerFactory>().GetScheduler();   // not started: nothing fires, state can be driven by hand
    }

    public async Task DisposeAsync()
    {
        await _services.DisposeAsync();
        NpgsqlConnection.ClearAllPools();
    }

    internal static ScheduleSubmission Submission(TimeSpan due, string? owner = null, string? key = null, string? fingerprint = null, ScheduleKind kind = ScheduleKind.Event, string? endpoint = null)
    {
        var messageId = Guid.NewGuid();
        var body = $$$"""{"messageId":"{{{messageId}}}","messageType":"orders.order-submitted","payload":{"secret":"do-not-leak"}}""";
        return new ScheduleSubmission(
            ScheduleId.New(), kind, "orders.order-submitted", "1.0", endpoint, DateTimeOffset.UtcNow + due, messageId,
            System.Text.Encoding.UTF8.GetBytes(body),
            new Dictionary<string, string> { ["x-message-id"] = messageId.ToString(), ["x-message-type"] = "orders.order-submitted" },
            DateTimeOffset.UtcNow, key, fingerprint ?? Guid.NewGuid().ToString("N"), owner);
    }

    private async Task<ScheduleStatus> StatusAsync(ScheduleSubmission s) => (await _provider.GetAsync(s.Id, s.Owner, default))!.Status;

    [Fact]
    public async Task The_schedule_is_a_durable_recoverable_job_with_string_only_data_and_one_trigger_at_the_due_time()
    {
        var s = Submission(TimeSpan.FromHours(1));
        Assert.Equal(CreateOutcome.Created, (await _provider.CreateAsync(s, default)).Outcome);

        var job = (await _scheduler.GetJobDetail(QuartzScheduleStore.JobKeyOf(s.Id)))!;
        Assert.True(job.Durable);
        Assert.True(job.RequestsRecovery);
        Assert.Equal(typeof(QuartzDispatchJob), job.JobType);
        Assert.All(job.JobDataMap.Values, v => Assert.IsType<string>(v));                  // the defined data contract: flat strings, no serialized .NET objects
        Assert.Equal("scheduled", job.JobDataMap.GetString("pt.state"));
        Assert.Equal(Convert.ToBase64String(s.Body.Span), job.JobDataMap.GetString("pt.bodyb64"));
        var trigger = Assert.Single(await _scheduler.GetTriggersOfJob(job.Key));
        Assert.Equal(s.DueAtUtc.UtcDateTime, trigger.StartTimeUtc.UtcDateTime, TimeSpan.FromMilliseconds(1));
        Assert.Equal(ScheduleStatus.Scheduled, await StatusAsync(s));
    }

    [Fact]
    public async Task The_frozen_message_is_read_back_exactly_and_a_body_that_is_not_utf8_round_trips()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10), kind: ScheduleKind.Command, endpoint: "billing", owner: "svc") with { Body = new byte[] { 0xFF, 0xFE, 0x00, 0x80, 0xC3, 0x28 } };
        await _provider.CreateAsync(s, default);

        var (loaded, attempts) = (await _store.LoadForDispatchAsync(_scheduler, QuartzScheduleStore.JobKeyOf(s.Id), default))!.Value;
        Assert.Equal(0, attempts);
        Assert.Equal(s.Body.ToArray(), loaded.Body.ToArray());
        Assert.Equal(s.MessageId, loaded.MessageId);
        Assert.Equal("billing", loaded.Endpoint);
        Assert.Equal(ScheduleKind.Command, loaded.Kind);
        Assert.Equal(s.Headers, loaded.Headers);
        Assert.Equal("svc", loaded.Owner);
    }

    [Fact]
    public async Task Cancel_removes_the_trigger_is_idempotent_and_blocks_reschedule()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);

        Assert.Equal(CancelOutcome.Cancelled, await _provider.CancelAsync(s.Id, null, default));
        Assert.Equal(CancelOutcome.AlreadyCancelled, await _provider.CancelAsync(s.Id, null, default));
        Assert.Empty(await _scheduler.GetTriggersOfJob(QuartzScheduleStore.JobKeyOf(s.Id)));
        Assert.Equal(RescheduleOutcome.Cancelled, (await _provider.RescheduleAsync(s.Id, null, DateTimeOffset.UtcNow.AddHours(2), default)).Outcome);
        Assert.Equal(ScheduleStatus.Cancelled, await StatusAsync(s));
        Assert.Equal(CancelOutcome.NotFound, await _provider.CancelAsync(ScheduleId.New(), null, default));
    }

    [Fact]
    public async Task Cancel_and_reschedule_after_the_dispatcher_claimed_the_trigger_are_too_late_and_change_nothing()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);
        var trigger = Assert.Single(await _scheduler.GetTriggersOfJob(QuartzScheduleStore.JobKeyOf(s.Id)));
        Assert.True(await _store.TryClaimAsync(_scheduler, trigger.Key, default));          // the firing job wins the trigger
        Assert.False(await _store.TryClaimAsync(_scheduler, trigger.Key, default));         // and nobody else can

        Assert.Equal(ScheduleStatus.Dispatching, await StatusAsync(s));
        Assert.Equal(CancelOutcome.TooLate, await _provider.CancelAsync(s.Id, null, default));
        Assert.Equal(RescheduleOutcome.TooLate, (await _provider.RescheduleAsync(s.Id, null, DateTimeOffset.UtcNow.AddHours(2), default)).Outcome);

        await _store.MarkDispatchedAsync(_scheduler, QuartzScheduleStore.JobKeyOf(s.Id), default);
        Assert.Equal(ScheduleStatus.Dispatched, await StatusAsync(s));
        Assert.Equal(CancelOutcome.TooLate, await _provider.CancelAsync(s.Id, null, default));
    }

    [Fact]
    public async Task A_stale_trigger_cannot_claim_after_a_reschedule_replaced_it()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);
        var old = Assert.Single(await _scheduler.GetTriggersOfJob(QuartzScheduleStore.JobKeyOf(s.Id)));

        await _provider.RescheduleAsync(s.Id, null, DateTimeOffset.UtcNow.AddHours(3), default);

        Assert.False(await _store.TryClaimAsync(_scheduler, old.Key, default));            // a firing of the replaced trigger owns nothing
        Assert.Equal(ScheduleStatus.Scheduled, await StatusAsync(s));
    }

    [Fact]
    public async Task Reschedule_moves_the_trigger_and_the_reported_due_time()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);
        var later = DateTimeOffset.UtcNow.AddHours(5);

        var moved = await _provider.RescheduleAsync(s.Id, null, later, default);

        Assert.Equal(RescheduleOutcome.Rescheduled, moved.Outcome);
        var info = (await _provider.GetAsync(s.Id, null, default))!;
        Assert.Equal(later.UtcDateTime, info.DueAtUtc.UtcDateTime, TimeSpan.FromMilliseconds(1));
        Assert.Single(await _scheduler.GetTriggersOfJob(QuartzScheduleStore.JobKeyOf(s.Id)));   // replaced, not duplicated
    }

    [Fact]
    public async Task Creation_is_idempotent_for_the_same_content_and_a_conflict_otherwise_scoped_per_owner()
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
        Assert.Equal(CreateOutcome.Created, (await _provider.CreateAsync(Submission(TimeSpan.FromHours(1), owner: "svc-b", key: "reminder-1", fingerprint: "fp-2"), default)).Outcome);
        Assert.Equal(2, (await _scheduler.GetJobKeys(GroupMatcher<JobKey>.GroupEquals(QuartzScheduleStore.JobGroup))).Count);
    }

    [Fact]
    public async Task A_reschedule_updates_the_recorded_due_time_and_a_failed_schedule_is_cleaned_up_like_any_finished_one()
    {
        var s = Submission(TimeSpan.FromHours(1), key: "f", fingerprint: "fp");
        await _provider.CreateAsync(s, default);
        var later = DateTimeOffset.UtcNow.AddHours(4);
        await _provider.RescheduleAsync(s.Id, null, later, default);

        var job = (await _scheduler.GetJobDetail(QuartzScheduleStore.JobKeyOf(s.Id)))!;
        Assert.Equal(later.UtcDateTime, DateTime.Parse(job.JobDataMap.GetString("pt.due")!, null, System.Globalization.DateTimeStyles.RoundtripKind), TimeSpan.FromMilliseconds(1));

        await _store.MarkFailedAsync(_scheduler, QuartzScheduleStore.JobKeyOf(s.Id), "broker said no", default);
        Assert.Equal(ScheduleStatus.Failed, (await _provider.GetAsync(s.Id, null, default))!.Status);
        Assert.Equal(1, await _store.CleanupAsync(default));
        Assert.Null(await _provider.GetAsync(s.Id, null, default));
    }

    [Fact]
    public async Task Concurrent_creates_with_one_key_store_one_schedule_and_one_trigger()
    {
        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ =>
            _provider.CreateAsync(Submission(TimeSpan.FromHours(1), key: "same", fingerprint: "fp"), default)));

        Assert.Equal(1, results.Count(r => r.Outcome == CreateOutcome.Created));
        Assert.Single(results.Select(r => r.Id).Distinct());
        Assert.Single(await _scheduler.GetJobKeys(GroupMatcher<JobKey>.GroupEquals(QuartzScheduleStore.JobGroup)));
        Assert.Single(await _scheduler.GetTriggerKeys(GroupMatcher<TriggerKey>.GroupEquals(QuartzScheduleStore.JobGroup)));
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
    public async Task Cleanup_removes_finished_schedules_and_frees_their_idempotency_key_but_keeps_pending_ones()
    {
        var done = Submission(TimeSpan.FromHours(1), key: "k", fingerprint: "fp");
        var pending = Submission(TimeSpan.FromHours(1), key: "p", fingerprint: "fp");
        await _provider.CreateAsync(done, default);
        await _provider.CreateAsync(pending, default);
        await _provider.CancelAsync(done.Id, null, default);

        Assert.Equal(1, await _store.CleanupAsync(default));

        Assert.Null(await _provider.GetAsync(done.Id, null, default));
        Assert.NotNull(await _provider.GetAsync(pending.Id, null, default));
        Assert.Equal(CreateOutcome.Created, (await _provider.CreateAsync(Submission(TimeSpan.FromHours(1), key: "k", fingerprint: "fp"), default)).Outcome);   // key is free again
        Assert.Equal(CreateOutcome.AlreadyExists, (await _provider.CreateAsync(Submission(TimeSpan.FromHours(1), key: "p", fingerprint: "fp"), default)).Outcome);
    }

    [Fact]
    public async Task A_marker_whose_schedule_is_gone_is_taken_over_instead_of_blocking_the_key_forever()
    {
        var s = Submission(TimeSpan.FromHours(1), key: "k", fingerprint: "fp");
        await _provider.CreateAsync(s, default);
        await _scheduler.DeleteJob(QuartzScheduleStore.JobKeyOf(s.Id));                      // the schedule vanished, the marker stayed

        var again = await _provider.CreateAsync(Submission(TimeSpan.FromHours(1), key: "k", fingerprint: "fp"), default);

        Assert.Equal(CreateOutcome.Created, again.Outcome);
    }

    [Fact]
    public void The_provider_reports_what_it_supports()
    {
        var c = _provider.Capabilities;
        Assert.Equal("quartz", c.Provider);
        Assert.True(c.Events && c.Commands && c.Cancel && c.Reschedule && c.IdempotentCreate && c.Durable && c.OwnerChecks);
    }
}

/// <summary>A started Quartz scheduler firing real dispatch jobs against a fake dispatcher, on the persistent store.</summary>
[Collection("postgres")]
public class QuartzDispatchTests(PostgresFixture pg)
{
    private sealed class Dispatcher : IScheduledMessageDispatcher
    {
        private readonly object _lock = new();
        public List<ScheduleSubmission> Sent { get; } = [];
        public int Failures;                                      // fail this many calls first
        public int Calls;
        public volatile bool BlockUntilInterrupted;                // wait for the job to be interrupted, like a dispatch caught by a shutdown
        public volatile bool Started;

        public async Task DispatchAsync(ScheduleSubmission submission, CancellationToken cancellationToken)
        {
            if (BlockUntilInterrupted)
            {
                Started = true;
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            lock (_lock)
            {
                Calls++;
                if (Failures > 0) { Failures--; throw new TimeoutException("confirm timed out"); }
                Sent.Add(submission);
            }
        }
    }

    private static ServiceProvider Host(string connection, bool server, Dispatcher dispatcher, QuartzSchedulingOptions? options = null, string name = "polytransit-test", bool clustered = false)
    {
        var services = new ServiceCollection().AddLogging(l => l.SetMinimumLevel(LogLevel.Warning));
        QuartzTestStore.Add(services, connection, server, name, clustered);
        services.AddSingleton(options ?? new QuartzSchedulingOptions { RetryInitialDelay = TimeSpan.FromMilliseconds(300), RetryMaxDelay = TimeSpan.FromSeconds(1) });
        services.AddSingleton<IScheduledMessageDispatcher>(dispatcher);
        services.AddSingleton<QuartzScheduleStore>();
        services.AddTransient<QuartzDispatchJob>();
        var provider = services.BuildServiceProvider();
        return provider;
    }

    private static async Task<IHost> StartAsync(string connection, Dispatcher dispatcher, QuartzSchedulingOptions? options = null, string name = "polytransit-test", bool clustered = false)
    {
        var host = new HostBuilder().ConfigureServices(s =>
        {
            s.AddLogging(l => l.SetMinimumLevel(LogLevel.Warning));
            QuartzTestStore.Add(s, connection, server: true, name, clustered);
            s.AddSingleton(options ?? new QuartzSchedulingOptions { RetryInitialDelay = TimeSpan.FromMilliseconds(300), RetryMaxDelay = TimeSpan.FromSeconds(1) });
            s.AddSingleton<IScheduledMessageDispatcher>(dispatcher);
            s.AddSingleton<QuartzScheduleStore>();
            s.AddTransient<QuartzDispatchJob>();
        }).Build();
        await host.StartAsync();
        return host;
    }

    private static QuartzScheduleProvider ProviderOf(IHost host) => new(host.Services.GetRequiredService<QuartzScheduleStore>());

    private static async Task<ScheduleStatus?> StatusAsync(QuartzScheduleProvider p, ScheduleSubmission s) => (await p.GetAsync(s.Id, null, default))?.Status;

    [Fact]
    public async Task A_schedule_is_dispatched_once_at_its_due_time_never_before()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var dispatcher = new Dispatcher();
        using var host = await StartAsync(connection, dispatcher);
        var provider = ProviderOf(host);
        var s = QuartzStoreTests.Submission(TimeSpan.FromSeconds(3));
        await provider.CreateAsync(s, default);

        await Task.Delay(1500);
        Assert.Empty(dispatcher.Sent);
        Assert.True(await Raw.UntilAsync(() => dispatcher.Sent.Count == 1, TimeSpan.FromSeconds(20)));
        Assert.True(DateTimeOffset.UtcNow >= s.DueAtUtc - TimeSpan.FromMilliseconds(50));
        Assert.Equal(s.MessageId, dispatcher.Sent[0].MessageId);
        Assert.Equal(s.Body.ToArray(), dispatcher.Sent[0].Body.ToArray());
        Assert.True(await Raw.UntilAsync(() => StatusAsync(provider, s).Result == ScheduleStatus.Dispatched, TimeSpan.FromSeconds(10)));
        await Task.Delay(1500);
        Assert.Single(dispatcher.Sent);
    }

    [Fact]
    public async Task Schedules_survive_a_restart_because_state_lives_in_the_job_store()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var dispatcher = new Dispatcher();
        ScheduleSubmission s;
        await using (var scheduling = Host(connection, server: false, dispatcher))                  // a scheduling-only process, no scheduler running
        {
            s = QuartzStoreTests.Submission(TimeSpan.FromSeconds(1));
            await new QuartzScheduleProvider(scheduling.GetRequiredService<QuartzScheduleStore>()).CreateAsync(s, default);
        }                                                                                           // ... and it is gone, and the schedule is overdue

        using var host = await StartAsync(connection, dispatcher);                                  // a scheduler starts later and finds it (misfire: fires now)

        Assert.True(await Raw.UntilAsync(() => dispatcher.Sent.Count == 1, TimeSpan.FromSeconds(30)));
        Assert.Equal(s.MessageId, dispatcher.Sent[0].MessageId);
    }

    [Fact]
    public async Task A_duplicate_trigger_for_one_schedule_dispatches_only_once()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var dispatcher = new Dispatcher();
        using var host = await StartAsync(connection, dispatcher);
        var provider = ProviderOf(host);
        var scheduler = await host.Services.GetRequiredService<ISchedulerFactory>().GetScheduler();
        var s = QuartzStoreTests.Submission(TimeSpan.FromSeconds(2));
        await provider.CreateAsync(s, default);
        var key = QuartzScheduleStore.JobKeyOf(s.Id);
        for (var i = 0; i < 2; i++)                                                                // extra triggers, as a stray duplicate or a bad client might add
            await scheduler.ScheduleJob(TriggerBuilder.Create().WithIdentity($"dup{i}", "polytransit").ForJob(key).StartAt(s.DueAtUtc).Build(), new ScheduleJobOptions());

        Assert.True(await Raw.UntilAsync(() => dispatcher.Sent.Count >= 1, TimeSpan.FromSeconds(20)));
        await Task.Delay(3000);

        Assert.Single(dispatcher.Sent);
        Assert.Equal(ScheduleStatus.Dispatched, await StatusAsync(provider, s));
    }

    [Fact]
    public async Task Cancellation_racing_the_due_time_is_decided_exactly_once()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var dispatcher = new Dispatcher();
        using var host = await StartAsync(connection, dispatcher);
        var provider = ProviderOf(host);
        var due = DateTimeOffset.UtcNow.AddSeconds(4);
        var all = new List<ScheduleSubmission>();
        for (var i = 0; i < 16; i++)
        {
            var s = QuartzStoreTests.Submission(TimeSpan.Zero) with { DueAtUtc = due };
            all.Add(s);
            await provider.CreateAsync(s, default);
        }

        await Task.Delay(due - DateTimeOffset.UtcNow - TimeSpan.FromMilliseconds(300));             // cancel right around the moment they fire
        var outcomes = new Dictionary<ScheduleId, CancelOutcome>();
        foreach (var s in all)
        {
            outcomes[s.Id] = await provider.CancelAsync(s.Id, null, default);
            await Task.Delay(40);
        }
        await Task.Delay(5000);

        foreach (var s in all)
        {
            var dispatched = dispatcher.Sent.Count(x => x.Id == s.Id);
            var status = await StatusAsync(provider, s);
            if (outcomes[s.Id] == CancelOutcome.Cancelled) { Assert.Equal(0, dispatched); Assert.Equal(ScheduleStatus.Cancelled, status); }
            else { Assert.Equal(CancelOutcome.TooLate, outcomes[s.Id]); Assert.Equal(1, dispatched); Assert.Equal(ScheduleStatus.Dispatched, status); }
        }
    }

    [Fact]
    public async Task A_dispatch_interrupted_after_the_claim_gets_its_trigger_back_and_is_delivered_later()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var dispatcher = new Dispatcher { BlockUntilInterrupted = true };
        using var host = await StartAsync(connection, dispatcher);
        var provider = ProviderOf(host);
        var scheduler = await host.Services.GetRequiredService<ISchedulerFactory>().GetScheduler();
        var s = QuartzStoreTests.Submission(TimeSpan.FromMilliseconds(300));
        await provider.CreateAsync(s, default);

        Assert.True(await Raw.UntilAsync(() => dispatcher.Started, TimeSpan.FromSeconds(20)));
        Assert.Equal(ScheduleStatus.Dispatching, await StatusAsync(provider, s));              // claimed: no trigger left
        Assert.True(await scheduler.Interrupt(QuartzScheduleStore.JobKeyOf(s.Id)));            // as a shutdown would

        dispatcher.BlockUntilInterrupted = false;
        Assert.True(await Raw.UntilAsync(() => dispatcher.Sent.Count == 1, TimeSpan.FromSeconds(30)));   // the restored trigger fires: not stranded
        Assert.Equal(s.MessageId, dispatcher.Sent[0].MessageId);
        Assert.True(await Raw.UntilAsync(() => StatusAsync(provider, s).Result == ScheduleStatus.Dispatched, TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task A_failing_dispatch_is_retried_with_the_attempts_counted_then_delivered()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var dispatcher = new Dispatcher { Failures = 2 };
        using var host = await StartAsync(connection, dispatcher);
        var provider = ProviderOf(host);
        var s = QuartzStoreTests.Submission(TimeSpan.FromMilliseconds(500));
        await provider.CreateAsync(s, default);

        Assert.True(await Raw.UntilAsync(() => dispatcher.Sent.Count == 1, TimeSpan.FromSeconds(30)));
        Assert.True(await Raw.UntilAsync(() => StatusAsync(provider, s).Result == ScheduleStatus.Dispatched, TimeSpan.FromSeconds(10)));
        var info = (await provider.GetAsync(s.Id, null, default))!;
        Assert.Equal(3, info.Attempts);
        Assert.Equal(3, dispatcher.Calls);
    }

    [Fact]
    public async Task A_schedule_that_keeps_failing_ends_failed_with_its_error_and_cannot_be_cancelled()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var dispatcher = new Dispatcher { Failures = int.MaxValue };
        using var host = await StartAsync(connection, dispatcher, new QuartzSchedulingOptions { MaxAttempts = 3, RetryInitialDelay = TimeSpan.FromMilliseconds(200), RetryMaxDelay = TimeSpan.FromMilliseconds(400) });
        var provider = ProviderOf(host);
        var s = QuartzStoreTests.Submission(TimeSpan.FromMilliseconds(300));
        await provider.CreateAsync(s, default);

        Assert.True(await Raw.UntilAsync(() => StatusAsync(provider, s).Result == ScheduleStatus.Failed, TimeSpan.FromSeconds(30)));
        var info = (await provider.GetAsync(s.Id, null, default))!;
        Assert.Contains("confirm timed out", info.LastError);
        Assert.Equal(3, dispatcher.Calls);
        Assert.Equal(CancelOutcome.TooLate, await provider.CancelAsync(s.Id, null, default));
    }

    [Fact]
    public async Task Two_clustered_schedulers_never_dispatch_the_same_schedule_twice()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var dispatcher = new Dispatcher();                                                          // shared on purpose: counts dispatches across both nodes
        using var node1 = await StartAsync(connection, dispatcher, name: "cluster", clustered: true);
        using var node2 = await StartAsync(connection, dispatcher, name: "cluster", clustered: true);
        var provider = ProviderOf(node1);
        var all = new List<ScheduleSubmission>();
        for (var i = 0; i < 20; i++)
        {
            var s = QuartzStoreTests.Submission(TimeSpan.FromSeconds(3));
            all.Add(s);
            await provider.CreateAsync(s, default);
        }

        Assert.True(await Raw.UntilAsync(() => dispatcher.Sent.Count >= 20, TimeSpan.FromSeconds(40)));
        await Task.Delay(2500);
        Assert.Equal(20, dispatcher.Sent.Count);
        Assert.Equal(20, dispatcher.Sent.Select(x => x.Id).Distinct().Count());
    }
}

/// <summary>Quartz scheduling over a persistent store and a real broker (ADR 011): a scheduling-only service and a separate Quartz scheduler node.</summary>
[Collection("rabbit")]
public class QuartzEndToEndTests(TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg) : IClassFixture<TestRegistry>
{
    private async Task<(string Connection, TestApp Scheduling)> SchedulerAsync()
    {
        var connection = await QuartzTestStore.CreateDatabaseAsync(pg.ConnectionString);
        var app = await TestApp.StartAsync(registry, rabbit, "scheduler", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.AddCommandSender<OrderSubmitted>();
            // Scheduling only: Quartz on the shared store, no scheduler started in this process.
            o.ConfigureServices(s => { QuartzTestStore.Add(s, connection, server: false); s.AddQuartzScheduling(configureScheduling: x => x.Owner = "orders-service"); });
        });
        return (connection, app);
    }

    private async Task<TestApp> ServerAsync(string connection) =>
        await TestApp.StartAsync(registry, rabbit, "quartz-server", o =>
            o.ConfigureServices(s => { QuartzTestStore.Add(s, connection, server: true); s.AddQuartzScheduling(); }));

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
        Assert.Equal("quartz", scheduler.Capabilities.Provider);

        await Task.Delay(2500);
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == order.OrderId);
        Assert.Equal(ScheduleStatus.Scheduled, (await scheduler.GetStatusAsync(result.Id))!.Status);

        Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(40)));
        var received = consumer.Received.Messages.Single(m => m.Message.OrderId == order.OrderId);
        Assert.True(DateTimeOffset.UtcNow >= due - TimeSpan.FromMilliseconds(50));
        Assert.Equal(result.MessageId, received.MessageId);
        Assert.Equal("order-42", received.CorrelationId);
        Assert.Equal(scheduling.Name, received.Source);
        Assert.True(await Raw.UntilAsync(() => scheduler.GetStatusAsync(result.Id).Result?.Status == ScheduleStatus.Dispatched, TimeSpan.FromSeconds(15)));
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

        Assert.True(await Raw.UntilAsync(() => CommandHandled.Seen.Count >= 1, TimeSpan.FromSeconds(40)));
        await Task.Delay(4000);
        Assert.Equal(keep.MessageId, Assert.Single(CommandHandled.Seen).MessageId);
        Assert.Equal(ScheduleStatus.Cancelled, (await scheduler.GetStatusAsync(drop.Id))!.Status);
    }

    [Fact]
    public async Task Scheduling_survives_a_restart_and_an_invalid_payload_is_rejected_before_anything_is_stored()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        var (connection, scheduling) = await SchedulerAsync();
        await Assert.ThrowsAsync<PolyTransit.Contracts.ContractValidationException>(() =>
            scheduling.Services.GetRequiredService<IMessageScheduler>().ScheduleEventAsync(new OrderSubmitted(Guid.NewGuid(), -5m, DateTimeOffset.UtcNow), DateTimeOffset.UtcNow.AddMinutes(1)));
        var order = new OrderSubmitted(Guid.NewGuid(), 7m, DateTimeOffset.UtcNow);
        var result = await scheduling.Services.GetRequiredService<IMessageScheduler>().ScheduleEventAsync(order, DateTimeOffset.UtcNow.AddSeconds(3));
        await scheduling.DisposeAsync();                                                           // the scheduling service is gone; no scheduler existed yet

        await using var server = await ServerAsync(connection);                                    // a scheduler node starts later and finds the job
        Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(40)));
        Assert.Single(consumer.Received.Messages, m => m.Message.OrderId == order.OrderId);

        await using var again = await TestApp.StartAsync(registry, rabbit, "scheduler2", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.ConfigureServices(s => { QuartzTestStore.Add(s, connection, server: false); s.AddQuartzScheduling(configureScheduling: x => x.Owner = "orders-service"); });
        });
        Assert.True(await Raw.UntilAsync(() => again.Services.GetRequiredService<IMessageScheduler>().GetStatusAsync(result.Id).Result?.Status == ScheduleStatus.Dispatched, TimeSpan.FromSeconds(15)));
    }
}
