using System.Collections.Concurrent;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PolyTransit.Client.Scheduling;
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.Postgres;

namespace PolyTransit.IntegrationTests;

/// <summary>A PostgreSQL database of its own per test class instance, so claims never see another test's rows.</summary>
public static class IsolatedDatabase
{
    /// <summary>Creates a database and returns a full connection string to it (a data source's own string omits the password).</summary>
    public static async Task<string> CreateConnectionStringAsync(string baseConnectionString)
    {
        var name = "t_" + Guid.NewGuid().ToString("N");
        await using (var admin = NpgsqlDataSource.Create(baseConnectionString))
        await using (var cmd = admin.CreateCommand($"CREATE DATABASE {name}")) await cmd.ExecuteNonQueryAsync();
        return new NpgsqlConnectionStringBuilder(baseConnectionString) { Database = name }.ConnectionString;
    }

    public static async Task<NpgsqlDataSource> CreateAsync(string baseConnectionString) =>
        NpgsqlDataSource.Create(await CreateConnectionStringAsync(baseConnectionString));
}

/// <summary>The native scheduler's store, provider and dispatch round against real PostgreSQL (ADR 009).</summary>
[Collection("postgres")]
public class SchedulerStoreTests(PostgresFixture pg) : IAsyncLifetime
{
    private NpgsqlDataSource _source = null!;
    private PostgresScheduleStore _store = null!;
    private PostgresScheduleProvider _provider = null!;
    private readonly RecordingTransport _transport = new();

    public async Task InitializeAsync()
    {
        _source = await IsolatedDatabase.CreateAsync(pg.ConnectionString);
        _store = new PostgresScheduleStore(_source);
        _provider = new PostgresScheduleProvider(_store);
    }

    public Task DisposeAsync() => _source.DisposeAsync().AsTask();

    private static readonly NativeSchedulerOptions Fast = new()
    {
        BatchSize = 50, Lease = TimeSpan.FromMinutes(1), MaxAttempts = 3, PollInterval = TimeSpan.FromMilliseconds(20),
        RetryInitialDelay = TimeSpan.FromMilliseconds(50), RetryMaxDelay = TimeSpan.FromMilliseconds(200),
    };

    private ScheduleDispatchRound Round(NativeSchedulerOptions? options = null, IScheduledMessageDispatcher? dispatcher = null) =>
        new(_store, dispatcher ?? new ScheduledMessageDispatcher(_transport, NullLogger<ScheduledMessageDispatcher>.Instance),
            options ?? Fast, NullLogger<ScheduleDispatchRound>.Instance);

    private static ScheduleSubmission Submission(
        TimeSpan due, string? owner = null, string? key = null, string? fingerprint = null, ScheduleKind kind = ScheduleKind.Event, string? endpoint = null)
    {
        var messageId = Guid.NewGuid();
        var body = $$$"""{"messageId":"{{{messageId}}}","messageType":"orders.order-submitted","payload":{"n":1}}""";
        return new ScheduleSubmission(
            ScheduleId.New(), kind, "orders.order-submitted", "1.0", endpoint, DateTimeOffset.UtcNow + due, messageId,
            System.Text.Encoding.UTF8.GetBytes(body),
            new Dictionary<string, string> { ["x-message-id"] = messageId.ToString(), ["x-message-type"] = "orders.order-submitted" },
            DateTimeOffset.UtcNow, key, fingerprint ?? Guid.NewGuid().ToString("N"), owner);
    }

    private async Task<ScheduleStatus> StatusAsync(ScheduleSubmission s) => (await _provider.GetAsync(s.Id, s.Owner, default))!.Status;

    private static async Task<bool> UntilAsync(Func<Task<bool>> cond, TimeSpan wait)
    {
        var end = DateTime.UtcNow + wait;
        while (DateTime.UtcNow < end) { if (await cond()) return true; await Task.Delay(25); }
        return await cond();
    }

    [Fact]
    public async Task The_embedded_schema_matches_the_shared_schema_file()
    {
        string Normalize(string s) => string.Join('\n', s.Split('\n').Where(l => !l.TrimStart().StartsWith("--")).Select(l => l.Trim()).Where(l => l.Length > 0));
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (!File.Exists(Path.Combine(dir.FullName, "docs", "scheduling-postgres.sql"))) dir = dir.Parent!;
        Assert.Equal(Normalize(File.ReadAllText(Path.Combine(dir.FullName, "docs", "scheduling-postgres.sql"))), Normalize(PostgresScheduleStore.Schema));
        await Task.CompletedTask;
    }

    [Fact]
    public async Task Concurrent_first_use_creates_the_schema_without_error()
    {
        await Task.WhenAll(Enumerable.Range(0, 6).Select(_ => new PostgresScheduleStore(_source).EnsureSchemaAsync()));
    }

    [Fact]
    public async Task A_due_schedule_is_dispatched_once_with_the_exact_frozen_bytes_and_headers()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        Assert.Equal(CreateOutcome.Created, (await _provider.CreateAsync(s, default)).Outcome);

        Assert.True(await Round().RunOnceAsync(default));
        var sent = Assert.Single(_transport.Sent);
        Assert.Equal(s.Body.ToArray(), sent.Body.ToArray());
        Assert.Equal(s.MessageId.ToString(), sent.Headers["x-message-id"]);
        Assert.Null(sent.Endpoint);
        var info = (await _provider.GetAsync(s.Id, null, default))!;
        Assert.Equal(ScheduleStatus.Dispatched, info.Status);
        Assert.NotNull(info.DispatchedAtUtc);
        Assert.Equal(1, info.Attempts);
        Assert.False(await Round().RunOnceAsync(default));              // nothing left; it is not dispatched again
        Assert.Single(_transport.Sent);
    }

    [Fact]
    public async Task A_command_is_dispatched_to_its_endpoint()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10), kind: ScheduleKind.Command, endpoint: "billing");
        await _provider.CreateAsync(s, default);
        var round = Round(dispatcher: new ScheduledMessageDispatcher(new CommandRecordingTransport(_transport), NullLogger<ScheduledMessageDispatcher>.Instance));
        await round.RunOnceAsync(default);
        Assert.Equal("billing", Assert.Single(_transport.Sent).Endpoint);
        Assert.Equal(ScheduleKind.Command, (await _provider.GetAsync(s.Id, null, default))!.Kind);
    }

    private sealed class CommandRecordingTransport(RecordingTransport inner) : PolyTransit.Transport.ICommandTransport
    {
        public Task StartAsync(CancellationToken ct) => inner.StartAsync(ct);
        public Task StopAsync(CancellationToken ct) => inner.StopAsync(ct);
        public Task PublishAsync(PolyTransit.Transport.OutboundTransportMessage m, CancellationToken ct) => inner.PublishAsync(m, ct);
    }

    [Fact]
    public async Task Nothing_is_dispatched_before_the_database_says_it_is_due()
    {
        var s = Submission(TimeSpan.FromSeconds(2));
        await _provider.CreateAsync(s, default);

        Assert.False(await Round().RunOnceAsync(default));
        Assert.Empty(_transport.Sent);
        Assert.Equal(ScheduleStatus.Scheduled, await StatusAsync(s));
        Assert.True(await UntilAsync(async () => { await Round().RunOnceAsync(default); return _transport.Sent.Count == 1; }, TimeSpan.FromSeconds(6)));
        var info = (await _provider.GetAsync(s.Id, null, default))!;
        Assert.True(info.DispatchedAtUtc >= s.DueAtUtc - TimeSpan.FromMilliseconds(5), $"dispatched at {info.DispatchedAtUtc:O}, due {s.DueAtUtc:O}");
    }

    [Fact]
    public async Task A_cancelled_schedule_is_never_dispatched_and_cancel_is_idempotent()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);

        Assert.Equal(CancelOutcome.Cancelled, await _provider.CancelAsync(s.Id, null, default));
        Assert.Equal(CancelOutcome.AlreadyCancelled, await _provider.CancelAsync(s.Id, null, default));
        Assert.Equal(RescheduleOutcome.Cancelled, (await _provider.RescheduleAsync(s.Id, null, DateTimeOffset.UtcNow.AddHours(1), default)).Outcome);
        Assert.False(await Round().RunOnceAsync(default));
        Assert.Empty(_transport.Sent);
        Assert.Equal(CancelOutcome.NotFound, await _provider.CancelAsync(ScheduleId.New(), null, default));
    }

    [Fact]
    public async Task Cancel_and_reschedule_after_the_claim_are_too_late_and_change_nothing()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        var claim = Assert.Single(await _store.ClaimAsync(10, TimeSpan.FromMinutes(1), default));   // the cutoff

        Assert.Equal(ScheduleStatus.Dispatching, await StatusAsync(s));
        Assert.Equal(CancelOutcome.TooLate, await _provider.CancelAsync(s.Id, null, default));
        Assert.Equal(RescheduleOutcome.TooLate, (await _provider.RescheduleAsync(s.Id, null, DateTimeOffset.UtcNow.AddHours(1), default)).Outcome);
        Assert.True(await _store.MarkDispatchedAsync(claim, default));
        Assert.Equal(CancelOutcome.TooLate, await _provider.CancelAsync(s.Id, null, default));       // and after it finished
        Assert.Equal(ScheduleStatus.Dispatched, await StatusAsync(s));
    }

    [Fact]
    public async Task Cancel_racing_the_claim_has_exactly_one_winner()
    {
        for (var i = 0; i < 20; i++)
        {
            var s = Submission(TimeSpan.FromMilliseconds(-10));
            await _provider.CreateAsync(s, default);
            var cancel = Task.Run(() => _provider.CancelAsync(s.Id, null, default));
            var claim = Task.Run(() => _store.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
            var cancelOutcome = await cancel;
            var claimed = await claim;

            var claimedIt = claimed.Any(c => c.Submission.Id == s.Id);
            // Cancelled XOR claimed: never both, never neither.
            Assert.Equal(claimedIt ? CancelOutcome.TooLate : CancelOutcome.Cancelled, cancelOutcome);
            // Drain: finish a claimed one so the next iteration starts clean.
            foreach (var c in claimed) await _store.MarkDispatchedAsync(c, default);
        }
    }

    [Fact]
    public async Task Reschedule_moves_the_due_time_and_the_message_is_unchanged()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        var later = DateTimeOffset.UtcNow.AddMinutes(10);

        var moved = await _provider.RescheduleAsync(s.Id, null, later, default);
        Assert.Equal(RescheduleOutcome.Rescheduled, moved.Outcome);
        Assert.False(await Round().RunOnceAsync(default));                     // no longer due
        Assert.Empty(_transport.Sent);
        Assert.True((await _provider.GetAsync(s.Id, null, default))!.DueAtUtc >= later);   // stored due is never earlier than requested

        await _provider.RescheduleAsync(s.Id, null, DateTimeOffset.UtcNow.AddMilliseconds(-5), default);   // earlier is allowed too
        await Round().RunOnceAsync(default);
        Assert.Equal(s.Body.ToArray(), Assert.Single(_transport.Sent).Body.ToArray());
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
        Assert.Equal(first.MessageId, replay.MessageId);                      // the original frozen message wins
        await Assert.ThrowsAsync<ScheduleConflictException>(() =>
            _provider.CreateAsync(Submission(TimeSpan.FromHours(1), owner: "svc-a", key: "reminder-1", fingerprint: "fp-2"), default));
        var other = await _provider.CreateAsync(Submission(TimeSpan.FromHours(1), owner: "svc-b", key: "reminder-1", fingerprint: "fp-2"), default);
        Assert.Equal(CreateOutcome.Created, other.Outcome);                   // keys are scoped per owner
        await using var count = _source.CreateCommand("SELECT count(*) FROM polytransit_schedules");
        Assert.Equal(2L, await count.ExecuteScalarAsync());
    }

    [Fact]
    public async Task Concurrent_creates_with_one_key_store_exactly_one_schedule()
    {
        var results = await Task.WhenAll(Enumerable.Range(0, 12).Select(_ =>
            _provider.CreateAsync(Submission(TimeSpan.FromHours(1), key: "same", fingerprint: "fp"), default)));

        Assert.Equal(1, results.Count(r => r.Outcome == CreateOutcome.Created));
        Assert.Single(results.Select(r => r.Id).Distinct());
        Assert.Single(results.Select(r => r.MessageId).Distinct());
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
        Assert.Equal(ScheduleStatus.Scheduled, (await _provider.GetAsync(s.Id, "svc-a", default))!.Status);
    }

    [Fact]
    public async Task Status_never_exposes_the_payload()
    {
        var s = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(s, default);
        var info = (await _provider.GetAsync(s.Id, null, default))!;
        Assert.DoesNotContain("payload", System.Text.Json.JsonSerializer.Serialize(info));
    }

    [Fact]
    public async Task A_transient_failure_is_retried_with_the_same_message_id_then_fails_permanently()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);

        _transport.Fail = (_, attempt) => attempt <= 2 ? new TimeoutException("confirm timed out") : null;
        await Round().RunOnceAsync(default);
        var after1 = (await _provider.GetAsync(s.Id, null, default))!;
        Assert.Equal(ScheduleStatus.Scheduled, after1.Status);                // back for retry, not lost
        Assert.Contains("confirm timed out", after1.LastError);
        Assert.True(await UntilAsync(async () => { await Round().RunOnceAsync(default); return await StatusAsync(s) == ScheduleStatus.Dispatched; }, TimeSpan.FromSeconds(10)));
        Assert.Equal(s.MessageId.ToString(), Assert.Single(_transport.Sent).Headers["x-message-id"]);
        Assert.Equal(3, (await _provider.GetAsync(s.Id, null, default))!.Attempts);

        var doomed = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(doomed, default);
        _transport.Fail = (m, _) => m.Headers["x-message-id"] == doomed.MessageId.ToString() ? new TimeoutException("down") : null;
        Assert.True(await UntilAsync(async () => { await Round().RunOnceAsync(default); return await StatusAsync(doomed) == ScheduleStatus.Failed; }, TimeSpan.FromSeconds(10)));
        Assert.Equal(CancelOutcome.TooLate, await _provider.CancelAsync(doomed.Id, null, default));
    }

    [Fact]
    public async Task A_crash_after_the_broker_confirm_dispatches_again_with_the_same_message_id_once_the_lease_expires()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        var dispatcher = new ScheduledMessageDispatcher(_transport, NullLogger<ScheduledMessageDispatcher>.Instance);

        // Worker 1 claims, the broker confirms, and the process dies before MarkDispatched.
        var claim = Assert.Single(await _store.ClaimAsync(10, TimeSpan.FromMilliseconds(300), default));
        await dispatcher.DispatchAsync(claim.Submission, default);
        Assert.Empty(await _store.ClaimAsync(10, TimeSpan.FromMinutes(1), default));   // still leased: nobody else takes it yet

        await Task.Delay(500);
        Assert.True(await Round().RunOnceAsync(default));                               // lease expired: recovered and dispatched again
        Assert.Equal(2, _transport.Sent.Count);
        Assert.Single(_transport.Sent.Select(m => m.Headers["x-message-id"]).Distinct());   // at-least-once, same id: consumers de-duplicate
        Assert.Equal(ScheduleStatus.Dispatched, await StatusAsync(s));
        Assert.False(await _store.MarkDispatchedAsync(claim, default));                 // the dead worker's stale claim can no longer record anything
    }

    [Fact]
    public async Task A_crash_loop_ends_in_failed_instead_of_dispatching_forever()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        for (var i = 0; i < 3; i++)
        {
            Assert.Single(await _store.ClaimAsync(10, TimeSpan.FromMilliseconds(100), default));   // claimed, then the worker "dies"
            await Task.Delay(200);
        }
        await Round().RunOnceAsync(default);

        Assert.Equal(ScheduleStatus.Failed, await StatusAsync(s));
        Assert.Contains("crash loop", (await _provider.GetAsync(s.Id, null, default))!.LastError);
        Assert.Empty(_transport.Sent);
    }

    [Fact]
    public async Task Many_workers_dispatch_every_schedule_exactly_once()
    {
        const int total = 120;
        for (var i = 0; i < total; i++) await _provider.CreateAsync(Submission(TimeSpan.FromMilliseconds(-10)), default);
        var rounds = Enumerable.Range(0, 6).Select(_ => Round(new NativeSchedulerOptions { BatchSize = 7, Lease = TimeSpan.FromMinutes(1) })).ToArray();

        await Task.WhenAll(rounds.Select(async r => { while (await r.RunOnceAsync(default)) { } }));

        Assert.Equal(total, _transport.Sent.Count);
        Assert.Equal(total, _transport.Ids.Distinct().Count());                          // no duplicates under concurrency
        await using var states = _source.CreateCommand("SELECT count(*) FROM polytransit_schedules WHERE state = 'dispatched'");
        Assert.Equal((long)total, await states.ExecuteScalarAsync());
    }

    [Fact]
    public async Task Shutdown_mid_dispatch_releases_the_claim_and_keeps_the_attempt_counted()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        using var cts = new CancellationTokenSource();
        var cancelling = new DelegateDispatcher((_, _) => { cts.Cancel(); throw new OperationCanceledException(cts.Token); });

        await Round(dispatcher: cancelling).RunOnceAsync(cts.Token);

        var info = (await _provider.GetAsync(s.Id, null, default))!;
        Assert.Equal(ScheduleStatus.Scheduled, info.Status);
        Assert.Equal(1, info.Attempts);                                                   // the outcome was unknown, so it counts
        Assert.True(await Round().RunOnceAsync(default));                                 // the next worker dispatches it
        Assert.Single(_transport.Sent);
    }

    [Fact]
    public async Task A_hung_dispatch_times_out_inside_the_lease_and_is_retried()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        var hung = new DelegateDispatcher(async (_, ct) => await Task.Delay(Timeout.Infinite, ct));
        var options = new NativeSchedulerOptions { Lease = TimeSpan.FromMilliseconds(600), MaxAttempts = 5, RetryInitialDelay = TimeSpan.FromMilliseconds(10), RetryMaxDelay = TimeSpan.FromMilliseconds(10) };

        await Round(options, hung).RunOnceAsync(default);

        var info = (await _provider.GetAsync(s.Id, null, default))!;
        Assert.Equal(ScheduleStatus.Scheduled, info.Status);
        Assert.Contains("TaskCanceledException", info.LastError ?? "") ;
    }

    private sealed class DelegateDispatcher(Func<ScheduleSubmission, CancellationToken, Task> action) : IScheduledMessageDispatcher
    {
        public Task DispatchAsync(ScheduleSubmission submission, CancellationToken cancellationToken) => action(submission, cancellationToken);
    }

    [Fact]
    public async Task Finished_schedules_are_purged_after_retention_but_pending_ones_are_kept()
    {
        var done = Submission(TimeSpan.FromMilliseconds(-10));
        var pending = Submission(TimeSpan.FromHours(1));
        await _provider.CreateAsync(done, default);
        await _provider.CreateAsync(pending, default);
        await Round().RunOnceAsync(default);

        Assert.Equal(0, await _store.PurgeAsync(TimeSpan.FromHours(1), default));
        await Task.Delay(50);
        Assert.Equal(1, await _store.PurgeAsync(TimeSpan.FromMilliseconds(10), default));
        Assert.Null(await _provider.GetAsync(done.Id, null, default));
        Assert.NotNull(await _provider.GetAsync(pending.Id, null, default));
    }

    [Fact]
    public async Task The_stored_due_time_is_what_create_and_reschedule_report()
    {
        var s = Submission(TimeSpan.FromHours(1)) ;
        var due = new DateTimeOffset(2031, 1, 1, 0, 0, 0, TimeSpan.Zero).AddTicks(3);
        var created = await _provider.CreateAsync(s with { DueAtUtc = due }, default);
        Assert.Equal(created.DueAtUtc, (await _provider.GetAsync(s.Id, null, default))!.DueAtUtc);

        var moved = await _provider.RescheduleAsync(s.Id, null, due.AddTicks(1), default);
        Assert.Equal(moved.DueAtUtc, (await _provider.GetAsync(s.Id, null, default))!.DueAtUtc);
    }

    [Fact]
    public async Task Failing_to_record_a_failure_keeps_the_attempt_counted_so_a_poison_schedule_still_ends()
    {
        var s = Submission(TimeSpan.FromMilliseconds(-10));
        await _provider.CreateAsync(s, default);
        var throwing = new DelegateDispatcher((_, _) => throw new TimeoutException("down"));
        var round = new ScheduleDispatchRound(new FailingRecordStore(_source), throwing, Fast, NullLogger<ScheduleDispatchRound>.Instance);

        await round.RunOnceAsync(default);                                                // the failure cannot be recorded; the claim is left to expire
        var info = (await _provider.GetAsync(s.Id, null, default))!;
        Assert.Equal(ScheduleStatus.Dispatching, info.Status);
        Assert.Equal(1, info.Attempts);                                                   // still counted
    }

    private sealed class FailingRecordStore(NpgsqlDataSource source) : PostgresScheduleStore(source)
    {
        public override Task<bool> MarkRetryAsync(ClaimedSchedule c, TimeSpan delay, string error, CancellationToken cancellationToken) =>
            throw new NpgsqlException("database unavailable");
    }

    [Fact]
    public void A_zero_poll_interval_is_refused()
    {
        Assert.Throws<ArgumentException>(() => new NativeSchedulerOptions { PollInterval = TimeSpan.Zero }.Validate());
    }

    [Fact]
    public void The_provider_reports_what_it_supports()
    {
        var c = _provider.Capabilities;
        Assert.Equal("native-postgres", c.Provider);
        Assert.True(c.Events && c.Commands && c.Cancel && c.Reschedule && c.IdempotentCreate && c.Durable && c.OwnerChecks);
    }

    [Fact]
    public void A_due_time_is_rounded_up_to_the_microsecond_never_earlier()
    {
        var instant = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero).AddTicks(3);
        Assert.Equal(instant.UtcDateTime.AddTicks(7), PostgresScheduleStore.CeilToMicrosecond(instant));
        Assert.Equal(instant.UtcDateTime.AddTicks(-3), PostgresScheduleStore.CeilToMicrosecond(instant.AddTicks(-3)));
    }
}
