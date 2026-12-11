using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Quartz;

namespace PolyTransit.Scheduling.Quartz;

/// <summary>
/// Maps PolyTransit schedules onto Quartz (docs/adr/011-quartz-scheduling-provider.md).
/// <para>One <b>durable job</b> per schedule (group <c>polytransit</c>, name = schedule id) holds the frozen message as flat string entries in its
/// JobDataMap (the data contract below, not a serialized .NET object), and one <b>one-shot SimpleTrigger</b> holds the due time.</para>
/// <para>The trigger row is the compare-and-swap: the dispatching job, cancel and reschedule all remove or replace it inside Quartz's own
/// transaction, so exactly one of them wins (see <see cref="TryClaimAsync"/>).</para>
/// <para>An idempotency key is a second durable job (group <c>polytransit.idem</c>); Quartz refuses to add a job that exists, which is the uniqueness check.</para>
/// </summary>
public class QuartzScheduleStore(ISchedulerFactory schedulerFactory, QuartzSchedulingOptions options, TimeProvider? timeProvider = null)
{
    public const string JobGroup = "polytransit";
    public const string IdemGroup = "polytransit.idem";

    // The JobDataMap data contract, version 1. Every value is a string, so any Quartz serializer and job store can hold it.
    private const string DataVersion = "pt.v", KState = "pt.state", KKind = "pt.kind", KContract = "pt.contract", KContractVersion = "pt.contractVersion",
        KEndpoint = "pt.endpoint", KDue = "pt.due", KMessageId = "pt.messageId", KHeaders = "pt.headers", KBody = "pt.bodyb64", KOwner = "pt.owner",
        KCreated = "pt.created", KDispatchedAt = "pt.dispatchedAt", KAttempts = "pt.attempts", KLastError = "pt.lastError", KIdem = "pt.idemJob",
        KFinishedAt = "pt.finishedAt", KFingerprint = "pt.fingerprint", KScheduleId = "pt.scheduleId";

    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    /// <summary>How long an idempotency marker without a schedule is assumed to belong to a creator still at work.</summary>
    internal static readonly TimeSpan MarkerGrace = TimeSpan.FromSeconds(10);

    public bool IsDurable => options.StoreIsDurable ?? true;

    public static JobKey JobKeyOf(ScheduleId id) => new(id.Value, JobGroup);

    private static JobKey IdemKeyOf(string? owner, string key) =>
        new(Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes($"{(owner ?? "").Length}:{owner}\n{key}"))).ToLowerInvariant(), IdemGroup);

    private static string Iso(DateTimeOffset value) => value.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

    private static DateTimeOffset ParseIso(string value) =>
        DateTimeOffset.Parse(value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);

    private static ITrigger NewTrigger(JobKey job, DateTimeOffset dueAtUtc) =>
        TriggerBuilder.Create()
            .WithIdentity(job.Name + "." + Guid.NewGuid().ToString("N")[..12], JobGroup)   // a new key per (re)schedule: a stale firing can only claim its own
            .ForJob(job)
            .StartAt(dueAtUtc)
            // A trigger whose time passed while no scheduler ran (beyond Quartz's misfire threshold) fires once as soon as a scheduler is back.
            .WithSimpleSchedule(s => s.WithMisfireInstruction(SimpleTriggerMisfireInstruction.FireNow))
            .Build();

    // ---- create -------------------------------------------------------------------------------------------------------

    public async Task<ScheduleResult> CreateAsync(ScheduleSubmission s, CancellationToken ct)
    {
        var scheduler = await schedulerFactory.GetScheduler(ct);
        JobKey? idemKey = null;
        if (s.IdempotencyKey is not null)
        {
            idemKey = IdemKeyOf(s.Owner, s.IdempotencyKey);
            var waited = Stopwatch.StartNew();
            while (true)
            {
                var marker = JobBuilder.Create<QuartzIdempotencyMarker>().WithIdentity(idemKey).StoreDurably()
                    .UsingJobData(KScheduleId, s.Id.Value).UsingJobData(KFingerprint, s.Fingerprint ?? "").UsingJobData(KCreated, Iso(_time.GetUtcNow())).Build();
                try { await scheduler.AddJob(marker, new AddJobOptions(), ct); break; }   // atomic: Quartz refuses a job that already exists
                catch (ObjectAlreadyExistsException) { }

                var existing = await scheduler.GetJobDetail(idemKey, ct);
                if (existing is null) continue;                                            // deleted concurrently: claim it again
                if (existing.JobDataMap.GetString(KFingerprint) != (s.Fingerprint ?? "")) throw new ScheduleConflictException(s.IdempotencyKey);
                var existingId = new ScheduleId(existing.JobDataMap.GetString(KScheduleId)!);
                if (await LoadAsync(scheduler, existingId, ct) is { } record)
                {
                    var info = await InfoOfAsync(scheduler, record, ct);
                    return new ScheduleResult(existingId, CreateOutcome.AlreadyExists, info.Status, record.DueAtUtc, record.MessageId);
                }
                // The marker has no schedule yet: its creator is probably between the two writes. Give it a grace period before treating the marker as
                // stale (the creator crashed, or the schedule was deleted) and taking the key over.
                var created = existing.JobDataMap.GetString(KCreated) is { Length: > 0 } c ? ParseIso(c) : DateTimeOffset.MinValue;
                if (_time.GetUtcNow() - created < MarkerGrace && waited.Elapsed < MarkerGrace + TimeSpan.FromSeconds(5))
                {
                    await Task.Delay(100, ct);
                    continue;
                }
                // Take over by delete-then-add: if another taker got in between, the add fails and the loop starts again from what it left.
                await scheduler.DeleteJob(idemKey, ct);
            }
        }

        var job = JobBuilder.Create<QuartzDispatchJob>().WithIdentity(JobKeyOf(s.Id)).StoreDurably().RequestRecovery()
            .UsingJobData(DataVersion, "1").UsingJobData(KState, "scheduled").UsingJobData(KKind, s.Kind.ToString())
            .UsingJobData(KContract, s.Contract).UsingJobData(KContractVersion, s.ContractVersion).UsingJobData(KEndpoint, s.Endpoint ?? "")
            .UsingJobData(KDue, Iso(s.DueAtUtc)).UsingJobData(KMessageId, s.MessageId.ToString())
            .UsingJobData(KHeaders, JsonSerializer.Serialize(s.Headers)).UsingJobData(KBody, Convert.ToBase64String(s.Body.Span))
            .UsingJobData(KOwner, s.Owner ?? "").UsingJobData(KCreated, Iso(s.CreatedAtUtc)).UsingJobData(KAttempts, "0")
            .UsingJobData(KIdem, idemKey is null ? "" : idemKey.Name)
            .Build();
        await scheduler.ScheduleJob(job, NewTrigger(job.Key, s.DueAtUtc), new ScheduleJobOptions(), ct);   // the job and its trigger are stored in one step
        return new ScheduleResult(s.Id, CreateOutcome.Created, ScheduleStatus.Scheduled, s.DueAtUtc, s.MessageId);
    }

    // ---- read / cancel / reschedule -------------------------------------------------------------------------------

    public async Task<ScheduleInfo?> GetAsync(ScheduleId id, string? owner, CancellationToken ct)
    {
        var scheduler = await schedulerFactory.GetScheduler(ct);
        return await LoadAsync(scheduler, id, ct) is { } record && (record.Owner ?? "") == (owner ?? "") ? await InfoOfAsync(scheduler, record, ct) : null;
    }

    public async Task<CancelOutcome> CancelAsync(ScheduleId id, string? owner, CancellationToken ct)
    {
        var scheduler = await schedulerFactory.GetScheduler(ct);
        for (var attempt = 0; attempt < 4; attempt++)
        {
            if (await LoadAsync(scheduler, id, ct) is not { } record || (record.Owner ?? "") != (owner ?? "")) return CancelOutcome.NotFound;
            if (record.State == "cancelled") return CancelOutcome.AlreadyCancelled;
            if (record.State is "dispatched" or "failed") return CancelOutcome.TooLate;

            var triggers = await scheduler.GetTriggersOfJob(record.Key, ct);
            if (triggers.Count == 0) return CancelOutcome.TooLate;                  // claimed by a dispatching job, which owns the outcome now
            // Removing the trigger is the compare-and-swap: only one of cancel and the firing job can remove it.
            if (await scheduler.UnscheduleJob(triggers.First().Key, ct))
            {
                await WriteWinnerStateAsync(scheduler, record.Key, d => { d[KState] = "cancelled"; d[KFinishedAt] = Iso(_time.GetUtcNow()); });
                return CancelOutcome.Cancelled;
            }
            // Lost: the job claimed it, or a concurrent reschedule replaced it. Look again.
        }
        return CancelOutcome.TooLate;
    }

    public async Task<RescheduleResult> RescheduleAsync(ScheduleId id, string? owner, DateTimeOffset newDueAtUtc, CancellationToken ct)
    {
        var scheduler = await schedulerFactory.GetScheduler(ct);
        for (var attempt = 0; attempt < 4; attempt++)
        {
            if (await LoadAsync(scheduler, id, ct) is not { } record || (record.Owner ?? "") != (owner ?? "")) return new RescheduleResult(RescheduleOutcome.NotFound, null);
            if (record.State == "cancelled") return new RescheduleResult(RescheduleOutcome.Cancelled, null);
            if (record.State is "dispatched" or "failed") return new RescheduleResult(RescheduleOutcome.TooLate, null);

            var triggers = await scheduler.GetTriggersOfJob(record.Key, ct);
            if (triggers.Count == 0) return new RescheduleResult(RescheduleOutcome.TooLate, null);
            // Replacing the trigger is the compare-and-swap: null means the old one was already removed (claimed, cancelled, or replaced).
            if (await scheduler.RescheduleJob(triggers.First().Key, NewTrigger(record.Key, newDueAtUtc), ct) is not null)
            {
                // Only the winner of the swap writes, so this cannot be a stale value; the job's early guard and the recorded due time follow it.
                await WriteWinnerStateAsync(scheduler, record.Key, d => d[KDue] = Iso(newDueAtUtc));
                return new RescheduleResult(RescheduleOutcome.Rescheduled, newDueAtUtc);
            }
        }
        return new RescheduleResult(RescheduleOutcome.TooLate, null);
    }

    // ---- used by the dispatch job ---------------------------------------------------------------------------------------

    /// <summary>
    /// The firing job claims its schedule by removing its own trigger. True: this execution owns the dispatch. False: a cancel or reschedule got there
    /// first (the trigger is gone or was replaced), so the job must do nothing.
    /// </summary>
    public async Task<bool> TryClaimAsync(IScheduler scheduler, TriggerKey trigger, CancellationToken ct) => await scheduler.UnscheduleJob(trigger, ct);

    public async Task<(ScheduleSubmission Submission, int Attempts)?> LoadForDispatchAsync(IScheduler scheduler, JobKey key, CancellationToken ct)
    {
        if (await scheduler.GetJobDetail(key, ct) is not { } detail) return null;
        var record = ToRecord(detail);
        return (new ScheduleSubmission(record.Id, record.Kind, record.Contract, record.Version, record.Endpoint, record.DueAtUtc, record.MessageId,
            record.Body, record.Headers, record.CreatedAtUtc, null, null, record.Owner), record.Attempts);
    }

    public async Task<string?> GetStateAsync(IScheduler scheduler, JobKey key, CancellationToken ct) =>
        (await scheduler.GetJobDetail(key, ct))?.JobDataMap.GetString(KState);

    public Task MarkClaimedAsync(IScheduler scheduler, JobKey key, int attempts, CancellationToken ct) =>
        UpdateAsync(scheduler, key, d => { d[KState] = "dispatching"; d[KAttempts] = attempts.ToString(CultureInfo.InvariantCulture); }, ct);

    public Task MarkDispatchedAsync(IScheduler scheduler, JobKey key, CancellationToken ct) =>
        UpdateAsync(scheduler, key, d =>
        {
            var now = Iso(_time.GetUtcNow());
            d[KState] = "dispatched"; d[KDispatchedAt] = now; d[KFinishedAt] = now; d[KLastError] = "";
        }, ct);

    public Task MarkFailedAsync(IScheduler scheduler, JobKey key, string error, CancellationToken ct) =>
        UpdateAsync(scheduler, key, d => { d[KState] = "failed"; d[KLastError] = Truncate(error); d[KFinishedAt] = Iso(_time.GetUtcNow()); }, ct);

    /// <summary>Records the error and the attempt, then stores a new trigger for the retry (data first: a cancel that wins the new trigger must write last).</summary>
    public async Task ScheduleRetryAsync(IScheduler scheduler, JobKey key, string error, DateTimeOffset at, CancellationToken ct)
    {
        await UpdateAsync(scheduler, key, d => { d[KState] = "scheduled"; d[KLastError] = Truncate(error); }, ct);
        await scheduler.ScheduleJob(NewTrigger(key, at), new ScheduleJobOptions(), ct);
    }

    /// <summary>Puts a schedule back for its due time without counting an attempt (the job started early; see <c>QuartzDispatchJob</c>).</summary>
    public async Task RescheduleAtAsync(IScheduler scheduler, JobKey key, DateTimeOffset at, CancellationToken ct)
    {
        await UpdateAsync(scheduler, key, d => d[KState] = "scheduled", ct);
        await scheduler.ScheduleJob(NewTrigger(key, at), new ScheduleJobOptions(), ct);
    }

    /// <summary>Removes finished (dispatched, cancelled or failed) schedules (and their idempotency markers) older than the retention. Returns how many.</summary>
    public async Task<int> CleanupAsync(CancellationToken ct)
    {
        var scheduler = await schedulerFactory.GetScheduler(ct);
        var cutoff = _time.GetUtcNow() - options.Retention;
        var removed = 0;
        foreach (var key in await scheduler.GetJobKeys(GroupMatcher<JobKey>.GroupEquals(JobGroup), ct))
        {
            if (await scheduler.GetJobDetail(key, ct) is not { } detail) continue;
            var state = detail.JobDataMap.GetString(KState);
            if (state is not ("dispatched" or "cancelled" or "failed")) continue;
            if (detail.JobDataMap.GetString(KFinishedAt) is not { Length: > 0 } finished || ParseIso(finished) > cutoff) continue;
            if (detail.JobDataMap.GetString(KIdem) is { Length: > 0 } idem) await scheduler.DeleteJob(new JobKey(idem, IdemGroup), ct);
            if (await scheduler.DeleteJob(key, ct)) removed++;
        }
        return removed;
    }

    // ---- record ------------------------------------------------------------------------------------------------------

    /// <summary>
    /// The write that follows winning the trigger swap. The swap already decided the outcome, so a transient storage error is retried rather than
    /// reported as a failed cancel. (A process crash between the swap and this write leaves a schedule that reads as Dispatching and never fires;
    /// ADR 011 lists it, and the operator can delete the job.)
    /// </summary>
    private async Task WriteWinnerStateAsync(IScheduler scheduler, JobKey key, Action<JobDataMap> change)
    {
        for (var attempt = 1; ; attempt++)
        {
            try { await UpdateAsync(scheduler, key, change, CancellationToken.None); return; }
            catch (Exception) when (attempt < 4) { await Task.Delay(100 * attempt, CancellationToken.None); }
        }
    }

    private static string Truncate(string error) => error.Length <= 2000 ? error : error[..2000];

    private async Task UpdateAsync(IScheduler scheduler, JobKey key, Action<JobDataMap> change, CancellationToken ct)
    {
        if (await scheduler.GetJobDetail(key, ct) is not { } detail) return;
        var map = new JobDataMap();
        foreach (var (k, v) in detail.JobDataMap) map[k] = v;
        change(map);
        // Replacing a job keeps its triggers. Only terminal and attempt fields are written after creation, and by whoever won the claim.
        await scheduler.AddJob(detail.GetJobBuilder().UsingJobData(map).Build(), AddJobOptions.Replacing, ct);
    }

    private sealed record Record(
        ScheduleId Id, JobKey Key, string State, ScheduleKind Kind, string Contract, string Version, string? Endpoint, DateTimeOffset DueAtUtc, Guid MessageId,
        Dictionary<string, string> Headers, byte[] Body, string? Owner, DateTimeOffset CreatedAtUtc, DateTimeOffset? DispatchedAtUtc, int Attempts, string? LastError);

    private static Record ToRecord(IJobDetail detail)
    {
        var d = detail.JobDataMap;
        string? Opt(string k) => d.GetString(k) is { Length: > 0 } v ? v : null;
        return new Record(
            new ScheduleId(detail.Key.Name), detail.Key, d.GetString(KState)!, Enum.Parse<ScheduleKind>(d.GetString(KKind)!), d.GetString(KContract)!,
            d.GetString(KContractVersion)!, Opt(KEndpoint), ParseIso(d.GetString(KDue)!), Guid.Parse(d.GetString(KMessageId)!),
            JsonSerializer.Deserialize<Dictionary<string, string>>(d.GetString(KHeaders)!) ?? [], Convert.FromBase64String(d.GetString(KBody)!), Opt(KOwner),
            ParseIso(d.GetString(KCreated)!), Opt(KDispatchedAt) is { } at ? ParseIso(at) : null,
            int.TryParse(d.GetString(KAttempts), out var n) ? n : 0, Opt(KLastError));
    }

    private static async Task<Record?> LoadAsync(IScheduler scheduler, ScheduleId id, CancellationToken ct) =>
        await scheduler.GetJobDetail(JobKeyOf(id), ct) is { } detail && detail.JobDataMap.ContainsKey(DataVersion) ? ToRecord(detail) : null;

    /// <summary>A pending trigger means Scheduled (and its time is the due time); without one, the recorded state decides, and "scheduled" with no trigger is a claim in flight.</summary>
    private static async Task<ScheduleInfo> InfoOfAsync(IScheduler scheduler, Record r, CancellationToken ct)
    {
        var due = r.DueAtUtc;
        ScheduleStatus status;
        var triggers = await scheduler.GetTriggersOfJob(r.Key, ct);
        if (r.State is "cancelled") status = ScheduleStatus.Cancelled;
        else if (r.State is "dispatched") status = ScheduleStatus.Dispatched;
        else if (r.State is "failed") status = ScheduleStatus.Failed;
        else if (triggers.FirstOrDefault() is { } trigger)
        {
            status = ScheduleStatus.Scheduled;
            due = trigger.StartTimeUtc;
        }
        else status = ScheduleStatus.Dispatching;
        return new ScheduleInfo(r.Id, status, r.Kind, r.Contract, r.Version, r.Endpoint, due, r.MessageId, r.CreatedAtUtc, r.DispatchedAtUtc, r.Attempts, r.LastError);
    }
}

/// <summary>Placeholder job type for the idempotency marker (a durable job that is never scheduled).</summary>
public sealed class QuartzIdempotencyMarker : IJob
{
    public ValueTask Execute(IJobExecutionContext context, CancellationToken cancellationToken) => ValueTask.CompletedTask;
}
