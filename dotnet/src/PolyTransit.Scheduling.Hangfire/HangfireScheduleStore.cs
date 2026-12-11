using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Hangfire;
using Hangfire.States;
using Hangfire.Storage;

namespace PolyTransit.Scheduling.Hangfire;

/// <summary>
/// PolyTransit's own record of each schedule, kept as a Hangfire <b>hash</b> in whatever storage Hangfire uses (any storage supports hashes), and the
/// one Hangfire job per schedule that carries only the schedule id. The frozen message is never a Hangfire job argument. State changes use Hangfire's
/// <c>ChangeState(expectedState)</c>, which is atomic: that is what makes cancel and reschedule race-safe (docs/adr/010-hangfire-scheduling-provider.md).
/// </summary>
public class HangfireScheduleStore(JobStorage storage, IBackgroundJobClient client, HangfireSchedulingOptions options, TimeProvider? timeProvider = null)
{
    private const string Prefix = "polytransit:schedule:";
    private const string IdemPrefix = "polytransit:idem:";
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    /// <summary>
    /// Hangfire indexes scheduled jobs by a whole-second timestamp that it <b>truncates</b>, so a job due at 12:00:05.9 would be picked up as early as
    /// 12:00:05.0. Rounding up to the next whole second guarantees it never starts before its due time (it may start up to a second after).
    /// </summary>
    public static DateTimeOffset CeilToSecond(DateTimeOffset value)
    {
        var utc = value.UtcDateTime;
        var remainder = utc.Ticks % TimeSpan.TicksPerSecond;
        return new DateTimeOffset(remainder == 0 ? utc : new DateTime(utc.Ticks + (TimeSpan.TicksPerSecond - remainder), DateTimeKind.Utc), TimeSpan.Zero);
    }

    private static string Key(ScheduleId id) => Prefix + id.Value;

    private static string IdemKey(string? owner, string key) =>
        IdemPrefix + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes((owner ?? "") + "\n" + key))).ToLowerInvariant();

    public bool IsDurable => options.StorageIsDurable ?? !storage.GetType().Name.Contains("InMemory", StringComparison.OrdinalIgnoreCase);

    public ScheduleResult Create(ScheduleSubmission s)
    {
        using var connection = storage.GetConnection();
        if (s.IdempotencyKey is null) return CreateCore(connection, s);

        // Concurrent creates with one key must store one schedule: serialize them on a storage-level lock.
        var idemKey = IdemKey(s.Owner, s.IdempotencyKey);
        using var _ = connection.AcquireDistributedLock("polytransit:lock:" + idemKey, options.LockTimeout);
        if (connection.GetAllEntriesFromHash(idemKey) is { Count: > 0 } existing)
        {
            if (existing["fingerprint"] != s.Fingerprint) throw new ScheduleConflictException(s.IdempotencyKey);
            var existingId = new ScheduleId(existing["id"]);
            // A record that has expired (retention) or was never written (a crash) no longer owns the key: fall through and create a fresh schedule.
            if (Load(connection, existingId) is { } record)
            {
                if (record.JobId is null) EnsureJob(connection, record);      // an earlier attempt crashed between the record and the job
                var info = InfoOf(connection, record);
                return new ScheduleResult(existingId, CreateOutcome.AlreadyExists, info.Status, record.DueAtUtc, record.MessageId);
            }
        }
        // The key is claimed before the record and job exist, so a crash in between cannot leave an unreachable duplicate: a retry finds the key,
        // sees no record, and creates it.
        connection.SetRangeInHash(idemKey, [new("id", s.Id.Value), new("fingerprint", s.Fingerprint ?? "")]);
        return CreateCore(connection, s);
    }

    private ScheduleResult CreateCore(IStorageConnection connection, ScheduleSubmission s)
    {
        // 1. The durable record first: a job that fires immediately must find it.
        connection.SetRangeInHash(Key(s.Id), new KeyValuePair<string, string>[]
        {
            new("v", "1"), new("state", "scheduled"), new("kind", s.Kind.ToString()), new("contract", s.Contract), new("version", s.ContractVersion),
            new("endpoint", s.Endpoint ?? ""), new("due", s.DueAtUtc.UtcDateTime.ToString("O", CultureInfo.InvariantCulture)),
            new("messageId", s.MessageId.ToString()), new("headers", JsonSerializer.Serialize(s.Headers)),
            new("bodyb64", Convert.ToBase64String(s.Body.Span)), new("owner", s.Owner ?? ""),
            new("idemKey", s.IdempotencyKey is null ? "" : IdemKey(s.Owner, s.IdempotencyKey)),
            new("created", s.CreatedAtUtc.UtcDateTime.ToString("O", CultureInfo.InvariantCulture)),
        });
        // 2. Then the Hangfire job, which carries only the schedule id.
        var record = Load(connection, s.Id)!;
        EnsureJob(connection, record);
        return new ScheduleResult(s.Id, CreateOutcome.Created, ScheduleStatus.Scheduled, s.DueAtUtc, s.MessageId);
    }

    private void EnsureJob(IStorageConnection connection, Record record)
    {
        var id = record.Id.Value;
        var jobId = client.Schedule<HangfireDispatchJob>(j => j.RunAsync(id, CancellationToken.None), CeilToSecond(record.DueAtUtc));
        connection.SetRangeInHash(Key(record.Id), [new("jobId", jobId)]);
    }

    public ScheduleInfo? Get(ScheduleId id, string? owner)
    {
        using var connection = storage.GetConnection();
        return Load(connection, id) is { } record && Visible(record, owner) ? InfoOf(connection, record) : null;
    }

    public CancelOutcome Cancel(ScheduleId id, string? owner)
    {
        using var connection = storage.GetConnection();
        if (Load(connection, id) is not { } record || !Visible(record, owner)) return CancelOutcome.NotFound;
        switch (record.State)
        {
            case "cancelled": return CancelOutcome.AlreadyCancelled;
            case "dispatched": return CancelOutcome.TooLate;
        }
        if (record.JobId is null) { Finish(connection, record.Id, "cancelled"); return CancelOutcome.Cancelled; }   // never got a job: nothing can run

        // Atomic: deletes the job only if it is still waiting (Scheduled, or Enqueued and not yet picked up). A worker that already took it wins.
        if (client.ChangeState(record.JobId, new DeletedState(), ScheduledState.StateName)
            || client.ChangeState(record.JobId, new DeletedState(), EnqueuedState.StateName))
        {
            Finish(connection, record.Id, "cancelled");
            return CancelOutcome.Cancelled;
        }
        return connection.GetJobData(record.JobId)?.State == DeletedState.StateName ? CancelOutcome.AlreadyCancelled : CancelOutcome.TooLate;
    }

    public RescheduleResult Reschedule(ScheduleId id, string? owner, DateTimeOffset newDueAtUtc)
    {
        using var connection = storage.GetConnection();
        if (Load(connection, id) is not { } record || !Visible(record, owner)) return new RescheduleResult(RescheduleOutcome.NotFound, null);
        if (record.State == "cancelled") return new RescheduleResult(RescheduleOutcome.Cancelled, null);
        if (record.State == "dispatched" || record.JobId is null) return new RescheduleResult(RescheduleOutcome.TooLate, null);

        var due = newDueAtUtc.UtcDateTime;
        var enqueueAt = CeilToSecond(newDueAtUtc).UtcDateTime;
        // The record first: the job reads its due time from it, so the two must agree by the time the moved job can fire. Restored if the job is too late.
        connection.SetRangeInHash(Key(record.Id), [new("due", due.ToString("O", CultureInfo.InvariantCulture))]);
        if (client.ChangeState(record.JobId, new ScheduledState(enqueueAt), ScheduledState.StateName)
            || client.ChangeState(record.JobId, new ScheduledState(enqueueAt), EnqueuedState.StateName))
            return new RescheduleResult(RescheduleOutcome.Rescheduled, newDueAtUtc);
        connection.SetRangeInHash(Key(record.Id), [new("due", record.DueAtUtc.UtcDateTime.ToString("O", CultureInfo.InvariantCulture))]);
        return connection.GetJobData(record.JobId)?.State == DeletedState.StateName
            ? new RescheduleResult(RescheduleOutcome.Cancelled, null)
            : new RescheduleResult(RescheduleOutcome.TooLate, null);
    }

    // ---- used by the dispatch job -----------------------------------------------------------------------------------

    /// <summary>The frozen submission, or null when the record is gone. <paramref name="state"/> is PolyTransit's own state ("scheduled", "dispatched", "cancelled").</summary>
    public ScheduleSubmission? LoadSubmission(ScheduleId id, out string state)
    {
        using var connection = storage.GetConnection();
        var record = Load(connection, id);
        state = record?.State ?? "";
        return record is null ? null : new ScheduleSubmission(
            record.Id, record.Kind, record.Contract, record.Version, record.Endpoint, record.DueAtUtc, record.MessageId,
            record.Body, record.Headers, record.CreatedAtUtc, null, null, record.Owner);
    }

    public virtual void MarkDispatched(ScheduleId id)
    {
        using var connection = storage.GetConnection();
        Finish(connection, id, "dispatched");
    }

    private void Finish(IStorageConnection connection, ScheduleId id, string state)
    {
        var idemHashKey = Load(connection, id)?.IdemHashKey;
        var fields = new List<KeyValuePair<string, string>> { new("state", state) };
        if (state == "dispatched") fields.Add(new("dispatchedAt", _time.GetUtcNow().UtcDateTime.ToString("O", CultureInfo.InvariantCulture)));
        connection.SetRangeInHash(Key(id), fields);
        if (options.Retention > TimeSpan.Zero)
        {
            // Hash expiry is optional in Hangfire storages: where unsupported, the record simply stays (a few KB per finished schedule).
            using var tx = connection.CreateWriteTransaction();
            if (tx is JobStorageTransaction storageTx)
            {
                try
                {
                    storageTx.ExpireHash(Key(id), options.Retention);
                    if (idemHashKey is not null) storageTx.ExpireHash(idemHashKey, options.Retention);   // the key becomes reusable with the record
                    tx.Commit();
                }
                catch (NotSupportedException) { /* keep the record */ }
            }
        }
    }

    // ---- record ------------------------------------------------------------------------------------------------------

    private sealed record Record(
        ScheduleId Id, string State, ScheduleKind Kind, string Contract, string Version, string? Endpoint, DateTimeOffset DueAtUtc, Guid MessageId,
        Dictionary<string, string> Headers, byte[] Body, string? Owner, DateTimeOffset CreatedAtUtc, DateTimeOffset? DispatchedAtUtc, string? JobId, string? IdemHashKey);

    private static bool Visible(Record record, string? owner) => (record.Owner ?? "") == (owner ?? "");

    private static Record? Load(IStorageConnection connection, ScheduleId id)
    {
        if (connection.GetAllEntriesFromHash(Key(id)) is not { Count: > 0 } h) return null;
        static DateTimeOffset Utc(string s) => DateTimeOffset.Parse(s, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);
        string? Opt(string k) => h.TryGetValue(k, out var v) && v.Length > 0 ? v : null;
        return new Record(
            id, h["state"], Enum.Parse<ScheduleKind>(h["kind"]), h["contract"], h["version"], Opt("endpoint"), Utc(h["due"]), Guid.Parse(h["messageId"]),
            JsonSerializer.Deserialize<Dictionary<string, string>>(h["headers"]) ?? [], Convert.FromBase64String(h["bodyb64"]), Opt("owner"), Utc(h["created"]),
            Opt("dispatchedAt") is { } d ? Utc(d) : null, Opt("jobId"), Opt("idemKey"));
    }

    /// <summary>PolyTransit's terminal states win; otherwise the Hangfire job's state decides.</summary>
    private static ScheduleInfo InfoOf(IStorageConnection connection, Record r)
    {
        var attempts = 0;
        string? error = null;
        ScheduleStatus status;
        if (r.State == "cancelled") status = ScheduleStatus.Cancelled;
        else if (r.State == "dispatched") status = ScheduleStatus.Dispatched;
        else if (r.JobId is null) status = ScheduleStatus.Scheduled;
        else
        {
            var job = connection.GetJobData(r.JobId);
            attempts = int.TryParse(connection.GetJobParameter(r.JobId, "RetryCount"), out var retries) ? retries : 0;
            var jobState = job?.State;
            if (jobState is null) { status = ScheduleStatus.Failed; error = "The Hangfire job no longer exists and PolyTransit holds no record of its dispatch, so delivery cannot be confirmed."; }
            else if (jobState == ProcessingState.StateName) { status = ScheduleStatus.Dispatching; attempts++; }
            else if (jobState == SucceededState.StateName) { status = ScheduleStatus.Dispatched; attempts++; }
            else if (jobState == DeletedState.StateName) status = ScheduleStatus.Cancelled;
            else if (jobState == FailedState.StateName)
            {
                status = ScheduleStatus.Failed; attempts++;
                error = connection.GetStateData(r.JobId)?.Data is { } data && data.TryGetValue("ExceptionMessage", out var message) ? message : null;
            }
            else status = ScheduleStatus.Scheduled;   // Scheduled (including a retry waiting), Enqueued, Awaiting
        }
        return new ScheduleInfo(r.Id, status, r.Kind, r.Contract, r.Version, r.Endpoint, r.DueAtUtc, r.MessageId, r.CreatedAtUtc, r.DispatchedAtUtc, attempts, error);
    }
}
