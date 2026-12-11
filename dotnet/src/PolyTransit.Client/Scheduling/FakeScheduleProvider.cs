using PolyTransit.Scheduling;

namespace PolyTransit.Client.Scheduling;

/// <summary>
/// An in-memory <see cref="IScheduleProvider"/> for unit tests and examples. It is <b>not durable</b> and has no timer: due schedules are
/// dispatched when the test calls <see cref="RunDueAsync"/>, against a <see cref="TimeProvider"/> the test controls. It implements the full
/// state machine, idempotency, owner checks and the cancel/dispatch race (<c>TooLate</c>) so application code can be tested faithfully.
/// </summary>
public sealed class FakeScheduleProvider(TimeProvider? timeProvider = null, SchedulerCapabilities? capabilities = null) : IScheduleProvider
{
    private sealed class Entry(ScheduleSubmission submission)
    {
        public ScheduleSubmission Submission = submission;
        public ScheduleStatus Status = ScheduleStatus.Scheduled;
        public DateTimeOffset? DispatchedAt;
        public int Attempts;
        public string? LastError;
    }

    private readonly object _gate = new();
    private readonly Dictionary<ScheduleId, Entry> _entries = [];
    private readonly Dictionary<(string? Owner, string Key), ScheduleId> _keys = [];
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    /// <summary>Failed dispatch attempts after which a schedule becomes <see cref="ScheduleStatus.Failed"/>.</summary>
    public int MaxAttempts { get; init; } = 3;

    public SchedulerCapabilities Capabilities { get; } = capabilities ?? new SchedulerCapabilities { Provider = "fake", Durable = false, OwnerChecks = true };

    /// <summary>The frozen submissions, for assertions (payload included; this is a test fake).</summary>
    public IReadOnlyList<ScheduleSubmission> Submissions { get { lock (_gate) return _entries.Values.Select(e => e.Submission).ToList(); } }

    public Task<ScheduleResult> CreateAsync(ScheduleSubmission s, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (s.IdempotencyKey is not null)
            {
                if (!Capabilities.IdempotentCreate) throw new SchedulerCapabilityException(Capabilities.Provider, "idempotent creation");
                if (_keys.TryGetValue((s.Owner, s.IdempotencyKey), out var existingId))
                {
                    var existing = _entries[existingId];
                    if (existing.Submission.Fingerprint != s.Fingerprint) throw new ScheduleConflictException(s.IdempotencyKey);
                    return Task.FromResult(new ScheduleResult(existingId, CreateOutcome.AlreadyExists, existing.Status,
                        existing.Submission.DueAtUtc, existing.Submission.MessageId));
                }
                _keys[(s.Owner, s.IdempotencyKey)] = s.Id;
            }
            _entries[s.Id] = new Entry(s);
            return Task.FromResult(new ScheduleResult(s.Id, CreateOutcome.Created, ScheduleStatus.Scheduled, s.DueAtUtc, s.MessageId));
        }
    }

    public Task<ScheduleInfo?> GetAsync(ScheduleId id, string? owner, CancellationToken cancellationToken)
    {
        lock (_gate) return Task.FromResult(Find(id, owner) is { } e ? Info(e) : null);
    }

    public Task<CancelOutcome> CancelAsync(ScheduleId id, string? owner, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (Find(id, owner) is not { } e) return Task.FromResult(CancelOutcome.NotFound);
            switch (e.Status)
            {
                case ScheduleStatus.Scheduled: e.Status = ScheduleStatus.Cancelled; return Task.FromResult(CancelOutcome.Cancelled);
                case ScheduleStatus.Cancelled: return Task.FromResult(CancelOutcome.AlreadyCancelled);
                default: return Task.FromResult(CancelOutcome.TooLate);
            }
        }
    }

    public Task<RescheduleResult> RescheduleAsync(ScheduleId id, string? owner, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (Find(id, owner) is not { } e) return Task.FromResult(new RescheduleResult(RescheduleOutcome.NotFound, null));
            switch (e.Status)
            {
                case ScheduleStatus.Scheduled:
                    e.Submission = e.Submission with { DueAtUtc = newDueAtUtc };
                    return Task.FromResult(new RescheduleResult(RescheduleOutcome.Rescheduled, newDueAtUtc));
                case ScheduleStatus.Cancelled: return Task.FromResult(new RescheduleResult(RescheduleOutcome.Cancelled, null));
                default: return Task.FromResult(new RescheduleResult(RescheduleOutcome.TooLate, null));
            }
        }
    }

    /// <summary>
    /// Dispatches every schedule whose due time has been reached (never earlier) through <paramref name="dispatcher"/>, oldest due first.
    /// A throwing dispatch returns the schedule to <see cref="ScheduleStatus.Scheduled"/> (retry on the next call) until <see cref="MaxAttempts"/>.
    /// </summary>
    /// <returns>The number of schedules dispatched.</returns>
    public async Task<int> RunDueAsync(IScheduledMessageDispatcher dispatcher, CancellationToken cancellationToken = default)
    {
        List<Entry> due;
        lock (_gate)
        {
            var now = _time.GetUtcNow();
            due = _entries.Values.Where(e => e.Status == ScheduleStatus.Scheduled && e.Submission.DueAtUtc <= now)
                .OrderBy(e => e.Submission.DueAtUtc).ToList();
        }

        var dispatched = 0;
        foreach (var e in due)
        {
            // Claim one at a time, just before dispatching it: a cancel or reschedule that arrives earlier still wins.
            ScheduleSubmission submission;
            lock (_gate)
            {
                if (e.Status != ScheduleStatus.Scheduled || e.Submission.DueAtUtc > _time.GetUtcNow()) continue;
                e.Status = ScheduleStatus.Dispatching;
                e.Attempts++;
                submission = e.Submission;
            }
            try
            {
                await dispatcher.DispatchAsync(submission, cancellationToken);
                lock (_gate) { e.Status = ScheduleStatus.Dispatched; e.DispatchedAt = _time.GetUtcNow(); e.LastError = null; }
                dispatched++;
            }
            catch (OperationCanceledException)
            {
                // Shutting down, not a failed attempt: release the claim so the schedule is retried later.
                lock (_gate) { e.Status = ScheduleStatus.Scheduled; e.Attempts--; }
                throw;
            }
            catch (Exception ex)
            {
                lock (_gate)
                {
                    e.LastError = ex.Message;
                    e.Status = e.Attempts >= MaxAttempts ? ScheduleStatus.Failed : ScheduleStatus.Scheduled;
                }
            }
        }
        return dispatched;
    }

    private Entry? Find(ScheduleId id, string? owner)
    {
        if (!_entries.TryGetValue(id, out var e)) return null;
        return Capabilities.OwnerChecks && e.Submission.Owner != owner ? null : e;
    }

    private static ScheduleInfo Info(Entry e)
    {
        var s = e.Submission;
        return new ScheduleInfo(s.Id, e.Status, s.Kind, s.Contract, s.ContractVersion, s.Endpoint, s.DueAtUtc, s.MessageId, s.CreatedAtUtc,
            e.DispatchedAt, e.Attempts, e.LastError);
    }
}
