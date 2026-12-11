namespace PolyTransit.Scheduling.Hangfire;

/// <summary>
/// <see cref="IScheduleProvider"/> over Hangfire. Hangfire's storage holds the timing and the job; PolyTransit's record holds the frozen message.
/// Hangfire's API is synchronous, so the calls run on the thread pool.
/// </summary>
public sealed class HangfireScheduleProvider(HangfireScheduleStore store) : IScheduleProvider
{
    public SchedulerCapabilities Capabilities { get; } = new()
    {
        Provider = "hangfire", Events = true, Commands = true, Cancel = true, Reschedule = true, IdempotentCreate = true,
        Durable = store.IsDurable, OwnerChecks = true,
    };

    public Task<ScheduleResult> CreateAsync(ScheduleSubmission submission, CancellationToken cancellationToken) =>
        Task.Run(() => store.Create(submission), cancellationToken);

    public Task<ScheduleInfo?> GetAsync(ScheduleId id, string? owner, CancellationToken cancellationToken) =>
        Task.Run(() => store.Get(id, owner), cancellationToken);

    public Task<CancelOutcome> CancelAsync(ScheduleId id, string? owner, CancellationToken cancellationToken) =>
        Task.Run(() => store.Cancel(id, owner), cancellationToken);

    public Task<RescheduleResult> RescheduleAsync(ScheduleId id, string? owner, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken) =>
        Task.Run(() => store.Reschedule(id, owner, newDueAtUtc), cancellationToken);
}
