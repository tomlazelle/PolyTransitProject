namespace PolyTransit.Scheduling.Quartz;

/// <summary><see cref="IScheduleProvider"/> over Quartz.NET. Quartz's job store holds the timing; the schedule's frozen message lives in the job's data map.</summary>
public sealed class QuartzScheduleProvider(QuartzScheduleStore store) : IScheduleProvider
{
    public SchedulerCapabilities Capabilities { get; } = new()
    {
        Provider = "quartz", Events = true, Commands = true, Cancel = true, Reschedule = true, IdempotentCreate = true,
        Durable = store.IsDurable, OwnerChecks = true,
    };

    public Task<ScheduleResult> CreateAsync(ScheduleSubmission submission, CancellationToken cancellationToken) => store.CreateAsync(submission, cancellationToken);
    public Task<ScheduleInfo?> GetAsync(ScheduleId id, string? owner, CancellationToken cancellationToken) => store.GetAsync(id, owner, cancellationToken);
    public Task<CancelOutcome> CancelAsync(ScheduleId id, string? owner, CancellationToken cancellationToken) => store.CancelAsync(id, owner, cancellationToken);
    public Task<RescheduleResult> RescheduleAsync(ScheduleId id, string? owner, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken) =>
        store.RescheduleAsync(id, owner, newDueAtUtc, cancellationToken);
}
