namespace PolyTransit.Scheduling.Postgres;

/// <summary>
/// The first-party <see cref="IScheduleProvider"/>: durable in PostgreSQL, no Hangfire or Quartz. It only stores and reads schedules, so an API
/// host that merely schedules needs a connection string and no worker; dispatch is done by <see cref="PostgresSchedulerWorker"/> in any process
/// that has messaging configured.
/// </summary>
public sealed class PostgresScheduleProvider(PostgresScheduleStore store) : IScheduleProvider
{
    public SchedulerCapabilities Capabilities { get; } = new()
    {
        Provider = "native-postgres", Events = true, Commands = true, Cancel = true, Reschedule = true,
        IdempotentCreate = true, Durable = true, OwnerChecks = true,
    };

    public Task<ScheduleResult> CreateAsync(ScheduleSubmission submission, CancellationToken cancellationToken) =>
        store.CreateAsync(submission, cancellationToken);

    public Task<ScheduleInfo?> GetAsync(ScheduleId id, string? owner, CancellationToken cancellationToken) =>
        store.GetAsync(id, owner, cancellationToken);

    public Task<CancelOutcome> CancelAsync(ScheduleId id, string? owner, CancellationToken cancellationToken) =>
        store.CancelAsync(id, owner, cancellationToken);

    public Task<RescheduleResult> RescheduleAsync(ScheduleId id, string? owner, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken) =>
        store.RescheduleAsync(id, owner, newDueAtUtc, cancellationToken);
}
