namespace PolyTransit.Scheduling;

/// <summary>
/// Schedules the future <b>first delivery</b> of an event or a command (docs/adr/008-scheduling-abstraction.md). Unrelated to consumer retry queues.
/// The message is validated against its contract and frozen (envelope, headers, message id, trace context) at submission; the stored bytes are
/// what is eventually published. Delivery is at-least-once.
/// </summary>
public interface IMessageScheduler
{
    SchedulerCapabilities Capabilities { get; }

    /// <summary>Publishes <paramref name="message"/> as an event no earlier than <paramref name="dueAtUtc"/>.</summary>
    /// <remarks>The due time must be a UTC instant (offset zero). A past instant is accepted and dispatched as soon as possible.</remarks>
    /// <exception cref="PolyTransit.Contracts.ContractValidationException">The payload violates its contract; nothing was stored.</exception>
    /// <exception cref="ScheduleConflictException">The idempotency key was used with different content.</exception>
    /// <exception cref="SchedulerCapabilityException">The provider does not schedule events or idempotent creation.</exception>
    Task<ScheduleResult> ScheduleEventAsync<T>(T message, DateTimeOffset dueAtUtc, ScheduleOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>Sends <paramref name="command"/> to <paramref name="endpoint"/> no earlier than <paramref name="dueAtUtc"/>.</summary>
    Task<ScheduleResult> ScheduleCommandAsync<T>(string endpoint, T command, DateTimeOffset dueAtUtc, ScheduleOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>The schedule, or null when it does not exist (or is not visible to the caller).</summary>
    Task<ScheduleInfo?> GetStatusAsync(ScheduleId id, CancellationToken cancellationToken = default);

    /// <summary>Cancels a schedule that has not begun dispatching. Returns <see cref="CancelOutcome.TooLate"/> otherwise; it never throws for a race.</summary>
    Task<CancelOutcome> CancelAsync(ScheduleId id, CancellationToken cancellationToken = default);

    /// <summary>Moves a schedule that has not begun dispatching to a new UTC instant. The message content is unchanged.</summary>
    Task<RescheduleResult> RescheduleAsync(ScheduleId id, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken = default);
}
