namespace PolyTransit.Scheduling;

/// <summary>
/// A scheduling engine behind <see cref="IMessageScheduler"/>: the first-party scheduler, Hangfire, Quartz, a remote gateway, or a test fake.
/// A provider stores a <see cref="ScheduleSubmission"/> durably and, at its due time, hands it to the
/// <c>IScheduledMessageDispatcher</c> (never to a transport directly), so every provider publishes identically.
/// A provider owns idempotency, status, cancellation races and retry; it does not validate or rebuild the message.
/// </summary>
public interface IScheduleProvider
{
    SchedulerCapabilities Capabilities { get; }

    /// <summary>Stores the submission. Honour <see cref="ScheduleSubmission.IdempotencyKey"/> or throw <see cref="SchedulerCapabilityException"/>.</summary>
    Task<ScheduleResult> CreateAsync(ScheduleSubmission submission, CancellationToken cancellationToken);

    Task<ScheduleInfo?> GetAsync(ScheduleId id, string? owner, CancellationToken cancellationToken);

    Task<CancelOutcome> CancelAsync(ScheduleId id, string? owner, CancellationToken cancellationToken);

    Task<RescheduleResult> RescheduleAsync(ScheduleId id, string? owner, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken);
}

/// <summary>
/// A validated, frozen message plus its schedule. <see cref="Body"/> is the canonical envelope exactly as it will go on the wire and
/// <see cref="Headers"/> are the transport headers captured at submission (correlation, trace context). Neither changes before dispatch.
/// </summary>
public sealed record ScheduleSubmission(
    ScheduleId Id,
    ScheduleKind Kind,
    string Contract,
    string ContractVersion,
    string? Endpoint,
    DateTimeOffset DueAtUtc,
    Guid MessageId,
    ReadOnlyMemory<byte> Body,
    IReadOnlyDictionary<string, string> Headers,
    DateTimeOffset CreatedAtUtc,
    string? IdempotencyKey = null,
    string? Fingerprint = null,
    string? Owner = null);

/// <summary>Dispatch handoff: the provider calls this when a schedule is due.</summary>
public interface IScheduledMessageDispatcher
{
    /// <summary>
    /// Publishes the frozen message and returns once the broker has confirmed it. Throws on any failure (the provider retries or marks the schedule
    /// failed); a crash between confirm and the provider's bookkeeping causes a redelivery of the same <see cref="ScheduleSubmission.MessageId"/>.
    /// </summary>
    Task DispatchAsync(ScheduleSubmission submission, CancellationToken cancellationToken);
}

/// <summary>The same idempotency key was reused with different content (contract, payload, endpoint, kind or due time).</summary>
public sealed class ScheduleConflictException(string idempotencyKey)
    : InvalidOperationException($"Idempotency key '{idempotencyKey}' was already used with different content.")
{
    public string IdempotencyKey { get; } = idempotencyKey;
}

/// <summary>The configured provider does not support the requested operation. Nothing was scheduled or approximated.</summary>
public sealed class SchedulerCapabilityException(string provider, string capability)
    : NotSupportedException($"Scheduler provider '{provider}' does not support {capability}.")
{
    public string Provider { get; } = provider;
    public string Capability { get; } = capability;
}
