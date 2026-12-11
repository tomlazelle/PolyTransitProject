namespace PolyTransit.Scheduling;

/// <summary>A schedule request whose payload is already JSON and whose owner is stated per call (the scheduling gateway, docs/adr/012).</summary>
public sealed record RawScheduleRequest(
    ScheduleKind Kind, string Contract, string ContractVersion, string? Endpoint, DateTimeOffset DueAtUtc, ReadOnlyMemory<byte> Payload,
    string Owner, string? IdempotencyKey = null, string? CorrelationId = null, string? CausationId = null);

/// <summary>
/// The scheduler for callers that are not .NET services: no local message type (the contract must be configured with <c>AddDynamicContract</c>) and an
/// explicit owner on every call instead of one owner per process. Same validation, freezing, outcomes and exceptions as <see cref="IMessageScheduler"/>.
/// </summary>
public interface IRawMessageScheduler
{
    SchedulerCapabilities Capabilities { get; }
    Task<ScheduleResult> CreateAsync(RawScheduleRequest request, CancellationToken cancellationToken = default);
    Task<ScheduleInfo?> GetAsync(ScheduleId id, string owner, CancellationToken cancellationToken = default);
    Task<CancelOutcome> CancelAsync(ScheduleId id, string owner, CancellationToken cancellationToken = default);
    Task<RescheduleResult> RescheduleAsync(ScheduleId id, string owner, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken = default);
}
