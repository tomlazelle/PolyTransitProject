namespace PolyTransit.Dashboard.Providers;

/// <summary>
/// The operator-facing facade over one provider in one environment (US-007). It calls the existing admin libraries and adds no replay logic of its own:
/// confirm-before-settle, target preservation and replay metadata stay where they are. There is no purge or delete.
/// </summary>
public interface IFailedMessageProvider
{
    string Provider { get; }

    string Environment { get; }

    /// <summary>What the configured identity and entity setup allow, for the provider as a whole.</summary>
    FailedMessageCapabilities GetCapabilities(FailedMessageScope scope);

    /// <summary>The configured destinations (never read from the browser), filtered and paged.</summary>
    DestinationPage ListDestinations(FailedMessageScope scope, DestinationFilter? filter = null, int pageSize = 50, string? continuation = null);

    Task<FailedMessageCountResult> CountAsync(FailedMessageScope scope, string destinationId, CancellationToken cancellationToken = default);

    /// <summary>
    /// <paramref name="includePayload"/> returns message bodies, which can hold personal or secret data. The facade does not authorize it: the host must allow it only for a role that may read payloads
    /// (US-008, US-012) and must audit it. Without it, no body is returned.
    /// </summary>
    Task<InspectResult> InspectAsync(FailedMessageScope scope, string destinationId, FailedMessageSelection selection, bool includePayload = false, CancellationToken cancellationToken = default);

    /// <summary>Replays the selected messages to the failed destination only. A dry run reports the same targets and settles nothing.</summary>
    Task<FailedMessageReplayReport> ReplayAsync(FailedMessageScope scope, string destinationId, FailedMessageSelection selection, bool dryRun, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends the repaired content of one failed message as a new message (its own id, the given contract version) to the consumer that failed, exactly where a replay would go, and settles the original only after the
    /// new message was accepted (US-014). The host has validated the content against the contract and has decided who may do this; the facade only sends. A refused or timed-out send is a report, not an exception.
    /// </summary>
    Task<FailedMessageRepairReport> RepairAndSendAsync(FailedMessageScope scope, string destinationId, string originalMessageId, RepairInstruction repair, CancellationToken cancellationToken = default);
}
