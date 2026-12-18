namespace PolyTransit.Transport;

/// <summary>Where in the delivery a message failed (docs/failed-messages-design.md). Unknown (<c>null</c>) when the broker moved the message without telling PolyTransit why.</summary>
public enum FailureStage
{
    /// <summary>The broker could not deliver it to a subscription.</summary>
    PublishToSubscription,

    /// <summary>Consumer processing failed and its attempts were exhausted.</summary>
    ConsumerProcessing,

    /// <summary>The message broke its contract.</summary>
    Validation,

    /// <summary>The broker moved it between entities (for example a transfer dead-letter queue).</summary>
    Forwarding,
}

/// <summary>
/// One failed message in the same shape for every transport. A field the broker does not give is <c>null</c>: nothing is guessed. The body is only present when it was explicitly asked for,
/// because it can hold personal or secret data.
/// </summary>
public sealed record FailedMessageRecord(
    string? MessageId,
    string? Contract,
    string? ContractVersion,
    string? SourceApplication,
    string? ConsumerApplication,
    string OriginalDestination,
    FailureStage? FailureStage,
    string Provider,
    string NativeAddress,
    DateTimeOffset? FirstFailedAt,
    DateTimeOffset? LastFailedAt,
    int? Attempts,
    string? NativeReason,
    string? NativeDescription,
    string? Diagnostics,
    string? CorrelationId,
    string? CausationId,
    string? TraceParent,
    int ReplayCount,
    DateTimeOffset? LastReplayedAt,
    string? ReplayedFrom,
    bool PayloadRetrievable,
    int SizeBytes,
    string? Payload = null);

/// <summary>How many failed messages an entity holds, and how that was found out.</summary>
/// <param name="Count">The number of messages.</param>
/// <param name="Exact">False when counting stopped at a scan limit, so the true number is at least <paramref name="Count"/>.</param>
/// <param name="Method">Where the number came from (for example <c>management-api</c> or <c>peek</c>).</param>
public sealed record FailedMessageCount(long Count, bool Exact, string Method);
