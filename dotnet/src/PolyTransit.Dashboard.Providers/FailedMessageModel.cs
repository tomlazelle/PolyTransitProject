using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Providers;

/// <summary>Whether a value is exactly what the broker said, a broker estimate, or something the broker did not give (nothing is inferred).</summary>
public enum FieldQuality
{
    Exact,
    Approximate,
    Unavailable,
}

/// <summary>How trustworthy a count is. A bare number is never shown without one of these.</summary>
public enum CountQuality
{
    /// <summary>The broker reported (or a complete scan found) this many.</summary>
    Exact,

    /// <summary>A broker estimate (SQS attributes).</summary>
    Approximate,

    /// <summary>Counting by peeking stopped at its scan limit: the true number is at least this.</summary>
    BoundedScan,
}

/// <summary>What looking at a message does to it on this broker. Inspection never deletes.</summary>
public enum InspectionEffect
{
    /// <summary>Nothing: Azure Service Bus peeks, taking no lock and changing no delivery count.</summary>
    None,

    /// <summary>RabbitMQ has no peek: the messages are fetched and put back (requeued) straight away.</summary>
    GetAndRequeue,

    /// <summary>SQS has no peek: the messages are received and released, which raises the receive count and hides them for a moment.</summary>
    ReceiveAndRelease,
}

/// <summary>Whether a destination holds events (delivered to one consuming application) or commands (one endpoint).</summary>
public enum MessageKind
{
    Event,
    Command,
}

/// <summary>Which kind of failure place a destination is. They are different failure stages and are never merged.</summary>
public enum FailureSource
{
    /// <summary>Where PolyTransit parks what a consumer could not process or what broke its contract.</summary>
    ConsumerParking,

    /// <summary>Azure Service Bus transfer dead-letter queue: messages the broker could not forward.</summary>
    TransferDeadLetter,

    /// <summary>AWS SNS subscription-delivery dead-letter queue (<c>&lt;queue&gt;__sdl</c>): messages SNS could not deliver to the queue.</summary>
    SubscriptionDeliveryDeadLetter,
}

/// <summary>
/// One place failed messages live, as configured by the operator (an allowlist: the browser never supplies an address). RabbitMQ names a <paramref name="Queue"/> (ending <c>._error</c> or <c>._invalid</c>);
/// Azure Service Bus and AWS name the <paramref name="Contract"/> and the <paramref name="Application"/> (events) or endpoint (commands) and the adapter derives the entity.
/// </summary>
public sealed record FailedMessageDestination(
    string Id,
    MessageKind Kind,
    FailureSource Source = FailureSource.ConsumerParking,
    string? Contract = null,
    string? Application = null,
    string? Queue = null);

/// <summary>The environment a request is for. A provider serves exactly one environment and refuses any other.</summary>
public sealed record FailedMessageScope(string Environment);

/// <summary>One operation the configured identity and entity setup do or do not allow, with the reason when not.</summary>
public sealed record Capability(bool Allowed, string? Reason = null)
{
    public static Capability Yes { get; } = new(true);

    public static Capability No(string reason) => new(false, reason);
}

/// <summary>
/// What a provider can do for the configured identity. There is deliberately no purge or delete: it is never offered.
/// <c>RepairAndSend</c> (US-014) sends a repaired copy of one message as a new message to the consumer that failed.
/// </summary>
public sealed record FailedMessageCapabilities(
    Capability Inspect,
    Capability Count,
    Capability Replay,
    Capability RepairAndSend,
    Capability TransferDeadLetter,
    Capability SubscriptionDeliveryDeadLetter);

/// <summary>A configured destination together with what can be done with it.</summary>
/// <param name="Target">Where a replayed or repaired message goes, in words (for previews); null when the provider does not say.</param>
public sealed record DestinationInfo(string Provider, string Environment, FailedMessageDestination Destination, string NativeAddress, FailedMessageCapabilities Capabilities, InspectionEffect InspectionEffect, string? Target = null);

/// <summary>A page of the configured destinations.</summary>
public sealed record DestinationPage(IReadOnlyList<DestinationInfo> Items, string? Continuation);

public sealed record DestinationFilter(MessageKind? Kind = null, FailureSource? Source = null, string? Contract = null, string? Application = null);

/// <summary>A count with how it was found: value, quality, method and when.</summary>
public sealed record FailedMessageCountResult(long Value, CountQuality Quality, string Method, DateTimeOffset SampledAt);

/// <summary>Which messages to look at: those with these ids, or otherwise the first <paramref name="Limit"/>.</summary>
public sealed record FailedMessageSelection(IReadOnlyCollection<string>? MessageIds = null, int Limit = 20);

/// <summary>
/// One failed message in the same shape for every provider. A field the broker does not give is <c>null</c> and its entry in <see cref="Quality"/> says <c>Unavailable</c>.
/// The payload is only present when it was asked for.
/// </summary>
public sealed record DashboardFailedMessage(
    string Provider,
    string Environment,
    string DestinationId,
    string NativeAddress,
    string OriginalDestination,
    string? MessageId,
    string? Contract,
    string? ContractVersion,
    MessageKind MessageKind,
    string? SourceApplication,
    string? ConsumerApplication,
    FailureStage? FailureStage,
    FailureSource FailureSource,
    string? NativeReason,
    string? NativeDescription,
    string? Diagnostics,
    DateTimeOffset? FirstFailedAt,
    DateTimeOffset? LastFailedAt,
    int? Attempts,
    string? CorrelationId,
    string? CausationId,
    string? TraceParent,
    int ReplayCount,
    DateTimeOffset? LastReplayedAt,
    string? ReplayedFrom,
    bool PayloadRetrievable,
    int SizeBytes,
    InspectionEffect InspectionEffect,
    IReadOnlyDictionary<string, FieldQuality> Quality,
    string? Payload = null);

/// <summary>Records found, and whether the list may be cut short (a limit or scan cap was reached, or messages were held by another operator). <c>Continuation</c> is null: the existing admins have no paging token.</summary>
public sealed record InspectResult(IReadOnlyList<DashboardFailedMessage> Records, string? Continuation, bool Incomplete);

/// <summary>What happened to one message in a replay.</summary>
public enum ReplayOutcome
{
    /// <summary>Dry run only: it would be replayed to the target.</summary>
    WouldReplay,

    /// <summary>The replacement was accepted and the original settled.</summary>
    Replayed,

    /// <summary>Another operator or consumer held it, so it was left alone.</summary>
    SkippedLocked,

    /// <summary>It is not in the failure destination.</summary>
    NotFound,

    /// <summary>It cannot be replayed (for example it carries no source to return to).</summary>
    Unreplayable,

    /// <summary>The broker refused the replacement; the original is still where it was.</summary>
    Failed,

    /// <summary>The run stopped before this message, or the provider does not say why it was not replayed.</summary>
    Incomplete,

    /// <summary>The send timed out: it may or may not have been accepted, so the original was not settled and a duplicate is possible.</summary>
    Unknown,
}

public sealed record ReplayItem(string? MessageId, ReplayOutcome Outcome, string? Target, string? Detail = null);

/// <summary>The new content of a repaired message (US-014): its own id, the contract version it was validated against and the body (UTF-8 JSON). The host validates before it gets here; the provider only sends.</summary>
public sealed record RepairInstruction(string NewMessageId, string ContractVersion, string Payload);

/// <summary>What happened to a repair: the new message was accepted and the original settled, the broker refused it, the send timed out, or nothing was sent.</summary>
public enum RepairOutcome
{
    /// <summary>The new message was accepted and the original settled.</summary>
    Accepted,

    /// <summary>The broker refused the new message; the original is still where it was.</summary>
    Rejected,

    /// <summary>The send timed out: the new message may exist, and the original was not settled.</summary>
    Unknown,

    /// <summary>Nothing was sent: the original is not (or no longer) in the failure destination, or another operator holds it.</summary>
    NotDone,
}

/// <summary>The result of a repair. <c>Target</c> is where the new message went (or would have gone); <c>Detail</c> is the provider's own words.</summary>
public sealed record FailedMessageRepairReport(RepairOutcome Outcome, string? Target, string? Detail = null, bool OriginalSettled = true);

/// <summary>One outcome per message. <c>Failure</c> is the provider's own explanation of why a run stopped, when it gave one.</summary>
public sealed record FailedMessageReplayReport(bool DryRun, IReadOnlyList<ReplayItem> Items, bool Incomplete, string? Failure);

/// <summary>Why a facade call was refused or failed before it could report outcomes.</summary>
public enum ProviderFailureKind
{
    /// <summary>The environment or destination is not configured (or the request is malformed).</summary>
    NotFound,

    /// <summary>The configured identity may not do this.</summary>
    PermissionDenied,

    /// <summary>The operation is not supported by this provider or destination.</summary>
    Unsupported,

    /// <summary>A broker entity the destination needs does not exist.</summary>
    ResourceMissing,

    /// <summary>Anything else.</summary>
    Failed,
}

public sealed class FailedMessageProviderException(ProviderFailureKind kind, string message, Exception? inner = null) : Exception(message, inner)
{
    public ProviderFailureKind Kind { get; } = kind;
}
