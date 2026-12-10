namespace PolyTransit.Messages;

/// <summary>Transport header names (section 26/27). Transport-neutral constants.</summary>
public static class MessageHeaders
{
    public const string MessageId = "x-message-id";
    public const string MessageType = "x-message-type";
    public const string ContractVersion = "x-contract-version";
    public const string ProtocolVersion = "x-messaging-protocol-version";
    public const string CorrelationId = "x-correlation-id";
    public const string CausationId = "x-causation-id";
    public const string Source = "x-source";

    /// <summary>"command" on a command (absent on events) and the endpoint it was sent to (docs/commands.md).</summary>
    public const string MessageKind = "x-message-kind";
    public const string Endpoint = "x-endpoint";
    public const string CommandKind = "command";

    // Request/response (docs/request-response.md, docs/adr/003-request-response.md).
    public const string RequestKind = "request";
    public const string ResponseKind = "response";
    public const string ReplyTo = "x-reply-to";
    public const string ExpiresAt = "x-expires-at";
    public const string InReplyTo = "x-in-reply-to";
    public const string ReplyStatus = "x-reply-status";
    /// <summary>The reserved <c>messageType</c> of an error response; its payload is <c>{ code, message }</c> and it is not a registry contract.</summary>
    public const string ErrorResponseType = "polytransit.error-response";

    // W3C Trace Context (docs/observability.md). Written only when a trace is active; ignored when absent or invalid.
    public const string TraceParent = "traceparent";
    public const string TraceState = "tracestate";

    // Retry bookkeeping and the error store (consumer threw too many times). Original headers are always kept.
    public const string RetryCount = "x-retry-count";
    public const string RetryReason = "x-retry-reason";
    public const string RetryTimestamp = "x-retry-timestamp";
    /// <summary>The consumer queue a message was originally delivered to; set on every copy moved to a retry, error or invalid queue.</summary>
    public const string OriginalQueue = "x-original-queue";
    // Added by the operator tools when a message is replayed from the error or invalid queue.
    public const string ReplayCount = "x-replay-count";
    public const string ReplayedAt = "x-replayed-at";
    public const string ReplayedFrom = "x-replayed-from";
    public const string ErrorReason = "x-error-reason";
    public const string ErrorTimestamp = "x-error-timestamp";
    public const string ErrorConsumer = "x-error-consumer";

    // Added by a consumer when it moves an undeliverable message to its invalid-message queue (original headers are kept).
    public const string InvalidReason = "x-invalid-reason";
    public const string InvalidErrors = "x-invalid-errors";
    public const string InvalidTimestamp = "x-invalid-timestamp";
    public const string InvalidConsumer = "x-invalid-consumer";
}
