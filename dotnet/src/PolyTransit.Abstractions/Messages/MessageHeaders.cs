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

    // Retry bookkeeping and the error store (consumer threw too many times). Original headers are always kept.
    public const string RetryCount = "x-retry-count";
    public const string ErrorReason = "x-error-reason";
    public const string ErrorTimestamp = "x-error-timestamp";
    public const string ErrorConsumer = "x-error-consumer";

    // Added by a consumer when it moves an undeliverable message to its invalid-message queue (original headers are kept).
    public const string InvalidReason = "x-invalid-reason";
    public const string InvalidErrors = "x-invalid-errors";
    public const string InvalidTimestamp = "x-invalid-timestamp";
    public const string InvalidConsumer = "x-invalid-consumer";
}
