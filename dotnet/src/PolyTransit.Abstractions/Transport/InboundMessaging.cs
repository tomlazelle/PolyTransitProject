using PolyTransit.Contracts;

namespace PolyTransit.Transport;

/// <summary>A delivery as seen by the framework: body bytes plus string headers. No broker types. The body may point at a transport buffer that is reused once the handler returns (RabbitMQ.Client does): copy it to keep it.</summary>
public sealed record InboundTransportMessage(
    ReadOnlyMemory<byte> Body,
    IReadOnlyDictionary<string, string> Headers);

public enum InboundDisposition
{
    /// <summary>Processed successfully: acknowledge.</summary>
    Ack,

    /// <summary>Contract/protocol-invalid or unprocessable: preserve in the invalid-message store, then acknowledge.</summary>
    Invalid,

    /// <summary>Consumer failed: redeliver the message (the transport counts attempts in <c>x-retry-count</c>).</summary>
    Retry,

    /// <summary>Not processed because another worker holds the message: wait and redeliver <b>without</b> counting an attempt.</summary>
    Defer,

    /// <summary>Consumer failed and attempts are exhausted: move the message to the error store, then acknowledge.</summary>
    Fault,

    /// <summary>Consumer failed: drop the message.</summary>
    Discard,
}

public sealed record InboundResult(
    InboundDisposition Disposition,
    string? Reason = null,
    IReadOnlyCollection<ValidationError>? Errors = null)
{
    public static InboundResult Ack { get; } = new(InboundDisposition.Ack);

    public static InboundResult Faulted(string reason) => new(InboundDisposition.Fault, reason);

    public static InboundResult Invalid(string reason, IReadOnlyCollection<ValidationError>? errors = null) =>
        new(InboundDisposition.Invalid, reason, errors ?? [new ValidationError("$", reason)]);
}

/// <summary>Handles deliveries for one consumer endpoint. Must not throw for bad input; it returns a disposition.</summary>
public interface IInboundMessageHandler
{
    Task<InboundResult> HandleAsync(InboundTransportMessage message, CancellationToken cancellationToken);
}

/// <summary>
/// Optional on an <see cref="IInboundMessageHandler"/>: told by the transport after a delivery was settled as <see cref="InboundDisposition.Invalid"/>,
/// <see cref="InboundDisposition.Fault"/> or <see cref="InboundDisposition.Discard"/> (a final failure). Used to answer a request's caller. Best effort.
/// </summary>
public interface IInboundFailureNotifier
{
    Task NotifyFailureAsync(InboundTransportMessage message, InboundDisposition disposition, CancellationToken cancellationToken);
}

/// <summary>One consumed contract and the handler for its deliveries.</summary>
public sealed record ConsumerEndpoint(ContractIdentity Contract, IInboundMessageHandler Handler, bool IsCommand = false);

/// <summary>Capability of a transport that can deliver messages to endpoints. Separate from publishing by design.</summary>
public interface IConsumerTransport
{
    Task StartConsumingAsync(IReadOnlyCollection<ConsumerEndpoint> endpoints, CancellationToken cancellationToken);
}
