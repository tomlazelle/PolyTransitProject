namespace PolyTransit.Transport;

// What PublishAsync can tell you (docs/delivery-semantics.md). A publish that returns normally was *confirmed by the
// broker*: it holds the message durably. That is not the same as a consumer having processed it.
//
//   returns                                 confirmed
//   ContractValidationException             not sent (payload failed the contract)
//   TransportUnavailableException           not sent (broker connection is down); safe to retry, no duplicate risk
//   PublishRejectedException                sent, broker refused it (nack); not confirmed
//   UnroutableMessageException              confirmed, but no queue was bound (only when FailOnUnroutable is on)
//   EndpointNotFoundException               a command to an endpoint that does not exist (always an error for commands)
//   PublishOutcomeUnknownException          sent, but no confirm arrived (timeout / connection lost); may or may not exist
//   OperationCanceledException              before the send: not sent. While waiting for the confirm: outcome unknown.

/// <summary>The broker negatively acknowledged the message (it could not take responsibility for it).</summary>
public sealed class PublishRejectedException(string message) : Exception(message);

/// <summary>
/// The broker confirmed the message but routed it to no queue (nobody is subscribed to the contract) and the transport is
/// configured to treat that as an error. The message was dropped by the broker.
/// </summary>
public class UnroutableMessageException(string message) : Exception(message);

/// <summary>
/// A command was sent to an endpoint whose command queue does not exist (no worker of that application has ever started), so the broker
/// returned it. Always raised for commands; nothing was delivered (docs/commands.md).
/// </summary>
public sealed class EndpointNotFoundException(string endpoint, string message) : UnroutableMessageException(message)
{
    public string Endpoint { get; } = endpoint;
}

/// <summary>
/// The message was sent but the broker's answer never arrived (confirm timeout, or the connection/channel was lost
/// first). It may or may not be on the broker. Retrying can produce a duplicate, so consumers must tolerate redelivery
/// (use the envelope's <c>messageId</c> to deduplicate). Derives from <see cref="TransportUnavailableException"/> so
/// existing handling for an unavailable broker keeps working.
/// </summary>
public sealed class PublishOutcomeUnknownException(string message, Exception? inner = null)
    : TransportUnavailableException(message, inner);

/// <summary>
/// A queue already exists on the broker with settings that differ from the configured topology policy (for example a classic queue where a quorum
/// queue was requested). The SDK never deletes or rewrites an existing queue; migrate it yourself (docs/topology.md).
/// </summary>
public sealed class TopologyConflictException(string queue, string requested, string message, Exception? inner = null) : Exception(message, inner)
{
    public string Queue { get; } = queue;

    /// <summary>The queue type the configuration asked for.</summary>
    public string Requested { get; } = requested;
}
