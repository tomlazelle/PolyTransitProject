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
//   OperationCanceledException              before the send: not sent. While waiting for the confirm: outcome unknown. The neutral classifier
//                                           cannot tell which, so it reports Unknown (the conservative choice: treat it as possibly delivered).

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
/// The provider-neutral meaning of a publish (ADR 015). <see cref="Accepted"/> means the broker took responsibility for the message; it never means a consumer
/// processed it. There is no "delivered" outcome and no exactly-once claim.
/// </summary>
public enum PublishOutcome
{
    /// <summary>Not sent: the payload failed its contract, or the broker was unreachable. Safe to retry; there is no duplicate risk.</summary>
    NotSent,

    /// <summary>The broker accepted (confirmed) the message and holds it.</summary>
    Accepted,

    /// <summary>The broker refused the message.</summary>
    Rejected,

    /// <summary>The broker accepted the message but there is nowhere to deliver it (no consumer destination), when the adapter can detect that.</summary>
    Unroutable,

    /// <summary>Sent, but the answer never arrived: the message may or may not exist. Retrying may duplicate it; the stable message id lets consumers deduplicate.</summary>
    Unknown,
}

public static class PublishOutcomeClassifier
{
    /// <summary>The outcome of a <c>PublishAsync</c> that ended with <paramref name="failure"/> (null when it returned normally). Any exception that is not a known outcome is <see cref="PublishOutcome.Unknown"/>.</summary>
    public static PublishOutcome Classify(Exception? failure) => failure switch
    {
        null => PublishOutcome.Accepted,
        PolyTransit.Contracts.ContractValidationException => PublishOutcome.NotSent,
        PublishOutcomeUnknownException => PublishOutcome.Unknown,          // before its base type: unknown is not "not sent"
        TransportUnavailableException => PublishOutcome.NotSent,
        TransportResourceMissingException => PublishOutcome.NotSent,       // the destination does not exist: nothing was sent
        PublishRejectedException => PublishOutcome.Rejected,
        UnroutableMessageException => PublishOutcome.Unroutable,           // includes EndpointNotFoundException
        _ => PublishOutcome.Unknown,                                       // including cancellation: it cannot be told whether the send had happened
    };
}
