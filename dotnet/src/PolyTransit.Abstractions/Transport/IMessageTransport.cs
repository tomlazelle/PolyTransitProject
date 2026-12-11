namespace PolyTransit.Transport;

/// <summary>Transport-neutral outbound message: no broker types leak through this.</summary>
public sealed record OutboundTransportMessage(
    string ContractName,
    ReadOnlyMemory<byte> Body,
    IReadOnlyDictionary<string, string> Headers,
    string? Endpoint = null,
    TimeSpan? Expiration = null);

/// <summary>
/// Marks a transport that can deliver point-to-point commands: it honours <see cref="OutboundTransportMessage.Endpoint"/> (one named queue, mandatory,
/// <see cref="EndpointNotFoundException"/> when returned) and <see cref="ConsumerEndpoint.IsCommand"/> (a queue bound to no event exchange).
/// A transport without it cannot be used with commands; the runtime refuses to start rather than fan them out as events.
/// </summary>
public interface ICommandTransport : IMessageTransport { }

/// <summary>
/// A transport that can also carry request/response (docs/adr/003-request-response.md): a private reply queue per process, and replies published to
/// a caller's reply address. Requires <see cref="ICommandTransport"/> (a request is a command that sets <see cref="OutboundTransportMessage.Expiration"/>).
/// </summary>
public interface IRequestTransport : ICommandTransport
{
    /// <summary>Declares this process's private reply queue, delivers every message arriving on it to <paramref name="onReply"/>, and returns its address.</summary>
    Task<string> StartReplyConsumerAsync(Func<InboundTransportMessage, Task> onReply, CancellationToken cancellationToken);

    /// <summary>Publishes a reply (non-persistent, mandatory). A reply to a caller that no longer exists is dropped, not an error.</summary>
    Task PublishReplyAsync(string replyTo, ReadOnlyMemory<byte> body, IReadOnlyDictionary<string, string> headers, CancellationToken cancellationToken);
}

/// <summary>
/// A transport that can make sure the route for an event contract exists before publishing it. A process that only dispatches stored messages
/// (the scheduler worker) never declared the event types it carries, so it asks the transport to create the route; the operation is idempotent.
/// </summary>
public interface IEventRouteTransport : IMessageTransport
{
    Task EnsureEventRouteAsync(string contractName, CancellationToken cancellationToken);
}

public interface IMessageTransport
{
    Task StartAsync(CancellationToken cancellationToken);
    Task StopAsync(CancellationToken cancellationToken);
    Task PublishAsync(OutboundTransportMessage message, CancellationToken cancellationToken);
}
