namespace PolyTransit.Transport;

/// <summary>Transport-neutral outbound message: no broker types leak through this.</summary>
public sealed record OutboundTransportMessage(
    string ContractName,
    ReadOnlyMemory<byte> Body,
    IReadOnlyDictionary<string, string> Headers,
    string? Endpoint = null);

/// <summary>
/// Marks a transport that can deliver point-to-point commands: it honours <see cref="OutboundTransportMessage.Endpoint"/> (one named queue, mandatory,
/// <see cref="EndpointNotFoundException"/> when returned) and <see cref="ConsumerEndpoint.IsCommand"/> (a queue bound to no event exchange).
/// A transport without it cannot be used with commands; the runtime refuses to start rather than fan them out as events.
/// </summary>
public interface ICommandTransport : IMessageTransport { }

public interface IMessageTransport
{
    Task StartAsync(CancellationToken cancellationToken);
    Task StopAsync(CancellationToken cancellationToken);
    Task PublishAsync(OutboundTransportMessage message, CancellationToken cancellationToken);
}
