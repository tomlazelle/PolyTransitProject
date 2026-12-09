namespace PolyTransit.Transport;

/// <summary>Transport-neutral outbound message: no broker types leak through this.</summary>
public sealed record OutboundTransportMessage(
    string ContractName,
    ReadOnlyMemory<byte> Body,
    IReadOnlyDictionary<string, string> Headers,
    string? Endpoint = null);

public interface IMessageTransport
{
    Task StartAsync(CancellationToken cancellationToken);
    Task StopAsync(CancellationToken cancellationToken);
    Task PublishAsync(OutboundTransportMessage message, CancellationToken cancellationToken);
}
