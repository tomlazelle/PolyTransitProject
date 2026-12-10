using PolyTransit.Client.Publishing;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.Transport;

namespace PolyTransit.Client.Consuming;

/// <summary>Wraps a request handler's endpoint: when a request ends in the invalid or error queue (or is discarded), its caller is told.</summary>
public sealed class RequestFailureNotifier(IInboundMessageHandler inner, RequestReplier replier) : IInboundMessageHandler, IInboundFailureNotifier
{
    public Task<InboundResult> HandleAsync(InboundTransportMessage message, CancellationToken cancellationToken) =>
        inner.HandleAsync(message, cancellationToken);

    public Task NotifyFailureAsync(InboundTransportMessage message, InboundDisposition disposition, CancellationToken cancellationToken)
    {
        if (message.Headers.GetValueOrDefault(MessageHeaders.MessageKind) != MessageHeaders.RequestKind) return Task.CompletedTask;
        var code = disposition == InboundDisposition.Invalid ? ReplyAddresses.InvalidRequest : ReplyAddresses.HandlerFailed;
        return replier.ReplyFailureAsync(message.Headers, code, cancellationToken);
    }
}
