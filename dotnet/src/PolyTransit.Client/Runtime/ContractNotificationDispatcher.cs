using Microsoft.Extensions.Logging;
using PolyTransit.Notifications;

namespace PolyTransit.Client.Runtime;

/// <summary>
/// What every notification listener does with one received body (docs/contract-notifications-cloud-design.md): parse it, drop malformed and unknown-type bodies and duplicates
/// (by event id), and hand the rest to the handler in arrival order. A failing handler is logged, never thrown into the broker's receive loop: notifications are best effort and
/// the owner reconciles with the registry. The RabbitMQ listener does the same inline; the Azure and AWS listeners share this.
/// </summary>
public sealed class ContractNotificationDispatcher(
    Func<ContractPublished, CancellationToken, Task> handler,
    ILogger logger,
    int dedupeCapacity = 1024)
{
    private readonly NotificationDeduper _deduper = new(dedupeCapacity);

    public async Task OnReceivedAsync(ReadOnlyMemory<byte> body, CancellationToken cancellationToken)
    {
        var result = ContractNotification.TryParse(body.Span, out var notification, out var error);
        if (result == NotificationParseResult.Invalid)
        {
            logger.LogWarning("Ignored a malformed contract notification: {Reason}", error);
            return;
        }
        if (result == NotificationParseResult.Ignored || notification is null) return;
        if (!_deduper.TryAdd(notification.EventId)) return;
        try { await handler(notification, cancellationToken); }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }   // the owner is stopping
        catch (Exception ex) { logger.LogError(ex, "The contract notification handler failed for {Name}:{Version}", notification.Name, notification.Version); }
    }
}
