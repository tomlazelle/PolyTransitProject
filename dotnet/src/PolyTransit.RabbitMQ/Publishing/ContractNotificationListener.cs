using System.Text;
using PolyTransit.Notifications;
using PolyTransit.RabbitMQ.Connections;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace PolyTransit.RabbitMQ.Publishing;

/// <summary>
/// Listens on the control exchange for "contract published" notifications (docs/contract-notifications.md). Every running instance
/// gets its own exclusive, auto-delete queue, so each one receives every notification (no competing consumers). Notifications are
/// best effort: this listener drops duplicates and malformed bodies, hands the rest to the handler in arrival order, and calls
/// <c>onResync</c> after each reconnect so the owner can reconcile with the registry for anything missed.
/// </summary>
public sealed class ContractNotificationListener(
    Func<ContractPublished, CancellationToken, Task> handler,
    Func<CancellationToken, Task>? onResync,
    ILogger<ContractNotificationListener> logger,
    int dedupeCapacity = 1024)
{
    private readonly NotificationDeduper _deduper = new(dedupeCapacity);
    private readonly CancellationTokenSource _stopping = new();
    private IChannel? _channel;
    private RabbitMqConnection? _connection;

    internal async Task StartAsync(RabbitMqConnection connection, string applicationName, CancellationToken ct)
    {
        _connection = connection;
        _channel = await connection.Connection.CreateChannelAsync(cancellationToken: ct);
        await _channel.ExchangeDeclareAsync(ContractPublished.ExchangeName, ExchangeType.Fanout, durable: true, autoDelete: false, cancellationToken: ct);
        var queue = $"{applicationName}.contract-events.{Guid.NewGuid():N}";
        await _channel.QueueDeclareAsync(queue, durable: false, exclusive: true, autoDelete: true, cancellationToken: ct);
        await _channel.QueueBindAsync(queue, ContractPublished.ExchangeName, string.Empty, cancellationToken: ct);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.ReceivedAsync += (_, d) => OnReceivedAsync(d.Body.ToArray());
        await _channel.BasicConsumeAsync(queue, autoAck: true, consumer, ct); // best effort: nothing is redelivered
        connection.Recovered += OnRecoveredAsync;
        logger.LogInformation("Listening for contract notifications on {Queue}", queue);
    }

    internal async Task StopAsync()
    {
        _stopping.Cancel();
        if (_connection is not null) _connection.Recovered -= OnRecoveredAsync;
        if (_channel is not null)
        {
            try { await _channel.CloseAsync(); } catch (Exception ex) { logger.LogWarning(ex, "Error closing the notification channel"); }
            _channel.Dispose();
            _channel = null;
        }
    }

    /// <summary>Handles one received body: parse, drop malformed and duplicates, call the handler. Public so tests can feed bodies directly.</summary>
    public async Task OnReceivedAsync(byte[] body)
    {
        var result = ContractNotification.TryParse(body, out var notification, out var error);
        if (result == NotificationParseResult.Invalid)
        {
            logger.LogWarning("Ignored a malformed contract notification: {Reason}", error);
            return;
        }
        if (result == NotificationParseResult.Ignored || notification is null) return;
        if (!_deduper.TryAdd(notification.EventId)) return;
        try { await handler(notification, _stopping.Token); }
        catch (Exception ex) { logger.LogError(ex, "The contract notification handler failed for {Name}:{Version}", notification.Name, notification.Version); }
    }

    private async Task OnRecoveredAsync()
    {
        if (onResync is null) return;
        try { await onResync(_stopping.Token); }
        catch (Exception ex) { logger.LogError(ex, "Reconciling contracts after a reconnect failed"); }
    }
}
