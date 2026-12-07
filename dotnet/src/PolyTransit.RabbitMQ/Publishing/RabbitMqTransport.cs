using System.Text;
using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.RabbitMQ.Connections;
using PolyTransit.RabbitMQ.Topology;
using PolyTransit.Transport;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace PolyTransit.RabbitMQ.Publishing;

/// <summary>
/// RabbitMQ implementation of <see cref="IMessageTransport"/> and <see cref="IConsumerTransport"/>.
/// No RabbitMQ type escapes this assembly's public surface.
/// </summary>
public sealed class RabbitMqTransport(
    MessagingOptions messagingOptions,
    RabbitMqOptions rabbitOptions,
    RabbitMqConnection connection,
    ILogger<RabbitMqTransport> logger) : IMessageTransport, IConsumerTransport
{
    private static readonly TimeSpan ConfirmTimeout = TimeSpan.FromSeconds(30);

    private readonly SemaphoreSlim _publishLock = new(1, 1);
    private readonly HashSet<string> _declaredContracts = [];
    private readonly List<IChannel> _consumerChannels = [];
    private IChannel? _channel;
    private CancellationTokenSource? _stopping;

    // Publishes are serialized, so at most one confirm is outstanding at a time.
    private TaskCompletionSource<bool>? _pendingConfirm;
    private ulong _pendingSequence;

    private string ApplicationName => messagingOptions.ApplicationName ?? "messaging";

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _stopping = new CancellationTokenSource();
        await connection.ConnectAsync(ApplicationName, cancellationToken);

        // Publisher confirms are enabled, but the client library's own tracking is not: it stamps every message with
        // a ".NET"-specific "x-dotnet-pub-seq-no" header. We correlate broker acks ourselves to keep the wire clean.
        _channel = await connection.Connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: false),
            cancellationToken);
        _channel.BasicAcksAsync += (_, e) => OnConfirmAsync(e.DeliveryTag, e.Multiple, ack: true);
        _channel.BasicNacksAsync += (_, e) => OnConfirmAsync(e.DeliveryTag, e.Multiple, ack: false);

        foreach (var type in messagingOptions.Publishers)
        {
            var contract = ContractMetadata.GetIdentity(type);
            if (!_declaredContracts.Add(contract.Name)) continue;
            var exchange = RabbitMqTopology.ExchangeName(contract.Name);
            await _channel.ExchangeDeclareAsync(exchange, ExchangeType.Fanout, durable: true, autoDelete: false,
                cancellationToken: cancellationToken);
            logger.LogInformation("Topology created: exchange {Exchange}", exchange);
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _stopping?.Cancel();
        foreach (var channel in _consumerChannels)
        {
            try { await channel.CloseAsync(cancellationToken: cancellationToken); }
            catch (Exception ex) { logger.LogWarning(ex, "Error closing RabbitMQ consumer channel"); }
            channel.Dispose();
        }
        _consumerChannels.Clear();

        if (_channel is not null)
        {
            try { await _channel.CloseAsync(cancellationToken: cancellationToken); }
            catch (Exception ex) { logger.LogWarning(ex, "Error closing RabbitMQ publish channel"); }
            _channel.Dispose();
            _channel = null;
        }
        await connection.DisposeAsync();
    }

    // ---- publishing -------------------------------------------------------------------------------------------

    public Task PublishAsync(OutboundTransportMessage message, CancellationToken cancellationToken)
    {
        if (!_declaredContracts.Contains(message.ContractName))
            throw new InvalidOperationException(
                $"No exchange was declared for contract '{message.ContractName}'; it is not a registered publisher.");

        var properties = new BasicProperties
        {
            ContentType = "application/json",
            ContentEncoding = "utf-8",
            DeliveryMode = DeliveryModes.Persistent,
            MessageId = message.Headers.GetValueOrDefault(MessageHeaders.MessageId),
            Headers = message.Headers.ToDictionary(h => h.Key, h => (object?)h.Value),
        };
        return PublishConfirmedAsync(RabbitMqTopology.ExchangeName(message.ContractName), string.Empty,
            properties, message.Body, $"contract '{message.ContractName}'", cancellationToken);
    }

    private async Task PublishConfirmedAsync(
        string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body,
        string description, CancellationToken cancellationToken)
    {
        var channel = _channel ?? throw new InvalidOperationException("RabbitMQ transport has not been started.");

        // One outstanding publish at a time: the channel is not safe for concurrent publishes, and it keeps
        // confirm correlation trivial.
        await _publishLock.WaitAsync(cancellationToken);
        try
        {
            var confirm = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            _pendingSequence = await channel.GetNextPublishSequenceNumberAsync(cancellationToken);
            _pendingConfirm = confirm;

            await channel.BasicPublishAsync(exchange, routingKey, mandatory: false, properties, body, cancellationToken);

            if (!await confirm.Task.WaitAsync(ConfirmTimeout, cancellationToken))
                throw new InvalidOperationException(
                    $"RabbitMQ did not accept the message for {description} (negative acknowledgement).");
        }
        catch (TimeoutException)
        {
            throw new TimeoutException(
                $"RabbitMQ did not confirm the message for {description} within {ConfirmTimeout.TotalSeconds:0}s.");
        }
        finally
        {
            _pendingConfirm = null;
            _publishLock.Release();
        }
    }

    private Task OnConfirmAsync(ulong deliveryTag, bool multiple, bool ack)
    {
        var pending = _pendingConfirm;
        if (pending is not null && (multiple ? deliveryTag >= _pendingSequence : deliveryTag == _pendingSequence))
            pending.TrySetResult(ack);
        return Task.CompletedTask;
    }

    // ---- consuming --------------------------------------------------------------------------------------------

    public async Task StartConsumingAsync(IReadOnlyCollection<ConsumerEndpoint> endpoints, CancellationToken cancellationToken)
    {
        foreach (var endpoint in endpoints)
        {
            var contractName = endpoint.Contract.Name;
            var exchange = RabbitMqTopology.ExchangeName(contractName);
            var queue = RabbitMqTopology.QueueName(ApplicationName, contractName);
            var invalidQueue = RabbitMqTopology.InvalidQueueName(queue);

            var channel = await connection.Connection.CreateChannelAsync(cancellationToken: cancellationToken);
            _consumerChannels.Add(channel);

            // Declaration is idempotent; a consumer-only application also needs the exchange to bind to.
            await channel.ExchangeDeclareAsync(exchange, ExchangeType.Fanout, durable: true, autoDelete: false,
                cancellationToken: cancellationToken);
            await channel.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false,
                cancellationToken: cancellationToken);
            await channel.QueueDeclareAsync(invalidQueue, durable: true, exclusive: false, autoDelete: false,
                cancellationToken: cancellationToken);
            await channel.QueueBindAsync(queue, exchange, routingKey: string.Empty, cancellationToken: cancellationToken);
            await channel.BasicQosAsync(0, rabbitOptions.PrefetchCount, global: false, cancellationToken);
            logger.LogInformation("Topology created: queue {Queue} bound to {Exchange}; invalid queue {InvalidQueue}",
                queue, exchange, invalidQueue);

            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += (_, delivery) => OnDeliveryAsync(channel, endpoint, queue, invalidQueue, delivery);
            await channel.BasicConsumeAsync(queue, autoAck: false, consumer, cancellationToken);
            logger.LogInformation("Consumer started on queue {Queue} for contract {Contract}", queue, endpoint.Contract);
        }
    }

    private async Task OnDeliveryAsync(
        IChannel channel, ConsumerEndpoint endpoint, string queue, string invalidQueue, BasicDeliverEventArgs delivery)
    {
        var stopping = _stopping?.Token ?? CancellationToken.None;
        try
        {
            var inbound = new InboundTransportMessage(delivery.Body, ReadHeaders(delivery.BasicProperties.Headers));
            var result = await endpoint.Handler.HandleAsync(inbound, stopping);

            switch (result.Disposition)
            {
                case InboundDisposition.Ack:
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, stopping);
                    break;

                case InboundDisposition.Invalid:
                    // Preserve first, acknowledge second: if the move fails the original is requeued, never lost.
                    await MoveToInvalidQueueAsync(invalidQueue, delivery, result, stopping);
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, stopping);
                    break;

                case InboundDisposition.Retry:
                    await channel.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: true, stopping);
                    break;

                default: // Discard
                    await channel.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: false, stopping);
                    break;
            }
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            // Shutting down: leave the delivery unacknowledged so the broker redelivers it.
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Failed to process delivery from {Queue}; requeueing", queue);
            try { await channel.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: true, CancellationToken.None); }
            catch (Exception nackEx) { logger.LogWarning(nackEx, "Could not nack delivery from {Queue}", queue); }
        }
    }

    /// <summary>Original body and headers are kept untouched; failure details are added as x-invalid-* headers.</summary>
    private async Task MoveToInvalidQueueAsync(
        string invalidQueue, BasicDeliverEventArgs delivery, InboundResult result, CancellationToken ct)
    {
        var headers = new Dictionary<string, object?>(delivery.BasicProperties.Headers ?? new Dictionary<string, object?>())
        {
            [MessageHeaders.InvalidReason] = result.Reason ?? "invalid message",
            [MessageHeaders.InvalidErrors] = JsonSerializer.Serialize(
                (result.Errors ?? []).Select(e => new { path = e.Path, message = e.Message })),
            [MessageHeaders.InvalidTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
            [MessageHeaders.InvalidConsumer] = ApplicationName,
        };
        var properties = new BasicProperties
        {
            ContentType = delivery.BasicProperties.ContentType,
            ContentEncoding = delivery.BasicProperties.ContentEncoding,
            MessageId = delivery.BasicProperties.MessageId,
            DeliveryMode = DeliveryModes.Persistent,
            Headers = headers,
        };

        // Default exchange routes by queue name.
        await PublishConfirmedAsync(string.Empty, invalidQueue, properties, delivery.Body,
            $"invalid-message queue '{invalidQueue}'", ct);
        logger.LogWarning("Invalid message moved to {InvalidQueue}: {Reason}", invalidQueue, result.Reason);
    }

    private static Dictionary<string, string> ReadHeaders(IDictionary<string, object?>? raw)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (raw is null) return headers;
        foreach (var (key, value) in raw)
        {
            if (value is null) continue;
            headers[key] = value switch
            {
                byte[] bytes => Encoding.UTF8.GetString(bytes),
                string s => s,
                _ => Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty,
            };
        }
        return headers;
    }
}
