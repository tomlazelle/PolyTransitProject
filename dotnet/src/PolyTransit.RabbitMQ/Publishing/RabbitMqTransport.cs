using System.Collections.Concurrent;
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
    ILogger<RabbitMqTransport> logger,
    ContractNotificationListener? notifications = null) : IRequestTransport, IEventRouteTransport, IConsumerTransport, ITransportStatus, ITransportCapabilities
{
    public string Provider => "rabbitmq";

    /// <summary>Events, commands, request/response and route provisioning come from the interfaces; an unroutable event is reported only when <c>FailOnUnroutable</c> is on (commands to a missing endpoint are always reported); topology is created idempotently (no scheduled delivery: delays use retry wait queues only).</summary>
    public TransportCapabilities Capabilities =>
        (rabbitOptions.FailOnUnroutable ? TransportCapabilities.UnroutableDetection : TransportCapabilities.None) | TransportCapabilities.CreatesResources;

    private readonly SemaphoreSlim _publishLock = new(1, 1);
    private readonly HashSet<string> _declaredContracts = [];
    private bool AddDeclared(string name) { lock (_declaredContracts) return _declaredContracts.Add(name); }
    private bool IsDeclared(string name) { lock (_declaredContracts) return _declaredContracts.Contains(name); }
    private readonly List<(IChannel Channel, string Tag)> _consumers = [];
    // Confirms are pipelined: many publishes may await the broker at once, keyed by publish sequence number.
    private readonly ConcurrentDictionary<ulong, TaskCompletionSource<bool>> _pendingConfirms = new();
    // Message ids the broker returned as unroutable (mandatory publishes). The basic.return arrives before the ack.
    private readonly ConcurrentDictionary<string, byte> _returned = new();
    private IChannel? _channel;
    private RetrySchedule _retrySchedule = new(5, TimeSpan.Zero, TimeSpan.Zero, 1, false);
    private CancellationTokenSource? _stopping;
    private int _inFlight;

    private string ApplicationName => messagingOptions.ApplicationName ?? "messaging";

    public bool IsConnected => connection.IsOpen && (_channel?.IsOpen ?? false);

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
        _channel.BasicReturnAsync += (_, e) =>
        {
            if (e.BasicProperties.CorrelationId is { } id) _returned[id] = 1;
            return Task.CompletedTask;
        };
        // A lost channel will never deliver the outstanding confirms; fail them now instead of after the timeout.
        _channel.ChannelShutdownAsync += (_, e) =>
        {
            FailPendingConfirms(new PublishOutcomeUnknownException(
                $"RabbitMQ channel closed before the message was confirmed: {e.ReplyText}. The message may or may not have been accepted."));
            return Task.CompletedTask;
        };

        foreach (var type in messagingOptions.Publishers)
        {
            var contract = ContractMetadata.GetIdentity(type);
            if (!AddDeclared(contract.Name)) continue;
            var exchange = RabbitMqTopology.ExchangeName(contract.Name);
            await _channel.ExchangeDeclareAsync(exchange, ExchangeType.Fanout, durable: true, autoDelete: false,
                cancellationToken: cancellationToken);
            logger.LogInformation("Topology created: exchange {Exchange}", exchange);
        }

        if (notifications is not null) await notifications.StartAsync(connection, ApplicationName, cancellationToken);
    }

    /// <summary>
    /// Graceful shutdown: stop taking new deliveries, let handlers already running finish (up to
    /// <see cref="RabbitMqOptions.ShutdownTimeout"/>), then cancel stragglers and close. Anything not acknowledged is
    /// redelivered by the broker, so nothing is lost either way.
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (notifications is not null) await notifications.StopAsync();
        foreach (var (channel, tag) in _consumers)
        {
            try { await channel.BasicCancelAsync(tag, cancellationToken: cancellationToken); }
            catch (Exception ex) { logger.LogWarning(ex, "Could not cancel consumer {Tag}", tag); }
        }

        await DrainInFlightAsync(cancellationToken);
        _stopping?.Cancel();

        foreach (var (channel, _) in _consumers)
        {
            try { await channel.CloseAsync(cancellationToken: cancellationToken); }
            catch (Exception ex) { logger.LogWarning(ex, "Error closing RabbitMQ consumer channel"); }
            channel.Dispose();
        }
        _consumers.Clear();

        if (_channel is not null)
        {
            try { await _channel.CloseAsync(cancellationToken: cancellationToken); }
            catch (Exception ex) { logger.LogWarning(ex, "Error closing RabbitMQ publish channel"); }
            _channel.Dispose();
            _channel = null;
        }
        await connection.DisposeAsync();
    }

    private async Task DrainInFlightAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _inFlight) == 0) return;
        logger.LogInformation("Waiting for {Count} in-flight message(s) to finish", Volatile.Read(ref _inFlight));
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(rabbitOptions.ShutdownTimeout);
        try
        {
            while (Volatile.Read(ref _inFlight) > 0) await Task.Delay(25, timeout.Token);
            logger.LogInformation("In-flight messages finished");
        }
        catch (OperationCanceledException)
        {
            logger.LogWarning("{Count} message(s) still running after the shutdown timeout; cancelling them (the broker will redeliver)",
                Volatile.Read(ref _inFlight));
        }
    }

    // ---- publishing -------------------------------------------------------------------------------------------

    public async Task EnsureEventRouteAsync(string contractName, CancellationToken cancellationToken)
    {
        await _publishLock.WaitAsync(cancellationToken);   // the channel is not thread-safe for concurrent operations
        try
        {
            if (IsDeclared(contractName)) return;
            var channel = _channel ?? throw new InvalidOperationException("RabbitMQ transport has not been started.");
            if (!channel.IsOpen) throw new TransportUnavailableException("RabbitMQ connection is down (recovering); the exchange could not be declared.");
            var exchange = RabbitMqTopology.ExchangeName(contractName);
            await channel.ExchangeDeclareAsync(exchange, ExchangeType.Fanout, durable: true, autoDelete: false, cancellationToken: cancellationToken);
            AddDeclared(contractName);
            logger.LogInformation("Topology created: exchange {Exchange}", exchange);
        }
        finally { _publishLock.Release(); }
    }

    public Task PublishAsync(OutboundTransportMessage message, CancellationToken cancellationToken)
    {
        if (message.Endpoint is { } endpoint)
        {
            // A command: the default exchange routes by queue name, and a mandatory publish is returned when that queue does not exist.
            var command = new BasicProperties
            {
                ContentType = "application/json",
                ContentEncoding = "utf-8",
                DeliveryMode = DeliveryModes.Persistent,
                MessageId = message.Headers.GetValueOrDefault(MessageHeaders.MessageId),
                Headers = message.Headers.ToDictionary(h => h.Key, h => (object?)h.Value),
                // A request nobody waits for any more is dropped by the broker when it reaches the head of the queue.
                Expiration = message.Expiration is { } ttl ? ((long)Math.Ceiling(ttl.TotalMilliseconds)).ToString(System.Globalization.CultureInfo.InvariantCulture) : null,
            };
            return PublishConfirmedAsync(string.Empty, RabbitMqTopology.CommandQueueName(endpoint, message.ContractName), command, message.Body,
                $"endpoint '{endpoint}' (contract '{message.ContractName}')", mandatory: true, cancellationToken, endpoint);
        }

        if (!IsDeclared(message.ContractName))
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
            properties, message.Body, $"contract '{message.ContractName}'", rabbitOptions.FailOnUnroutable, cancellationToken);
    }

    // ---- request / response -----------------------------------------------------------------------------------

    public async Task<string> StartReplyConsumerAsync(Func<InboundTransportMessage, Task> onReply, CancellationToken cancellationToken)
    {
        var queue = PolyTransit.Publishing.ReplyAddresses.QueueName(ApplicationName, Guid.NewGuid().ToString("N"));
        var channel = await connection.Connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: false, publisherConfirmationTrackingEnabled: false), cancellationToken);
        // Private to this process: gone when it is gone; replies are not retried, a lost reply is a timeout.
        await channel.QueueDeclareAsync(queue, durable: false, exclusive: true, autoDelete: true, cancellationToken: cancellationToken);
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, delivery) =>
        {
            try { await onReply(new InboundTransportMessage(delivery.Body, ReadHeaders(delivery.BasicProperties.Headers))); }
            catch (Exception ex) { logger.LogWarning(ex, "Could not process a reply from {Queue}", queue); }
        };
        var tag = await channel.BasicConsumeAsync(queue, autoAck: true, consumer, cancellationToken);
        _consumers.Add((channel, tag));
        logger.LogInformation("Reply queue {Queue} ready", queue);
        return queue;
    }

    public async Task PublishReplyAsync(
        string replyTo, ReadOnlyMemory<byte> body, IReadOnlyDictionary<string, string> headers, CancellationToken cancellationToken)
    {
        var properties = new BasicProperties
        {
            ContentType = "application/json",
            ContentEncoding = "utf-8",
            DeliveryMode = DeliveryModes.Transient,
            MessageId = headers.GetValueOrDefault(MessageHeaders.MessageId),
            Headers = headers.ToDictionary(h => h.Key, h => (object?)h.Value),
        };
        try
        {
            await PublishConfirmedAsync(string.Empty, replyTo, properties, body, $"reply queue '{replyTo}'", mandatory: true, cancellationToken);
        }
        catch (UnroutableMessageException)
        {
            // Returned: the caller's reply queue is gone (it stopped or crashed). Nobody is left to tell.
            logger.LogInformation("Dropped a reply to {ReplyTo}: the caller no longer exists", replyTo);
        }
    }

    private async Task PublishConfirmedAsync(
        string exchange, string routingKey, BasicProperties properties, ReadOnlyMemory<byte> body,
        string description, bool mandatory, CancellationToken cancellationToken, string? endpoint = null)
    {
        var channel = _channel ?? throw new InvalidOperationException("RabbitMQ transport has not been started.");
        if (!channel.IsOpen)
            throw new TransportUnavailableException(
                $"RabbitMQ connection is down (recovering); the message for {description} was not published.");

        TaskCompletionSource<bool> confirm = new(TaskCreationOptions.RunContinuationsAsynchronously);
        ulong sequence = 0;
        // A basic.return carries the properties back; a per-transfer AMQP correlation id (not the optional, possibly shared
        // message id) lets a mandatory transfer find out reliably that it was returned as unroutable.
        var transferId = mandatory ? Guid.NewGuid().ToString("N") : null;
        if (transferId is not null) properties.CorrelationId = transferId;
        var returnedByBroker = false;

        // The sequence number and the publish must be ordered together; the wait for the broker is not, so many
        // publishes can be in flight and confirmed together.
        await _publishLock.WaitAsync(cancellationToken);                 // cancelled here: nothing was sent
        try
        {
            sequence = await channel.GetNextPublishSequenceNumberAsync(cancellationToken);
            _pendingConfirms[sequence] = confirm;
            await channel.BasicPublishAsync(exchange, routingKey, mandatory, properties, body, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            _pendingConfirms.TryRemove(sequence, out _);
            throw;
        }
        catch (Exception ex)
        {
            _pendingConfirms.TryRemove(sequence, out _);
            // The write did not complete, so we cannot tell whether the broker saw the message.
            throw new PublishOutcomeUnknownException(
                $"Sending the message for {description} to RabbitMQ failed part-way: {ex.Message}. It may or may not have been accepted.", ex);
        }
        finally
        {
            _publishLock.Release();
        }

        try
        {
            // Cancellation from here on leaves the outcome unknown: the message is already on the wire.
            if (!await confirm.Task.WaitAsync(rabbitOptions.ConfirmTimeout, cancellationToken))
                throw new PublishRejectedException($"RabbitMQ rejected the message for {description} (negative acknowledgement).");
        }
        catch (TimeoutException)
        {
            throw new PublishOutcomeUnknownException(
                $"RabbitMQ did not confirm the message for {description} within {rabbitOptions.ConfirmTimeout.TotalSeconds:0.##}s. " +
                "It may or may not have been accepted.");
        }
        finally
        {
            _pendingConfirms.TryRemove(sequence, out _);
            // A basic.return followed by a timeout, nack or cancel must not leave its entry behind.
            returnedByBroker = transferId is not null && _returned.TryRemove(transferId, out _);
        }

        if (mandatory && returnedByBroker)
        {
            if (endpoint is not null)
                throw new EndpointNotFoundException(endpoint,
                    $"RabbitMQ returned the command for {description}: the endpoint does not exist (no worker of '{endpoint}' has ever started), so it was not delivered.");
            throw new UnroutableMessageException(
                $"RabbitMQ accepted the message for {description} but no queue is bound to its exchange (nobody is subscribed), so it was dropped.");
        }
    }

    private Task OnConfirmAsync(ulong deliveryTag, bool multiple, bool ack)
    {
        if (multiple)
        {
            foreach (var key in _pendingConfirms.Keys.Where(k => k <= deliveryTag))
                if (_pendingConfirms.TryRemove(key, out var tcs)) tcs.TrySetResult(ack);
        }
        else if (_pendingConfirms.TryRemove(deliveryTag, out var tcs))
        {
            tcs.TrySetResult(ack);
        }
        return Task.CompletedTask;
    }

    private void FailPendingConfirms(Exception error)
    {
        foreach (var key in _pendingConfirms.Keys)
            if (_pendingConfirms.TryRemove(key, out var tcs)) tcs.TrySetException(error);
    }

    // ---- consuming --------------------------------------------------------------------------------------------

    /// <summary>
    /// Declares a durable queue. Declaration is idempotent only when the existing queue matches: on a mismatch the broker answers 406 and closes the
    /// channel, which is reported as <see cref="TopologyConflictException"/>. Nothing is ever deleted or altered.
    /// <paramref name="arguments"/> is supplied only for retry wait queues, whose settings are fixed by the SDK rather than by the queue policy.
    /// </summary>
    private static async Task DeclareQueueAsync(IChannel channel, string queue, string queueType, CancellationToken ct,
        Dictionary<string, object?>? arguments = null, bool waitQueue = false)
    {
        arguments ??= RabbitMqTopology.QueueArguments(queueType);
        try
        {
            await channel.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false, arguments: arguments, cancellationToken: ct);
        }
        catch (global::RabbitMQ.Client.Exceptions.OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == 406)
        {
            var broker = ex.ShutdownReason?.ReplyText;
            var message = waitQueue
                ? $"Retry wait queue '{queue}' already exists with different settings than PolyTransit declares ({broker}). PolyTransit never deletes or changes an existing queue; " +
                  "once the wait queue is empty, delete it yourself and restart (see docs/topology.md)."
                : $"Queue '{queue}' already exists with settings that differ from what the configured '{queueType}' queue policy declares (a different queue type or other arguments: {broker}). " +
                  "PolyTransit never deletes or changes an existing queue. Either configure the queue type it already has, or migrate the queue yourself " +
                  "(create a new queue, shovel the messages across, then delete the old one); see docs/topology.md.";
            throw new TopologyConflictException(queue, queueType, message, ex);
        }
    }

    public async Task StartConsumingAsync(IReadOnlyCollection<ConsumerEndpoint> endpoints, CancellationToken cancellationToken)
    {
        rabbitOptions.Validate();
        foreach (var unknown in rabbitOptions.ContractQueueTypes.Keys.Where(k => endpoints.All(e => e.Contract.Name != k)))
            logger.LogWarning("RabbitMqOptions.ContractQueueTypes has an entry for '{Contract}', which this application does not consume; the default queue type applies to its queues", unknown);
        _retrySchedule = messagingOptions.CreateRetrySchedule();   // validates the retry settings before anything starts
        var preparedChannels = new List<IChannel>();   // declared but not yet consuming; closed if startup fails
        try
        {
            await StartEndpointsAsync(endpoints, preparedChannels, cancellationToken);
        }
        catch
        {
            // All-or-nothing: close every channel opened so far (a bounded wait, so a dead connection cannot mask the original error).
            foreach (var channel in _consumers.Select(c => c.Channel).Concat(preparedChannels).Distinct())
            {
                using var bound = new CancellationTokenSource(TimeSpan.FromSeconds(5));   // per channel, so one hung close cannot starve the rest
                try { await channel.CloseAsync(bound.Token); }
                catch (Exception ex) { logger.LogDebug(ex, "Ignoring an error while closing a channel after failed startup (a 406 has already closed its channel)"); }
                finally { channel.Dispose(); }
            }
            _consumers.Clear();
            throw;
        }
    }

    private async Task StartEndpointsAsync(IReadOnlyCollection<ConsumerEndpoint> endpoints, List<IChannel> preparedChannels, CancellationToken cancellationToken)
    {
        // Phase 1 declares every endpoint's topology; phase 2 starts consuming. A conflicting queue therefore fails startup before any handler can run.
        var prepared = new List<(IChannel Channel, ConsumerEndpoint Endpoint, string Queue, string InvalidQueue, string ErrorQueue)>();
        foreach (var endpoint in endpoints)
        {
            var contractName = endpoint.Contract.Name;
            var exchange = RabbitMqTopology.ExchangeName(contractName);
            // A command handler consumes its own queue, bound to nothing: it never sees events of the same contract.
            var queue = endpoint.IsCommand
                ? RabbitMqTopology.CommandQueueName(ApplicationName, contractName)
                : RabbitMqTopology.QueueName(ApplicationName, contractName);
            var invalidQueue = RabbitMqTopology.InvalidQueueName(queue);
            var errorQueue = RabbitMqTopology.ErrorQueueName(queue);

            var channel = await connection.Connection.CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: false, publisherConfirmationTrackingEnabled: false,
                    consumerDispatchConcurrency: rabbitOptions.ConsumerConcurrency),
                cancellationToken);
            preparedChannels.Add(channel);

            // Declaration is idempotent; a consumer-only application also needs the exchange to bind to.
            if (!endpoint.IsCommand)
                await channel.ExchangeDeclareAsync(exchange, ExchangeType.Fanout, durable: true, autoDelete: false,
                    cancellationToken: cancellationToken);
            var queueType = rabbitOptions.QueueTypeFor(contractName);
            foreach (var q in new[] { queue, invalidQueue, errorQueue })
                await DeclareQueueAsync(channel, q, queueType, cancellationToken);
            if (!endpoint.IsCommand)
                await channel.QueueBindAsync(queue, exchange, routingKey: string.Empty, cancellationToken: cancellationToken);
            // One wait queue per retry delay: every message in it expires after exactly that long (no head-of-line blocking)
            // and dead-letters through the default exchange straight back to the consumer queue.
            foreach (var delayMs in _retrySchedule.Tiers())
                await DeclareQueueAsync(channel, RabbitMqTopology.RetryQueueName(queue, delayMs), RabbitMqTopology.QuorumQueueType, cancellationToken,
                    new Dictionary<string, object?>
                    {
                        ["x-queue-type"] = "quorum",                    // replicated; required for at-least-once dead-lettering
                        ["x-dead-letter-strategy"] = "at-least-once",   // an expired message is not lost if the consumer queue's node is down
                        ["x-overflow"] = "reject-publish",              // required by at-least-once dead-lettering
                        ["x-message-ttl"] = delayMs,
                        ["x-dead-letter-exchange"] = string.Empty,
                        ["x-dead-letter-routing-key"] = queue,
                    }, waitQueue: true);
            await channel.BasicQosAsync(0, rabbitOptions.PrefetchCount, global: false, cancellationToken);
            if (endpoint.IsCommand)
                logger.LogInformation("Topology created: command queue {Queue}; invalid queue {InvalidQueue}; error queue {ErrorQueue}",
                    queue, invalidQueue, errorQueue);
            else
                logger.LogInformation(
                    "Topology created: queue {Queue} bound to {Exchange}; invalid queue {InvalidQueue}; error queue {ErrorQueue}",
                    queue, exchange, invalidQueue, errorQueue);

            prepared.Add((channel, endpoint, queue, invalidQueue, errorQueue));
        }

        foreach (var (channel, endpoint, queue, invalidQueue, errorQueue) in prepared)
        {
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += (_, delivery) => OnDeliveryAsync(channel, endpoint, queue, invalidQueue, errorQueue, delivery);
            var tag = await channel.BasicConsumeAsync(queue, autoAck: false, consumer, cancellationToken);
            _consumers.Add((channel, tag));
            logger.LogInformation("Consumer started on queue {Queue} for contract {Contract}", queue, endpoint.Contract);
        }
    }

    private async Task OnDeliveryAsync(
        IChannel channel, ConsumerEndpoint endpoint, string queue, string invalidQueue, string errorQueue,
        BasicDeliverEventArgs delivery)
    {
        Interlocked.Increment(ref _inFlight);
        var stopping = _stopping?.Token ?? CancellationToken.None;
        try
        {
            var headers = ReadHeaders(delivery.BasicProperties.Headers);
            var result = await endpoint.Handler.HandleAsync(new InboundTransportMessage(delivery.Body, headers), stopping);

            switch (result.Disposition)
            {
                case InboundDisposition.Ack:
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, stopping);
                    break;

                case InboundDisposition.Invalid:
                    // Preserve first, acknowledge second: if the move fails the original is requeued, never lost.
                    await RepublishAsync(invalidQueue, queue, delivery, new Dictionary<string, object?>
                    {
                        [MessageHeaders.InvalidReason] = result.Reason ?? "invalid message",
                        [MessageHeaders.InvalidErrors] = JsonSerializer.Serialize(
                            (result.Errors ?? []).Select(e => new { path = e.Path, message = e.Message })),
                        [MessageHeaders.InvalidTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
                        [MessageHeaders.InvalidConsumer] = ApplicationName,
                    }, stopping);
                    logger.LogWarning("Invalid message moved to {InvalidQueue}: {Reason}", invalidQueue, result.Reason);
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, stopping);
                    await NotifyFailureAsync(endpoint, delivery, headers, result.Disposition, stopping);
                    break;

                case InboundDisposition.Retry:
                {
                    // Wait in the broker, not here: copy to the wait queue for this attempt's delay (it dead-letters back to
                    // the consumer queue when the delay is up), and only then acknowledge the original.
                    var failedAttempt = ReadRetryCount(headers) + 1;
                    var delayMs = _retrySchedule.DelayMs(failedAttempt);
                    var target = delayMs == 0 ? queue : RabbitMqTopology.RetryQueueName(queue, delayMs);
                    await RepublishAsync(target, queue, delivery, new Dictionary<string, object?>
                    {
                        [MessageHeaders.RetryCount] = failedAttempt.ToString(),
                        [MessageHeaders.RetryReason] = result.Reason ?? "consumer failed",
                        [MessageHeaders.RetryTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
                    }, stopping);
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, stopping);
                    break;
                }

                case InboundDisposition.Defer:
                {
                    // Look again later without spending an attempt: same x-retry-count, parked in a wait queue.
                    var count = ReadRetryCount(headers);
                    var delayMs = _retrySchedule.DelayMs(Math.Max(1, count));
                    var parked = delayMs > 0 && _retrySchedule.Tiers().Contains(delayMs);
                    if (!parked) await Task.Delay(TimeSpan.FromSeconds(1), stopping);   // no wait queue to use: pause here instead
                    await RepublishAsync(parked ? RabbitMqTopology.RetryQueueName(queue, delayMs) : queue, queue, delivery,
                        new Dictionary<string, object?> { [MessageHeaders.RetryReason] = result.Reason ?? "deferred" }, stopping);
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, stopping);
                    break;
                }

                case InboundDisposition.Fault:
                    await RepublishAsync(errorQueue, queue, delivery, new Dictionary<string, object?>
                    {
                        [MessageHeaders.ErrorReason] = result.Reason ?? "consumer failed",
                        [MessageHeaders.ErrorTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
                        [MessageHeaders.ErrorConsumer] = ApplicationName,
                    }, stopping);
                    logger.LogError("Message moved to {ErrorQueue} after repeated consumer failures: {Reason}", errorQueue, result.Reason);
                    await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, stopping);
                    await NotifyFailureAsync(endpoint, delivery, headers, result.Disposition, stopping);
                    break;

                default: // Discard
                    await channel.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: false, stopping);
                    await NotifyFailureAsync(endpoint, delivery, headers, result.Disposition, stopping);
                    break;
            }
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            // Shutdown timeout elapsed: leave the delivery unacknowledged so the broker redelivers it.
        }
        catch (Exception ex)
        {
            // Includes a connection lost mid-flight: the broker redelivers anything unacknowledged after recovery.
            logger.LogError(ex, "Failed to complete delivery from {Queue}; it will be redelivered", queue);
            // Pause briefly before giving the message back so a broken retry/error queue cannot cause a hot redelivery loop.
            try { await Task.Delay(TimeSpan.FromSeconds(1), stopping); } catch (OperationCanceledException) { }
            try { await channel.BasicNackAsync(delivery.DeliveryTag, multiple: false, requeue: true, CancellationToken.None); }
            catch (Exception nackEx) { logger.LogDebug(nackEx, "Could not nack delivery from {Queue} (channel is likely closed)", queue); }
        }
        finally
        {
            Interlocked.Decrement(ref _inFlight);
        }
    }

    /// <summary>Tells the handler a delivery has been settled as a final failure (a request's caller is answered). Best effort: the delivery is already settled.</summary>
    private async Task NotifyFailureAsync(
        ConsumerEndpoint endpoint, BasicDeliverEventArgs delivery, IReadOnlyDictionary<string, string> headers, InboundDisposition disposition, CancellationToken ct)
    {
        if (endpoint.Handler is not IInboundFailureNotifier notifier) return;
        try { await notifier.NotifyFailureAsync(new InboundTransportMessage(delivery.Body, headers), disposition, ct); }
        catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Could not notify the handler of a failed delivery"); }
    }

    /// <summary>
    /// Publishes a confirmed copy to a queue (default exchange). The body and the application headers are kept untouched;
    /// the broker's own dead-letter bookkeeping (<c>x-death</c>, <c>x-first-death-*</c>) is dropped because the framework's
    /// <c>x-retry-*</c> headers replace it. Always <c>mandatory</c>: a missing target queue must fail the transfer (so the
    /// original is given back), never silently drop the message.
    /// </summary>
    private async Task RepublishAsync(
        string targetQueue, string originalQueue, BasicDeliverEventArgs delivery, Dictionary<string, object?> extraHeaders, CancellationToken ct)
    {
        var headers = new Dictionary<string, object?>(delivery.BasicProperties.Headers ?? new Dictionary<string, object?>());
        foreach (var key in headers.Keys.Where(k => k == "x-death" || k.StartsWith("x-first-death-", StringComparison.Ordinal)).ToList())
            headers.Remove(key);
        headers[MessageHeaders.OriginalQueue] = originalQueue;
        foreach (var (key, value) in extraHeaders) headers[key] = value;

        var properties = new BasicProperties
        {
            ContentType = delivery.BasicProperties.ContentType,
            ContentEncoding = delivery.BasicProperties.ContentEncoding,
            MessageId = delivery.BasicProperties.MessageId,
            DeliveryMode = DeliveryModes.Persistent,
            Headers = headers,
        };
        await PublishConfirmedAsync(string.Empty, targetQueue, properties, delivery.Body, $"queue '{targetQueue}'", mandatory: true, ct);
    }

    private static int ReadRetryCount(IReadOnlyDictionary<string, string> headers) =>
        headers.TryGetValue(MessageHeaders.RetryCount, out var v) && int.TryParse(v, out var n) && n >= 0 ? n : 0;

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
