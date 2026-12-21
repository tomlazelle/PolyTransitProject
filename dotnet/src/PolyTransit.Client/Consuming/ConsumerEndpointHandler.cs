using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Diagnostics;
using PolyTransit.Consumers;
using PolyTransit.Client.Inbox;
using PolyTransit.Contracts;
using PolyTransit.Inbox;
using PolyTransit.Messages;
using PolyTransit.Serialization;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Client.Consuming;

/// <summary>
/// Receive pipeline for one consumer (spec section 31): protocol -> envelope -> contract identity -> local cache ->
/// payload validation -> typed deserialization -> handler. Application code only runs after every check passes.
/// Reads only from the local contract cache; unknown contracts are never fetched or deserialized best-effort.
/// </summary>
public sealed class ConsumerEndpointHandler<TMessage, TConsumer>(
    ContractDescriptor contract,
    ConsumerFailureBehavior onFailure,
    int maxAttempts,
    IMessageSerializer serializer,
    IServiceScopeFactory scopeFactory,
    ILogger logger,
    InboxGuard? inbox = null,
    string consumerKey = "",
    PolyTransit.Client.Contracts.IAcceptedContractVersions? accepted = null,
    bool tracing = true,
    string messagingSystem = "rabbitmq") : IInboundMessageHandler
    where TConsumer : class, IMessageConsumer<TMessage>
{
    public async Task<InboundResult> HandleAsync(InboundTransportMessage message, CancellationToken cancellationToken)
    {
        using var span = MessagingTelemetry.StartProcess(tracing, messagingSystem, message.Headers);
        try
        {
            var result = await ProcessAsync(message, span, cancellationToken);
            MessagingTelemetry.SetOutcome(span, result.Disposition);
            return result;
        }
        catch (Exception ex)
        {
            MessagingTelemetry.Fail(span, ex);
            throw;
        }
    }

    private async Task<InboundResult> ProcessAsync(InboundTransportMessage message, System.Diagnostics.Activity? span, CancellationToken cancellationToken)
    {
        var read = EnvelopeReader.Read(message.Body, message.Headers);
        if (!read.IsValid) return Invalid(read.Reason!, read.Errors, null);
        var envelope = read.Envelope!;
        MessagingTelemetry.DescribeProcess(span, envelope.Contract, consumerKey, envelope.MessageId,
            envelope.CorrelationId, envelope.CausationId, ReadRetryCount(message.Headers) + 1);

        var active = contract;
        if (envelope.Contract != contract.Identity)
        {
            var other = accepted?.Lookup(envelope.Contract);
            if (other is null)
            {
                if (accepted is not null && accepted.IsConfigured(envelope.Contract))
                {
                    // Expected but not loaded yet: not the sender's fault, so it must not be dropped as invalid. It is retried (and
                    // ends in the error queue, not lost, if the contract never arrives).
                    accepted.Nudge(envelope.Contract);
                    logger.LogWarning("Contract {Contract} is configured but not loaded yet; message {MessageId} will be retried",
                        envelope.Contract, envelope.MessageId);
                    var tries = ReadRetryCount(message.Headers) + 1;
                    return new InboundResult(tries >= maxAttempts ? InboundDisposition.Fault : InboundDisposition.Retry,
                        $"Contract {envelope.Contract} is not loaded yet.");
                }
                return Invalid(
                    $"Unknown contract {envelope.Contract}; this consumer handles {contract.Identity}.",
                    null, envelope.MessageId);
            }
            active = other;
        }

        var validation = active.Validator.Validate(envelope.PayloadBytes);
        if (!validation.IsValid)
            return Invalid($"Payload failed validation against {active.Identity}.", validation.Errors, envelope.MessageId);

        TMessage payload;
        try
        {
            payload = serializer.Deserialize<TMessage>(envelope.PayloadBytes);
        }
        catch (Exception ex) when (ex is JsonException or NotSupportedException or InvalidOperationException)
        {
            return Invalid($"Payload could not be deserialized to the registered message type: {ex.Message}",
                null, envelope.MessageId);
        }

        var context = new MessageContext<TMessage>
        {
            Message = payload,
            MessageId = envelope.MessageId,
            Contract = envelope.Contract,
            CorrelationId = envelope.CorrelationId,
            CausationId = envelope.CausationId,
            Timestamp = envelope.Timestamp,
            Source = envelope.Source,
            Headers = message.Headers,
        };

        var messageKey = envelope.MessageId.ToString().ToLowerInvariant();   // one spelling per message id
        string? claimToken = null;
        try
        {
            if (inbox is not null)
            {
                await inbox.PurgeIfDueAsync(cancellationToken);
                inbox.Register(consumerKey);
                var claim = await inbox.Store.TryBeginAsync(consumerKey, messageKey, inbox.Options.Lease, cancellationToken);
                switch (claim.Result)
                {
                    case InboxBeginResult.Duplicate:
                        logger.LogInformation("Message {MessageId} ({Contract}) was already processed by {Consumer}; acknowledged without running the handler",
                            envelope.MessageId, envelope.Contract, typeof(TConsumer).Name);
                        return InboundResult.Ack;
                    case InboxBeginResult.InProgress:
                        // Another worker holds it. Wait and look again, but do not spend an attempt: a crashed worker's lease can
                        // outlast the whole retry budget, and the message must not reach the error queue for that.
                        return new InboundResult(InboundDisposition.Defer, "Being processed by another worker.");
                }
                claimToken = claim.Token;
            }

            await using var scope = scopeFactory.CreateAsyncScope();
            var consumer = scope.ServiceProvider.GetRequiredService<TConsumer>();
            using (MessageScope.Enter(new CurrentMessage(envelope.MessageId, envelope.CorrelationId, envelope.CausationId)))
            using (var handlerSpan = MessagingTelemetry.StartHandler(tracing, envelope.Contract))
            {
                try
                {
                    await consumer.ConsumeAsync(context, cancellationToken);
                }
                catch (Exception ex)
                {
                    MessagingTelemetry.Fail(handlerSpan, ex);
                    throw;
                }
            }
            if (claimToken is not null) await inbox!.Store.CompleteAsync(consumerKey, messageKey, cancellationToken);
            return InboundResult.Ack;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Shutting down mid-handler: release the claim so the redelivery is not blocked until the lease runs out.
            if (claimToken is not null) await ReleaseAsync(messageKey, claimToken);
            throw;
        }
        catch (InvalidMessageException ex)
        {
            if (claimToken is not null) await ReleaseAsync(messageKey, claimToken);
            return Invalid(ex.Message, null, envelope.MessageId);
        }
        catch (Exception ex)
        {
            if (claimToken is not null) await ReleaseAsync(messageKey, claimToken);
            // Attempts so far travel with the message (x-retry-count), so the policy needs no state in this process.
            var attempt = ReadRetryCount(message.Headers) + 1;
            var exhausted = attempt >= maxAttempts;
            var disposition = onFailure == ConsumerFailureBehavior.Discard ? InboundDisposition.Discard
                : exhausted ? InboundDisposition.Fault : InboundDisposition.Retry;
            logger.LogError(ex, "Consumer {Consumer} failed for message {MessageId} ({Contract}), attempt {Attempt} of {Max}: {Disposition}",
                typeof(TConsumer).Name, envelope.MessageId, envelope.Contract, attempt, maxAttempts, disposition);
            return new InboundResult(disposition, $"Consumer {typeof(TConsumer).Name} threw {ex.GetType().Name} on attempt {attempt}.");
        }
    }

    private async Task ReleaseAsync(string messageKey, string token)
    {
        try { await inbox!.Store.AbandonAsync(consumerKey, messageKey, token, CancellationToken.None); }
        catch (Exception ex) { logger.LogWarning(ex, "Could not release the inbox claim for {MessageId}; it expires with the lease", messageKey); }
    }

    private static int ReadRetryCount(IReadOnlyDictionary<string, string> headers) =>
        headers.TryGetValue(MessageHeaders.RetryCount, out var v) && int.TryParse(v, out var n) && n >= 0 ? n : 0;

    private InboundResult Invalid(string reason, IReadOnlyCollection<ValidationError>? errors, Guid? messageId)
    {
        logger.LogWarning("Invalid message received for {Contract} (message {MessageId}): {Reason}",
            contract.Identity, messageId?.ToString() ?? "unknown", reason);
        return InboundResult.Invalid(reason, errors);
    }
}
