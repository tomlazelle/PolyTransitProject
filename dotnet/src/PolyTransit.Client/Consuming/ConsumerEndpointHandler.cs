using System.Text.Json;
using PolyTransit.Client.Configuration;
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
    string consumerKey = "") : IInboundMessageHandler
    where TConsumer : class, IMessageConsumer<TMessage>
{
    public async Task<InboundResult> HandleAsync(InboundTransportMessage message, CancellationToken cancellationToken)
    {
        var read = EnvelopeReader.Read(message.Body, message.Headers);
        if (!read.IsValid) return Invalid(read.Reason!, read.Errors, null);
        var envelope = read.Envelope!;

        if (envelope.Contract != contract.Identity)
            return Invalid(
                $"Unknown contract {envelope.Contract}; this consumer handles {contract.Identity}.",
                null, envelope.MessageId);

        var validation = contract.Validator.Validate(envelope.PayloadBytes);
        if (!validation.IsValid)
            return Invalid($"Payload failed validation against {contract.Identity}.", validation.Errors, envelope.MessageId);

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
        };

        var messageKey = envelope.MessageId.ToString();
        var claimed = false;
        try
        {
            if (inbox is not null)
            {
                await inbox.PurgeIfDueAsync(cancellationToken);
                switch (await inbox.Store.TryBeginAsync(consumerKey, messageKey, inbox.Options.Lease, cancellationToken))
                {
                    case InboxBeginResult.Duplicate:
                        logger.LogInformation("Message {MessageId} ({Contract}) was already processed by {Consumer}; acknowledged without running the handler",
                            envelope.MessageId, envelope.Contract, typeof(TConsumer).Name);
                        return InboundResult.Ack;
                    case InboxBeginResult.InProgress:
                        // Another worker is on it. Not acknowledged: if it fails, this copy is the retry; if it succeeds, the retry is a duplicate.
                        throw new InvalidOperationException($"Message {envelope.MessageId} is being processed by another worker.");
                }
                claimed = true;
            }

            await using var scope = scopeFactory.CreateAsyncScope();
            var consumer = scope.ServiceProvider.GetRequiredService<TConsumer>();
            await consumer.ConsumeAsync(context, cancellationToken);
            if (claimed) await inbox!.Store.CompleteAsync(consumerKey, messageKey, cancellationToken);
            return InboundResult.Ack;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Shutting down mid-handler: release the claim so the redelivery is not blocked until the lease runs out.
            if (claimed) await ReleaseAsync(messageKey);
            throw;
        }
        catch (Exception ex)
        {
            if (claimed) await ReleaseAsync(messageKey);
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

    private async Task ReleaseAsync(string messageKey)
    {
        try { await inbox!.Store.AbandonAsync(consumerKey, messageKey, CancellationToken.None); }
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
