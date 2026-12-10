using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.Serialization;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Client.Consuming;

/// <summary>
/// Runs a request handler as a command consumer and sends its result back (docs/adr/003-request-response.md): checks the reply address, skips a
/// request nobody waits for any more, turns <see cref="RequestFailureException"/> into an error response, validates the response before it is sent.
/// </summary>
public sealed class RequestHandlerAdapter<TRequest, TResponse, THandler>(
    THandler handler, MessagingRuntime runtime, RequestReplier replier, IMessageSerializer serializer, TimeProvider timeProvider,
    ILogger<RequestHandlerAdapter<TRequest, TResponse, THandler>> logger) : IMessageConsumer<TRequest>
    where THandler : class, IRequestHandler<TRequest, TResponse>
{
    public async Task ConsumeAsync(MessageContext<TRequest> context, CancellationToken cancellationToken)
    {
        context.Headers.TryGetValue(MessageHeaders.ReplyTo, out var replyTo);
        if (context.Headers.GetValueOrDefault(MessageHeaders.MessageKind) != MessageHeaders.RequestKind || !ReplyAddresses.IsValid(replyTo))
            throw new InvalidMessageException("A request handler received a message without a valid reply address (sent with SendAsync instead of RequestAsync?).");
        if (Expired(context.Headers.GetValueOrDefault(MessageHeaders.ExpiresAt)))
        {
            logger.LogWarning("Skipped request {MessageId}: its caller stopped waiting (or the clocks of caller and responder differ by more than {Tolerance}s)", context.MessageId, ClockTolerance.TotalSeconds);
            return;
        }

        var correlation = context.CorrelationId ?? context.MessageId.ToString().ToLowerInvariant();
        TResponse result;
        try { result = await handler.HandleAsync(context, cancellationToken); }
        catch (RequestFailureException failure)
        {
            await replier.ReplyErrorAsync(replyTo!, context.MessageId, correlation, failure.Code, failure.Reason, cancellationToken);
            return;
        }

        var responseContract = runtime.TypeContracts[typeof(TResponse)];
        var payload = serializer.Serialize(result);
        var validation = runtime.Contracts.Get(responseContract).Validator.Validate(payload);
        if (!validation.IsValid)   // a handler that answers badly has failed: retried, then the caller is told
            throw new ContractValidationException(responseContract, typeof(TResponse).FullName, validation.Errors);
        await replier.ReplyAsync(replyTo!, context.MessageId, correlation, responseContract, payload, cancellationToken);
    }

    private bool Expired(string? expiresAt) =>
        expiresAt is not null
        && DateTimeOffset.TryParseExact(expiresAt, "yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture,
            System.Globalization.DateTimeStyles.AssumeUniversal, out var at)
        && at + ClockTolerance < timeProvider.GetUtcNow();

    /// <summary>x-expires-at is an absolute time on the caller's clock; a few seconds of skew must not drop a live request.</summary>
    private static readonly TimeSpan ClockTolerance = TimeSpan.FromSeconds(5);
}
