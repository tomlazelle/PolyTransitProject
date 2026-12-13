using PolyTransit.Client.Configuration;
using PolyTransit.Client.Runtime;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.Serialization;
using PolyTransit.Transport;

namespace PolyTransit.Client.Publishing;

/// <summary>Sends a request as a command carrying a reply address, then waits for its response (docs/adr/003-request-response.md).</summary>
public sealed class RequestSender(
    MessagingRuntime runtime, MessagingOptions options, MessagePublisher publisher, RequestCorrelator correlator,
    IMessageSerializer serializer, IMessageTransport transport, TimeProvider? timeProvider = null) : IRequestSender
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    public async Task<TResponse> RequestAsync<TRequest, TResponse>(
        string endpoint, TRequest request, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        requestOptions ??= new RequestOptions();
        CommandEndpoints.Validate(endpoint);
        var timeout = requestOptions.Timeout;
        if (timeout <= TimeSpan.Zero || timeout > TimeSpan.FromHours(1))
            throw new ArgumentOutOfRangeException(nameof(requestOptions), "Timeout must be greater than zero and at most one hour.");

        if (runtime.State != MessagingRuntimeState.Ready)
            throw new InvalidOperationException($"Cannot request {typeof(TRequest).FullName}: messaging runtime is {runtime.State}, not Ready.");
        if (!options.RequestSenders.Contains(new RequestRegistration(typeof(TRequest), typeof(TResponse)))
            || !runtime.TypeContracts.TryGetValue(typeof(TRequest), out var requestContract)
            || !runtime.TypeContracts.TryGetValue(typeof(TResponse), out var responseContract))
            throw new InvalidOperationException(
                $"{typeof(TRequest).FullName} / {typeof(TResponse).FullName} is not registered as a request. Call AddRequestSender<{typeof(TRequest).Name}, {typeof(TResponse).Name}>() in AddMessaging.");
        if (!transport.Supports(TransportCapabilities.RequestReply))
            throw new InvalidOperationException("Cannot request: the configured transport does not support request/response.");
        var replyTo = correlator.ReplyAddress ?? throw new TransportUnavailableException("Cannot request: the reply queue is not available (broker connection is down or stopped).");

        var messageId = Guid.NewGuid();
        var entry = correlator.Register(messageId, runtime.Contracts.Get(responseContract));   // registered before the send: a fast reply cannot beat it
        var started = _time.GetTimestamp();
        try
        {
            var headers = new Dictionary<string, string>
            {
                [MessageHeaders.MessageKind] = MessageHeaders.RequestKind,
                [MessageHeaders.ReplyTo] = replyTo,
                [MessageHeaders.ExpiresAt] = _time.GetUtcNow().Add(timeout).UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture),
            };
            await publisher.SendCoreAsync(request, requestContract, endpoint,
                new PublishOptions { CorrelationId = requestOptions.CorrelationId, CausationId = requestOptions.CausationId },
                cancellationToken, messageId, headers, timeout);

            var remaining = timeout - _time.GetElapsedTime(started);
            try
            {
                var payload = await entry.Completion.Task.WaitAsync(remaining < TimeSpan.Zero ? TimeSpan.Zero : remaining, cancellationToken);
                return serializer.Deserialize<TResponse>(payload);
            }
            catch (TimeoutException)
            {
                throw new RequestTimeoutException(
                    $"No response for {requestContract} from endpoint '{endpoint}' within {timeout.TotalSeconds:0.##}s. The request may still be processed.");
            }
        }
        finally
        {
            correlator.Remove(messageId);
        }
    }
}
