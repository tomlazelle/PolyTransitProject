using Microsoft.Extensions.Logging;
using PolyTransit.Scheduling;
using PolyTransit.Transport;

namespace PolyTransit.Client.Scheduling;

/// <summary>
/// The single dispatch handoff every provider uses: publishes the frozen envelope and headers through the transport, which waits for the
/// broker's publisher confirm. The bytes and message id are exactly those captured at submission.
/// </summary>
public sealed class ScheduledMessageDispatcher(IMessageTransport transport, ILogger<ScheduledMessageDispatcher> logger, IScheduledBodyStore? bodyStore = null) : IScheduledMessageDispatcher
{
    public async Task DispatchAsync(ScheduleSubmission submission, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(submission);
        if (submission.Kind == ScheduleKind.Command && !transport.Supports(TransportCapabilities.Commands))
            throw new InvalidOperationException($"Cannot dispatch scheduled command {submission.Id}: the configured transport does not support point-to-point commands.");

        // A process that only dispatches (the scheduler worker) never declared this event type: make sure its route exists.
        if (submission.Kind == ScheduleKind.Event && transport is IEventRouteTransport routes)
            await routes.EnsureEventRouteAsync(submission.Contract, cancellationToken);
        var body = await ResolveBodyAsync(submission, cancellationToken);
        await transport.PublishAsync(
            new OutboundTransportMessage(submission.Contract, body, submission.Headers, submission.Endpoint), cancellationToken);
        logger.LogInformation("Dispatched schedule {ScheduleId} ({Kind} {Contract}, message {MessageId})",
            submission.Id, submission.Kind, submission.Contract, submission.MessageId);
    }

    /// <summary>Inline bodies pass through. A reference is read back from the body store and checked against its recorded size and hash.</summary>
    private async Task<ReadOnlyMemory<byte>> ResolveBodyAsync(ScheduleSubmission submission, CancellationToken cancellationToken)
    {
        if (!ScheduledBodyReference.IsReference(submission.Body.Span)) return submission.Body;
        var (storeType, key, size, sha256) = ScheduledBodyReference.Parse(submission.Body.Span);
        if (bodyStore is null)
            throw new ScheduledBodyUnavailableException($"Schedule {submission.Id} keeps its body in a '{storeType}' body store, but none is configured in this process.");
        if (bodyStore.Type != storeType)
            throw new ScheduledBodyUnavailableException($"Schedule {submission.Id} keeps its body in a '{storeType}' body store, but this process is configured for '{bodyStore.Type}'.");
        var bytes = await bodyStore.ReadAsync(key, cancellationToken)
            ?? throw new ScheduledBodyUnavailableException($"The body of schedule {submission.Id} is missing from the '{storeType}' body store.");
        if (bytes.Length != size || !string.Equals(Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(bytes)), sha256, StringComparison.OrdinalIgnoreCase))
            throw new ScheduledBodyUnavailableException($"The body of schedule {submission.Id} in the '{storeType}' body store does not match its recorded size and hash.");
        return bytes;
    }
}
