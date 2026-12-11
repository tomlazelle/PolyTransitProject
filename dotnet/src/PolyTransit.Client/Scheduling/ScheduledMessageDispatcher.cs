using Microsoft.Extensions.Logging;
using PolyTransit.Scheduling;
using PolyTransit.Transport;

namespace PolyTransit.Client.Scheduling;

/// <summary>
/// The single dispatch handoff every provider uses: publishes the frozen envelope and headers through the transport, which waits for the
/// broker's publisher confirm. The bytes and message id are exactly those captured at submission.
/// </summary>
public sealed class ScheduledMessageDispatcher(IMessageTransport transport, ILogger<ScheduledMessageDispatcher> logger) : IScheduledMessageDispatcher
{
    public async Task DispatchAsync(ScheduleSubmission submission, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(submission);
        if (submission.Kind == ScheduleKind.Command && transport is not ICommandTransport)
            throw new InvalidOperationException($"Cannot dispatch scheduled command {submission.Id}: the configured transport does not support point-to-point commands.");

        // A process that only dispatches (the scheduler worker) never declared this event type: make sure its route exists.
        if (submission.Kind == ScheduleKind.Event && transport is IEventRouteTransport routes)
            await routes.EnsureEventRouteAsync(submission.Contract, cancellationToken);
        await transport.PublishAsync(
            new OutboundTransportMessage(submission.Contract, submission.Body, submission.Headers, submission.Endpoint), cancellationToken);
        logger.LogInformation("Dispatched schedule {ScheduleId} ({Kind} {Contract}, message {MessageId})",
            submission.Id, submission.Kind, submission.Contract, submission.MessageId);
    }
}
