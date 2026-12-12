using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Runtime;
using PolyTransit.Outbox;
using PolyTransit.Transport;

namespace PolyTransit.Client.Outbox;

/// <summary>
/// Publishes committed outbox rows (docs/outbox.md, ADR 004): claim a bounded batch under a lease, publish each row with its stored message id through
/// the transport (the broker confirm is the success signal), record the result. At-least-once: a crash between the confirm and the "sent" mark
/// publishes the row again.
/// </summary>
public sealed class OutboxDispatcher(
    OutboxBatchPublisher publisher, IOutboxStore store, MessagingRuntime runtime, OutboxOptions options,
    ILogger<OutboxDispatcher> logger, TimeProvider? timeProvider = null, OutboxDispatcherStatus? dispatcherStatus = null) : BackgroundService
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private readonly OutboxDispatcherStatus status = dispatcherStatus ?? new OutboxDispatcherStatus(timeProvider);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var lastPurge = _time.GetTimestamp();
        while (!stoppingToken.IsCancellationRequested)
        {
            var worked = false;
            try
            {
                if (runtime.State == MessagingRuntimeState.Ready)
                {
                    worked = await publisher.DispatchOnceAsync(stoppingToken);
                    if (_time.GetElapsedTime(lastPurge) >= options.PurgeInterval)
                    {
                        lastPurge = _time.GetTimestamp();
                        var purged = await store.PurgeSentAsync(options.Retention, stoppingToken);
                        if (purged > 0) logger.LogInformation("Outbox: deleted {Count} sent message(s) older than {Retention}", purged, options.Retention);
                    }
                    status.RoundSucceeded();
                }
                else status.Touch();   // waiting for messaging to become ready is not a stuck loop
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                status.RoundFailed(ex);
                OutboxTelemetry.RoundErrors.Add(1, new KeyValuePair<string, object?>("scope", store.Scope));
                logger.LogError(ex, "Outbox dispatch round failed; will try again");   // the store (database) is unavailable: keep the loop alive
            }

            if (!worked)
            {
                try { await Task.Delay(options.PollInterval, _time, stoppingToken); }
                catch (OperationCanceledException) { break; }
            }
        }
    }
}
