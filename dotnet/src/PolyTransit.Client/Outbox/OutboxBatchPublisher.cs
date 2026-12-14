using Microsoft.Extensions.Logging;
using PolyTransit.Outbox;
using PolyTransit.Transport;

namespace PolyTransit.Client.Outbox;

/// <summary>
/// One claim-publish-record round of the outbox (docs/outbox.md, ADR 004), separate from the polling loop so it can be driven directly.
/// The broker confirm (the transport returning) is the success signal; every attempt publishes the row's stored message id.
/// </summary>
public sealed class OutboxBatchPublisher(
    IOutboxStore store, IMessageTransport transport, OutboxOptions options, ILogger<OutboxBatchPublisher> logger)
{
    private readonly RetrySchedule _schedule = Build(options);
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, bool> _routes = new();

    private static RetrySchedule Build(OutboxOptions options)
    {
        options.Validate();
        return new(options.MaxAttempts, options.RetryInitialDelay, options.RetryMaxDelay, options.RetryBackoffFactor, jitter: false);
    }

    /// <summary>One claim-publish-record round. True when it handled any rows (the next round should start at once).</summary>
    public async Task<bool> DispatchOnceAsync(CancellationToken cancellationToken)
    {
        var batch = await store.ClaimAsync(options.BatchSize, options.Lease, cancellationToken);
        if (batch.Count == 0) return false;

        // The lease covers the whole batch but rows are published one after another: past half the lease, stop publishing and hand the rest back
        // rather than let another dispatcher claim them while this one is still about to publish them.
        var started = System.Diagnostics.Stopwatch.StartNew();
        var rows = batch.OrderBy(e => e.Seq).ToList();
        var blockedKeys = new HashSet<string>();   // a row that fails holds back the later rows of its key within this batch
        var next = 0;
        try
        {
            for (; next < rows.Count; next++)
            {
                var entry = rows[next];
                if (cancellationToken.IsCancellationRequested || started.Elapsed >= options.Lease / 2
                    || (entry.OrderingKey is not null && blockedKeys.Contains(entry.OrderingKey)))
                {
                    await ReleaseQuietlyAsync(entry, attempted: false);
                    if (entry.OrderingKey is not null) blockedKeys.Add(entry.OrderingKey);   // keep order within the key
                    continue;
                }
                if (entry.Attempts > options.MaxAttempts)
                {
                    // Claimed too often without ever recording a result: a crash loop. Do not publish it again.
                    var error = $"Claimed {entry.Attempts} times without a recorded result (more than {options.MaxAttempts}).";
                    if (Recorded(entry, await store.MarkFailedAsync(entry, error, CancellationToken.None))) OutboxTelemetry.Poisoned.Add(1, Scope);
                    logger.LogError("Outbox message {MessageId} ({Contract}) is poison after {Attempts} claims", entry.MessageId, entry.Contract, entry.Attempts);
                    if (entry.OrderingKey is not null) blockedKeys.Add(entry.OrderingKey);
                    continue;
                }

                try
                {
                    if (entry.Endpoint is not null) transport.Require(TransportCapabilities.Commands, "Dispatching an outbox command");   // never published as an event: refused, the row retries and then becomes poison with this reason
                    // A dispatcher-only worker never declared this event type: make sure its route exists (idempotent), as the scheduler worker does.
                    if (entry.Endpoint is null && transport is IEventRouteTransport routes && !_routes.ContainsKey(entry.Contract))
                    {
                        await routes.EnsureEventRouteAsync(entry.Contract, cancellationToken);
                        _routes[entry.Contract] = true;   // idempotent on the transport, but not worth its shared publish lock on every row
                    }
                    var body = System.Text.Encoding.UTF8.GetBytes(entry.Body);
                    await transport.PublishAsync(new OutboundTransportMessage(entry.Contract, body, entry.Headers, entry.Endpoint), cancellationToken);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Shutting down mid-publish: the outcome is unknown, so the attempt stays counted and the next claim publishes it again.
                    await ReleaseQuietlyAsync(entry, attempted: true);
                    if (entry.OrderingKey is not null) blockedKeys.Add(entry.OrderingKey);
                    continue;
                }
                catch (Exception ex)
                {
                    await RecordFailureAsync(entry, ex);
                    if (entry.OrderingKey is not null) blockedKeys.Add(entry.OrderingKey);
                    continue;
                }

                bool recorded;
                try { recorded = await store.MarkSentAsync(entry, CancellationToken.None); }
                catch (Exception ex)
                {
                    logger.LogError(ex, "Outbox message {MessageId} ({Contract}) was published but could not be marked sent; it will be published again after its lease expires",
                        entry.MessageId, entry.Contract);
                    next++;   // this row's claim is left to expire; the rest of the batch is released below
                    throw;
                }
                OutboxTelemetry.Published.Add(1, Scope);
                Recorded(entry, recorded);
                logger.LogInformation("Outbox: published message {MessageId} ({Contract}) on attempt {Attempt}", entry.MessageId, entry.Contract, entry.Attempts);
            }
        }
        catch
        {
            // A store error mid-batch: do not leave the unprocessed rows (and their ordering keys) blocked for a whole lease.
            for (; next < rows.Count; next++) await ReleaseQuietlyAsync(rows[next], attempted: false);
            throw;
        }
        return true;
    }

    private KeyValuePair<string, object?> Scope => new("scope", store.Scope);

    /// <summary>Logs and counts a lost claim; returns whether this dispatcher still held the row (so its result counts).</summary>
    private bool Recorded(OutboxEntry entry, bool stillHeld)
    {
        if (!stillHeld)
        {
            OutboxTelemetry.ClaimsLost.Add(1, Scope);
            logger.LogWarning("Outbox message {MessageId} ({Contract}): the claim was lost before the result was recorded (the lease expired); another dispatcher may have published it too",
                entry.MessageId, entry.Contract);
        }
        return stillHeld;
    }

    private async Task RecordFailureAsync(OutboxEntry entry, Exception ex)
    {
        var error = $"{ex.GetType().Name}: {ex.Message}";
        if (store.RefundsNotSent && ex is TransportUnavailableException && PublishOutcomeClassifier.Classify(ex) == PublishOutcome.NotSent)
        {
            // Nothing left this process (the broker is unreachable): not charged against MaxAttempts, so an outage never poisons committed messages. Only that outcome:
            // a missing destination or a contract failure is a permanent cause and keeps counting toward poison.
            var wait = TimeSpan.FromMilliseconds(_schedule.DelayMs(entry.Attempts));
            if (Recorded(entry, await store.MarkNotSentAsync(entry, wait, options.RetryInitialDelay, options.RetryMaxDelay, error, CancellationToken.None))) OutboxTelemetry.Retried.Add(1, Scope);
            logger.LogWarning(ex, "Outbox message {MessageId} ({Contract}) was not sent on attempt {Attempt} ({Reason}); retrying, the attempt is not charged",
                entry.MessageId, entry.Contract, entry.Attempts, ex.GetType().Name);
            return;
        }
        if (entry.Attempts >= options.MaxAttempts)
        {
            if (Recorded(entry, await store.MarkFailedAsync(entry, error, CancellationToken.None))) OutboxTelemetry.Poisoned.Add(1, Scope);
            logger.LogError(ex, "Outbox message {MessageId} ({Contract}) is poison after {Attempts} attempts", entry.MessageId, entry.Contract, entry.Attempts);
            return;
        }
        var delay = TimeSpan.FromMilliseconds(_schedule.DelayMs(entry.Attempts));
        if (Recorded(entry, await store.MarkRetryAsync(entry, delay, error, CancellationToken.None))) OutboxTelemetry.Retried.Add(1, Scope);
        logger.LogWarning(ex, "Outbox message {MessageId} ({Contract}) failed on attempt {Attempt} of {Max}; retrying in {Delay}",
            entry.MessageId, entry.Contract, entry.Attempts, options.MaxAttempts, delay);
    }

    private async Task ReleaseQuietlyAsync(OutboxEntry entry, bool attempted)
    {
        try { await store.ReleaseAsync(entry, attempted, CancellationToken.None); }
        catch (Exception ex) { logger.LogWarning(ex, "Could not release outbox message {MessageId}; its lease will expire", entry.MessageId); }
    }
}
