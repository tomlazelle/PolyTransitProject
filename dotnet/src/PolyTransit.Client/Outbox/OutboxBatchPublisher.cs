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
    private readonly RetrySchedule _schedule = new(
        Math.Max(1, options.MaxAttempts), options.RetryInitialDelay, options.RetryMaxDelay, options.RetryBackoffFactor, jitter: false);

    /// <summary>One claim-publish-record round. True when it handled any rows (the next round should start at once).</summary>
    public async Task<bool> DispatchOnceAsync(CancellationToken cancellationToken)
    {
        var batch = await store.ClaimAsync(options.BatchSize, options.Lease, cancellationToken);
        if (batch.Count == 0) return false;

        var blockedKeys = new HashSet<string>();   // a row that fails holds back the later rows of its key within this batch
        foreach (var entry in batch.OrderBy(e => e.Seq))
        {
            if (cancellationToken.IsCancellationRequested || (entry.OrderingKey is not null && blockedKeys.Contains(entry.OrderingKey)))
            {
                await ReleaseQuietlyAsync(entry);
                continue;
            }
            if (entry.Attempts > options.MaxAttempts)
            {
                // Claimed too often without ever recording a result: a crash loop. Do not publish it again.
                await store.MarkFailedAsync(entry, $"Claimed {entry.Attempts} times without a recorded result (more than {options.MaxAttempts}).", CancellationToken.None);
                logger.LogError("Outbox message {MessageId} ({Contract}) is poison after {Attempts} claims", entry.MessageId, entry.Contract, entry.Attempts);
                if (entry.OrderingKey is not null) blockedKeys.Add(entry.OrderingKey);
                continue;
            }

            try
            {
                var body = System.Text.Encoding.UTF8.GetBytes(entry.Body);
                await transport.PublishAsync(new OutboundTransportMessage(entry.Contract, body, entry.Headers, entry.Endpoint), cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await ReleaseQuietlyAsync(entry);   // shutting down mid-publish: the outcome is unknown, the row is published again by the next claim
                continue;
            }
            catch (Exception ex)
            {
                await RecordFailureAsync(entry, ex);
                if (entry.OrderingKey is not null) blockedKeys.Add(entry.OrderingKey);
                continue;
            }

            await store.MarkSentAsync(entry, CancellationToken.None);
            logger.LogInformation("Outbox: published message {MessageId} ({Contract}) on attempt {Attempt}", entry.MessageId, entry.Contract, entry.Attempts);
        }
        return true;
    }

    private async Task RecordFailureAsync(OutboxEntry entry, Exception ex)
    {
        var error = $"{ex.GetType().Name}: {ex.Message}";
        if (entry.Attempts >= options.MaxAttempts)
        {
            await store.MarkFailedAsync(entry, error, CancellationToken.None);
            logger.LogError(ex, "Outbox message {MessageId} ({Contract}) is poison after {Attempts} attempts", entry.MessageId, entry.Contract, entry.Attempts);
            return;
        }
        var delay = TimeSpan.FromMilliseconds(_schedule.DelayMs(entry.Attempts));
        await store.MarkRetryAsync(entry, delay, error, CancellationToken.None);
        logger.LogWarning(ex, "Outbox message {MessageId} ({Contract}) failed on attempt {Attempt} of {Max}; retrying in {Delay}",
            entry.MessageId, entry.Contract, entry.Attempts, options.MaxAttempts, delay);
    }

    private async Task ReleaseQuietlyAsync(OutboxEntry entry)
    {
        try { await store.ReleaseAsync(entry, CancellationToken.None); }
        catch (Exception ex) { logger.LogWarning(ex, "Could not release outbox message {MessageId}; its lease will expire", entry.MessageId); }
    }
}
