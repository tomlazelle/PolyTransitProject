using Microsoft.Extensions.Logging;
using PolyTransit.Transport;

namespace PolyTransit.Scheduling.Postgres;

/// <summary>
/// One claim-dispatch-record round (docs/adr/009-native-postgres-scheduler.md), separate from the polling loop so it can be driven directly.
/// The broker confirm (the dispatcher returning) is the success signal; every attempt publishes the stored message id.
/// At-least-once: a crash between the confirm and the "dispatched" mark dispatches the schedule again after its lease expires.
/// </summary>
public sealed class ScheduleDispatchRound(
    PostgresScheduleStore store, IScheduledMessageDispatcher dispatcher, NativeSchedulerOptions options, ILogger<ScheduleDispatchRound> logger)
{
    private readonly RetrySchedule _schedule = Build(options);

    private static RetrySchedule Build(NativeSchedulerOptions options)
    {
        options.Validate();
        return new(options.MaxAttempts, options.RetryInitialDelay, options.RetryMaxDelay, options.RetryBackoffFactor, jitter: false);
    }

    /// <summary>One round. True when it handled any schedules (the next round should start at once).</summary>
    public async Task<bool> RunOnceAsync(CancellationToken cancellationToken)
    {
        var exhausted = await store.FailExhaustedAsync(options.MaxAttempts, cancellationToken);
        if (exhausted > 0) logger.LogError("{Count} schedule(s) failed after {Max} claims without a recorded result (crash loop)", exhausted, options.MaxAttempts);

        // Everything from the claim query on counts against the lease: past half of it, stop and hand the rest back rather than let another
        // worker claim schedules this one is still about to dispatch.
        var started = System.Diagnostics.Stopwatch.StartNew();
        var batch = await store.ClaimAsync(options.BatchSize, options.Lease, cancellationToken);
        if (batch.Count == 0) return exhausted > 0;
        var budget = options.Lease / 2;
        var next = 0;
        try
        {
            for (; next < batch.Count; next++)
            {
                var claim = batch[next];
                if (cancellationToken.IsCancellationRequested || started.Elapsed >= budget)
                {
                    await ReleaseQuietlyAsync(claim, attempted: false);
                    continue;
                }

                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeout.CancelAfter(budget - started.Elapsed);   // a hung broker must not outlive the claim: this dispatch ends inside the budget
                try
                {
                    await dispatcher.DispatchAsync(claim.Submission, timeout.Token);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Shutting down mid-dispatch: the outcome is unknown, so the attempt stays counted and the next claim dispatches again.
                    await ReleaseQuietlyAsync(claim, attempted: true);
                    continue;
                }
                catch (Exception ex)
                {
                    try { await RecordFailureAsync(claim, ex); }
                    catch (Exception recordEx)
                    {
                        // The database is unavailable: leave the claim to expire. The attempt stays counted, so a poison schedule still reaches Failed.
                        logger.LogError(recordEx, "Could not record the failure of schedule {ScheduleId}; its lease will expire", claim.Submission.Id);
                    }
                    continue;
                }

                bool recorded;
                try { recorded = await store.MarkDispatchedAsync(claim, CancellationToken.None); }
                catch (Exception ex)
                {
                    logger.LogError(ex, "Schedule {ScheduleId} was dispatched but could not be marked; it will be dispatched again after its lease expires", claim.Submission.Id);
                    next++;   // this claim is left to expire; the rest of the batch is released below
                    throw;
                }
                if (!recorded)
                    logger.LogWarning("Schedule {ScheduleId}: the claim was lost before the result was recorded (the lease expired); another worker may have dispatched it too", claim.Submission.Id);
                else
                    logger.LogInformation("Dispatched schedule {ScheduleId} ({Contract}) on attempt {Attempt}", claim.Submission.Id, claim.Submission.Contract, claim.Attempts);
            }
        }
        catch
        {
            for (; next < batch.Count; next++) await ReleaseQuietlyAsync(batch[next], attempted: false);
            throw;
        }
        return true;
    }

    private async Task RecordFailureAsync(ClaimedSchedule claim, Exception ex)
    {
        var error = $"{ex.GetType().Name}: {ex.Message}";
        if (claim.Attempts >= options.MaxAttempts)
        {
            await store.MarkFailedAsync(claim, error, CancellationToken.None);
            logger.LogError(ex, "Schedule {ScheduleId} ({Contract}) failed permanently after {Attempts} attempts", claim.Submission.Id, claim.Submission.Contract, claim.Attempts);
            return;
        }
        var delay = TimeSpan.FromMilliseconds(_schedule.DelayMs(claim.Attempts));
        await store.MarkRetryAsync(claim, delay, error, CancellationToken.None);
        logger.LogWarning(ex, "Schedule {ScheduleId} ({Contract}) failed on attempt {Attempt} of {Max}; retrying in {Delay}",
            claim.Submission.Id, claim.Submission.Contract, claim.Attempts, options.MaxAttempts, delay);
    }

    private async Task ReleaseQuietlyAsync(ClaimedSchedule claim, bool attempted)
    {
        try { await store.ReleaseAsync(claim, attempted, CancellationToken.None); }
        catch (Exception ex) { logger.LogWarning(ex, "Could not release schedule {ScheduleId}; its lease will expire", claim.Submission.Id); }
    }
}
