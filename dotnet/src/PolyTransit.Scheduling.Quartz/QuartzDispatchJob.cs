using Microsoft.Extensions.Logging;
using Quartz;

namespace PolyTransit.Scheduling.Quartz;

/// <summary>
/// The Quartz job that dispatches one schedule. It first claims the schedule by removing its own trigger (the compare-and-swap shared with cancel and
/// reschedule), publishes the frozen message through the dispatch handoff (broker confirm), then records the result.
/// <para>Failure: the error and attempt count are recorded and a new trigger is stored for a backed-off retry; after <c>MaxAttempts</c> the schedule is
/// <c>failed</c>. Recovery: <c>RequestRecovery</c> makes a surviving node re-run a job whose node died mid-dispatch; that execution has no trigger left to
/// claim, so it re-dispatches the same message id (at-least-once) unless the schedule already finished.</para>
/// </summary>
[DisallowConcurrentExecution]
public sealed class QuartzDispatchJob(
    QuartzScheduleStore store, IScheduledMessageDispatcher dispatcher, QuartzSchedulingOptions options, ILogger<QuartzDispatchJob> logger, TimeProvider? timeProvider = null)
    : IJob
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    public async ValueTask Execute(IJobExecutionContext context, CancellationToken cancellationToken)
    {
        var scheduler = context.Scheduler;
        var key = context.JobDetail.Key;
        var id = new ScheduleId(key.Name);

        if (await store.LoadForDispatchAsync(scheduler, key, cancellationToken) is not { } loaded) return;   // deleted
        var (submission, attempts) = loaded;
        var info = await store.GetStateAsync(scheduler, key, cancellationToken);
        if (info is "cancelled" or "dispatched" or "failed") return;

        var recovering = context.Recovering || context.RefireCount > 0;   // a node died mid-dispatch, or this job asked to be run again
        if (recovering)
        {
            // The trigger was consumed by the earlier claim. Dispatch again (same message id).
            logger.LogWarning("Recovering schedule {ScheduleId} after a node failure or interrupted run", id);
        }
        else if (!await store.TryClaimAsync(scheduler, context.Trigger.Key, cancellationToken))
        {
            return;   // cancelled or rescheduled between the firing and the claim: the trigger is gone, so this execution owns nothing
        }

        // From here the claim has consumed the only trigger, so every way out must leave one behind or record a final state. A message must never be
        // lost because the host stopped or the store hiccuped mid-run.
        var dispatched = false;
        try
        {
            // Never before the due time, whatever the clock difference between the Quartz node and the database: wait out a small gap, otherwise put it back.
            var early = submission.DueAtUtc - _time.GetUtcNow();
            if (!recovering && early > TimeSpan.FromSeconds(5))
            {
                await store.RescheduleAtAsync(scheduler, key, submission.DueAtUtc, CancellationToken.None);
                return;
            }
            if (early > TimeSpan.Zero) await Task.Delay(early, _time, cancellationToken);

            attempts++;
            await store.MarkClaimedAsync(scheduler, key, attempts, cancellationToken);
            try
            {
                await dispatcher.DispatchAsync(submission, cancellationToken);
                dispatched = true;
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                if (attempts >= options.MaxAttempts)
                {
                    logger.LogError(ex, "Schedule {ScheduleId} failed permanently after {Attempts} attempts", id, attempts);
                    await store.MarkFailedAsync(scheduler, key, ex.Message, CancellationToken.None);
                    return;
                }
                var delay = TimeSpan.FromTicks((long)Math.Min(
                    options.RetryMaxDelay.Ticks, options.RetryInitialDelay.Ticks * Math.Pow(options.RetryBackoffFactor, attempts - 1)));
                logger.LogWarning(ex, "Schedule {ScheduleId} dispatch attempt {Attempts} failed; retrying in {Delay}", id, attempts, delay);
                await store.ScheduleRetryAsync(scheduler, key, ex.Message, _time.GetUtcNow() + delay, CancellationToken.None);
                return;
            }
            await store.MarkDispatchedAsync(scheduler, key, CancellationToken.None);
        }
        catch (Exception ex) when (!dispatched)
        {
            // Shutdown, or the store failed around the dispatch: put a trigger back (it fires on any node once one is running) so the schedule is not
            // stranded. If even that fails, ask Quartz to run this job again immediately.
            logger.LogWarning(ex, "Schedule {ScheduleId} was interrupted before it was dispatched; restoring its trigger", id);
            try { await store.RescheduleAtAsync(scheduler, key, _time.GetUtcNow(), CancellationToken.None); }
            catch (Exception restore) { throw new JobExecutionException("Could not restore the trigger of an interrupted schedule.", new AggregateException(ex, restore)) { RefireImmediately = true }; }
        }
        catch (Exception ex)
        {
            // The message is out; only the bookkeeping failed. Do not republish. Status keeps reading Dispatching until the record is repaired.
            logger.LogError(ex, "Schedule {ScheduleId} was dispatched but its record could not be updated", id);
        }
    }
}
