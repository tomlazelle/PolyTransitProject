using Hangfire;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Scheduling.Hangfire;

/// <summary>
/// The one Hangfire job PolyTransit creates: a stable method whose only argument is the schedule id. The frozen message is read from PolyTransit's
/// record and published through the ordinary dispatch handoff (broker confirm), then the record is marked dispatched. Hangfire's automatic retry
/// re-runs it after a failure; a re-run after a crash between the confirm and the mark publishes the same message id again (at-least-once).
/// </summary>
public sealed class HangfireDispatchJob(
    HangfireScheduleStore store, IScheduledMessageDispatcher dispatcher, ILogger<HangfireDispatchJob> logger, TimeProvider? timeProvider = null)
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    // Retries back off from 1 s to 1 h; a message that cannot be dispatched after 10 attempts ends in Hangfire's Failed state, kept for diagnosis.
    [AutomaticRetry(Attempts = 10, DelaysInSeconds = [1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600], OnAttemptsExceeded = AttemptsExceededAction.Fail)]
    public async Task RunAsync(string scheduleId, CancellationToken cancellationToken)
    {
        var id = new ScheduleId(scheduleId);
        var submission = store.LoadSubmission(id, out var state)
            ?? throw new InvalidOperationException($"Schedule {id} has no PolyTransit record (expired or deleted); it cannot be dispatched.");
        if (state is "cancelled" or "dispatched")
        {
            logger.LogInformation("Schedule {ScheduleId} is {State}; nothing to dispatch", id, state);   // a cancel that lost the race, or a re-run after success
            return;
        }

        // Never before the due time, whatever the Hangfire server's clock or index rounding did: wait out a small gap, retry for a large one.
        var early = submission.DueAtUtc - _time.GetUtcNow();
        if (early > TimeSpan.FromSeconds(5))
            throw new InvalidOperationException($"Schedule {id} started {early.TotalSeconds:F1}s before its due time (clock difference?); it will be retried.");
        if (early > TimeSpan.Zero) await Task.Delay(early, _time, cancellationToken);

        await dispatcher.DispatchAsync(submission, cancellationToken);
        await RecordDispatchedAsync(id, cancellationToken);
    }

    /// <summary>
    /// The message is already out, so a storage hiccup recording that must not fail the job (Hangfire would retry it and publish a duplicate). Storages that
    /// use serializable transactions (PostgreSQL) do abort writes under concurrency; retry briefly, then carry on: the schedule still reads as dispatched
    /// from Hangfire's own job state, and only a crash of Hangfire's bookkeeping after this point can cause a re-run (at-least-once).
    /// </summary>
    private async Task RecordDispatchedAsync(ScheduleId id, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try { store.MarkDispatched(id); return; }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                if (attempt >= 6)
                {
                    logger.LogWarning(ex, "Schedule {ScheduleId} was dispatched but PolyTransit's record could not be updated; Hangfire's job state still shows it as dispatched", id);
                    return;
                }
                await Task.Delay(TimeSpan.FromMilliseconds(100 * attempt + Random.Shared.Next(0, 100)), _time, cancellationToken);
            }
        }
    }
}
