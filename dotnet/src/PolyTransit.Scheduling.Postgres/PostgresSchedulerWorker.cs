using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Runtime;

namespace PolyTransit.Scheduling.Postgres;

/// <summary>
/// Hosted worker that dispatches due schedules. Run it in one or more processes that have messaging configured; processes that only schedule do
/// not need it (<c>runWorker: false</c>). Any number of workers can run: claims use <c>FOR UPDATE SKIP LOCKED</c>.
/// </summary>
public sealed class PostgresSchedulerWorker(
    ScheduleDispatchRound round, PostgresScheduleStore store, MessagingRuntime runtime, NativeSchedulerOptions options,
    ILogger<PostgresSchedulerWorker> logger, TimeProvider? timeProvider = null) : BackgroundService
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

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
                    worked = await round.RunOnceAsync(stoppingToken);
                    if (_time.GetElapsedTime(lastPurge) >= options.PurgeInterval)
                    {
                        lastPurge = _time.GetTimestamp();
                        var purged = await store.PurgeAsync(options.Retention, stoppingToken);
                        if (purged > 0) logger.LogInformation("Scheduler: deleted {Count} finished schedule(s) older than {Retention}", purged, options.Retention);
                    }
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                logger.LogError(ex, "Scheduler dispatch round failed; will try again");   // the database is unavailable: keep the loop alive
            }

            if (!worked)
            {
                try { await Task.Delay(options.PollInterval, _time, stoppingToken); }
                catch (OperationCanceledException) { break; }
            }
        }
    }
}
