using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Scheduling.Quartz;

/// <summary>Removes finished schedules (and their idempotency keys) once past <see cref="QuartzSchedulingOptions.Retention"/>.</summary>
public sealed class QuartzCleanupService(QuartzScheduleStore store, QuartzSchedulingOptions options, ILogger<QuartzCleanupService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (options.CleanupInterval <= TimeSpan.Zero) return;
        using var timer = new PeriodicTimer(options.CleanupInterval);
        do
        {
            try
            {
                var removed = await store.CleanupAsync(stoppingToken);
                if (removed > 0) logger.LogInformation("Removed {Count} finished schedules past retention", removed);
            }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Schedule cleanup failed; it will run again"); }
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }
}
