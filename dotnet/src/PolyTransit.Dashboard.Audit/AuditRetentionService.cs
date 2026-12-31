using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Dashboard.Audit;

/// <summary>
/// Removes audit records older than the retention period and records the run itself (action <c>retention-purge</c>, with the number removed). The run is audited like any action:
/// intent first, so a run that cannot be recorded does not delete anything.
/// </summary>
public sealed class AuditRetentionRunner(IAuditTrail trail, IAuditRetention retention, TimeSpan period, TimeProvider clock)
{
    public static readonly AuditActor System = new("system:audit-retention", "Audit retention job", ["system"]);

    /// <summary>One run. Returns the number of records removed.</summary>
    public async Task<int> RunOnceAsync(CancellationToken ct)
    {
        var intent = new AuditIntent(System, AuditActions.RetentionPurge, null, null, null, [], "retention-" + Guid.NewGuid().ToString("N"));
        var action = await trail.BeginAsync(intent, ct);
        int removed;
        try
        {
            removed = await retention.PurgeStartedBeforeAsync(clock.GetUtcNow() - period, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await action.CompleteAsync(new AuditCompletion(AuditResults.Failed, Detail: "The purge failed (" + ex.GetType().Name + ")."), CancellationToken.None);
            throw;
        }
        await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted, Detail: $"removed {removed} record(s) older than {period.TotalDays:0.##} day(s)"), CancellationToken.None);
        return removed;
    }
}

public sealed class AuditRetentionService(AuditRetentionRunner runner, TimeSpan interval, ILogger<AuditRetentionService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // The first run follows start-up soon, so a host that restarts more often than the interval still purges.
        var delay = TimeSpan.FromSeconds(Math.Min(30, interval.TotalSeconds));
        while (!stoppingToken.IsCancellationRequested)
        {
            try { await Task.Delay(delay, stoppingToken); }
            catch (OperationCanceledException) { return; }
            try { await runner.RunOnceAsync(stoppingToken); }
            catch (OperationCanceledException) { return; }
            catch (Exception ex) { logger.LogError("The audit retention run failed ({Type}); it will be tried again.", ex.GetType().Name); }
            delay = interval;
        }
    }
}
