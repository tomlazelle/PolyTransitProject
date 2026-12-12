using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Scheduling;

namespace PolyTransit.Client.Scheduling;

/// <summary>Settings for <see cref="ScheduledBodySweeper"/>.</summary>
public sealed class BodySweeperOptions
{
    /// <summary>How often a sweep runs. Default 1 hour.</summary>
    public TimeSpan Interval { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// A body is only considered for removal once it is at least this old, so a schedule whose creation is still in flight is never mistaken for an orphan.
    /// Must comfortably exceed the longest time a create call can take. Default 1 hour.
    /// </summary>
    public TimeSpan MinAge { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// A body whose schedule the provider does not know is only removed after this longer age: "not found" can also mean the sweeper is pointed at a different
    /// scheduling database than the schedulers, so it is given time to be noticed. Default 1 day.
    /// </summary>
    public TimeSpan UnknownMinAge { get; set; } = TimeSpan.FromDays(1);

    internal void Validate()
    {
        if (Interval <= TimeSpan.Zero) throw new ArgumentException("BodySweeperOptions.Interval must be positive.");
        if (UnknownMinAge < MinAge) throw new ArgumentException("BodySweeperOptions.UnknownMinAge must not be shorter than MinAge.");
        if (MinAge < TimeSpan.Zero) throw new ArgumentException("BodySweeperOptions.MinAge must not be negative.");
    }
}

/// <summary>
/// Removes stored bodies that nothing will read again: the schedule was dispatched or cancelled, or no longer exists in the engine (retention purge, or a
/// create that never committed). Bodies of scheduled, dispatching and failed schedules are kept (a failed one until the engine purges it). Run it in one
/// process or several: removal is idempotent. It must use the same provider (the same scheduling database) and the same store as the schedulers: against
/// another database every schedule looks unknown, and their bodies are removed once they are older than <see cref="BodySweeperOptions.UnknownMinAge"/>.
/// </summary>
public sealed class ScheduledBodySweeper(
    IScheduledBodyStore store, IScheduleProvider provider, BodySweeperOptions options, ILogger<ScheduledBodySweeper> logger, TimeProvider? timeProvider = null) : BackgroundService
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(options.Interval, _time);
        do
        {
            try { await SweepOnceAsync(stoppingToken); }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { return; }
            catch (Exception ex) { logger.LogWarning(ex, "A scheduled-body sweep failed; it will run again in {Interval}", options.Interval); }
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }

    /// <summary>One pass over the store. Returns how many bodies were removed.</summary>
    public async Task<int> SweepOnceAsync(CancellationToken cancellationToken)
    {
        var now = _time.GetUtcNow();
        var cutoff = now - options.MinAge;
        var unknownCutoff = now - options.UnknownMinAge;
        int removed = 0, kept = 0;
        await foreach (var body in store.ListAsync(cancellationToken))
        {
            if (body.WrittenAtUtc > cutoff) { kept++; continue; }
            if (!ScheduledBodyKey.TryParse(body.Key, out var owner, out var id)) { kept++; continue; }   // not ours: never delete what we did not write
            ScheduleInfo? info;
            try { info = await provider.GetAsync(id, owner, cancellationToken); }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Could not look up schedule {ScheduleId}; its body is kept for now", id); kept++; continue; }
            var unneeded = info is null ? body.WrittenAtUtc <= unknownCutoff : info.Status is ScheduleStatus.Dispatched or ScheduleStatus.Cancelled;
            if (!unneeded) { kept++; continue; }
            try { await store.DeleteAsync(body.Key, cancellationToken); removed++; ScheduledBodyStoreTelemetry.Swept.Add(1, new KeyValuePair<string, object?>("store", store.Type)); }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Could not remove the stored body {Key}; the next sweep retries", body.Key); kept++; }
        }
        if (removed > 0) logger.LogInformation("Removed {Removed} scheduled bodies that are no longer needed ({Kept} kept)", removed, kept);
        return removed;
    }
}
