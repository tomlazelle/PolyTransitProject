namespace PolyTransit.Scheduling.Postgres;

/// <summary>How the native scheduler worker claims, dispatches and retries (docs/adr/009-native-postgres-scheduler.md).</summary>
public sealed class NativeSchedulerOptions
{
    /// <summary>Schedules claimed per round. Bounded so one slow broker cannot hold an unbounded backlog under lease.</summary>
    public int BatchSize { get; set; } = 50;

    /// <summary>How long to wait before polling again after a round that found nothing. This is also the dispatch latency bound after the due time.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>How long a claim is held. A dispatch gets at most half of it; keep it well above the broker confirm time.</summary>
    public TimeSpan Lease { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>Claims (each counts an attempt) before a schedule becomes <c>failed</c>. Also bounds crash loops.</summary>
    public int MaxAttempts { get; set; } = 10;

    public TimeSpan RetryInitialDelay { get; set; } = TimeSpan.FromSeconds(1);
    public TimeSpan RetryMaxDelay { get; set; } = TimeSpan.FromMinutes(5);
    public double RetryBackoffFactor { get; set; } = 2;

    /// <summary>How long dispatched and cancelled schedules are kept (status stays queryable) before the worker deletes them.</summary>
    public TimeSpan Retention { get; set; } = TimeSpan.FromDays(7);
    public TimeSpan PurgeInterval { get; set; } = TimeSpan.FromHours(1);

    public void Validate()
    {
        if (BatchSize < 1) throw new ArgumentException("NativeSchedulerOptions.BatchSize must be at least 1.");
        if (MaxAttempts < 1) throw new ArgumentException("NativeSchedulerOptions.MaxAttempts must be at least 1.");
        if (Lease <= TimeSpan.Zero) throw new ArgumentException("NativeSchedulerOptions.Lease must be positive.");
        if (PollInterval <= TimeSpan.Zero) throw new ArgumentException("NativeSchedulerOptions.PollInterval must be positive (an idle worker would spin on the database).");
        if (RetryInitialDelay < TimeSpan.Zero || RetryMaxDelay < RetryInitialDelay) throw new ArgumentException("NativeSchedulerOptions retry delays are invalid.");
        if (RetryBackoffFactor < 1) throw new ArgumentException("NativeSchedulerOptions.RetryBackoffFactor must be at least 1.");
        if (PurgeInterval <= TimeSpan.Zero || Retention < TimeSpan.Zero) throw new ArgumentException("NativeSchedulerOptions.PurgeInterval must be positive and Retention not negative.");
    }
}
