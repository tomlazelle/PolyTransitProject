namespace PolyTransit.Scheduling.Quartz;

/// <summary>Settings for the Quartz scheduling provider (docs/adr/011-quartz-scheduling-provider.md).</summary>
public sealed class QuartzSchedulingOptions
{
    /// <summary>Dispatch attempts (each claim counts) before a schedule becomes <c>failed</c>.</summary>
    public int MaxAttempts { get; set; } = 10;

    public TimeSpan RetryInitialDelay { get; set; } = TimeSpan.FromSeconds(1);
    public TimeSpan RetryMaxDelay { get; set; } = TimeSpan.FromMinutes(5);
    public double RetryBackoffFactor { get; set; } = 2;

    /// <summary>How long dispatched and cancelled schedules stay queryable before the cleanup removes them (and frees their idempotency key).</summary>
    public TimeSpan Retention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>How often the cleanup runs in this process. <see cref="TimeSpan.Zero"/> turns it off (run it in one process, or none).</summary>
    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);

    /// <summary>
    /// Whether the Quartz job store survives a restart, reported in the provider's capabilities. Null (default) assumes durable; set false for
    /// Quartz's in-memory RAMJobStore.
    /// </summary>
    public bool? StoreIsDurable { get; set; }

    public void Validate()
    {
        if (MaxAttempts < 1) throw new ArgumentException("QuartzSchedulingOptions.MaxAttempts must be at least 1.");
        if (RetryInitialDelay < TimeSpan.Zero || RetryMaxDelay < RetryInitialDelay) throw new ArgumentException("QuartzSchedulingOptions retry delays are invalid.");
        if (RetryBackoffFactor < 1) throw new ArgumentException("QuartzSchedulingOptions.RetryBackoffFactor must be at least 1.");
        if (Retention < TimeSpan.Zero || CleanupInterval < TimeSpan.Zero) throw new ArgumentException("QuartzSchedulingOptions.Retention and CleanupInterval must not be negative.");
    }
}
