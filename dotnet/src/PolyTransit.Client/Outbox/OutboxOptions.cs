namespace PolyTransit.Client.Outbox;

/// <summary>How the outbox dispatcher claims, publishes and retries (docs/outbox.md).</summary>
public sealed class OutboxOptions
{
    /// <summary>Rows claimed per round. Bounded so one slow broker cannot hold an unbounded backlog under lease.</summary>
    public int BatchSize { get; set; } = 50;

    /// <summary>How long to wait before polling again after a round that found nothing.</summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>How long a claim is held. Keep it well above the broker confirm timeout: a publish that outlives its lease can be published twice.</summary>
    public TimeSpan Lease { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>Attempts (counting each claim) before a message becomes poison.</summary>
    public int MaxAttempts { get; set; } = 10;

    /// <summary>Delay before the first retry; each further retry multiplies it by <see cref="RetryBackoffFactor"/> up to <see cref="RetryMaxDelay"/>.</summary>
    public TimeSpan RetryInitialDelay { get; set; } = TimeSpan.FromSeconds(1);

    public TimeSpan RetryMaxDelay { get; set; } = TimeSpan.FromMinutes(5);

    public double RetryBackoffFactor { get; set; } = 2;

    /// <summary>How long sent rows are kept (for diagnostics and duplicate analysis) before the dispatcher deletes them.</summary>
    public TimeSpan Retention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>How often the dispatcher purges sent rows.</summary>
    public TimeSpan PurgeInterval { get; set; } = TimeSpan.FromHours(1);
}
