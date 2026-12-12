namespace PolyTransit.Client.Outbox;

/// <summary>Which halves of the outbox a process runs (docs/outbox.md, ADR 014).</summary>
public enum OutboxMode
{
    /// <summary>Writes messages in the application's transactions <b>and</b> dispatches them (the default).</summary>
    Combined,

    /// <summary>Only writes: <c>IMessageOutbox</c> is available, no dispatcher runs. A separate dispatcher-only process delivers the messages.</summary>
    WriterOnly,

    /// <summary>Only dispatches: a worker that reads the application's outbox storage and publishes. It needs no message types of its own and offers no <c>IMessageOutbox</c>.</summary>
    DispatcherOnly,
}

/// <summary>How the outbox dispatcher claims, publishes and retries (docs/outbox.md).</summary>
public sealed class OutboxOptions
{
    /// <summary>Which halves run in this process. Run one <see cref="OutboxMode.DispatcherOnly"/> process (or several; claims never overlap) per outbox scope.</summary>
    public OutboxMode Mode { get; set; } = OutboxMode.Combined;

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

    /// <summary>Throws when a value cannot work (a zero MaxAttempts would poison every row before it is ever published).</summary>
    public void Validate()
    {
        if (!Enum.IsDefined(Mode)) throw new ArgumentException("OutboxOptions.Mode is not a valid OutboxMode.");
        if (BatchSize < 1) throw new ArgumentException("OutboxOptions.BatchSize must be at least 1.");
        if (MaxAttempts < 1) throw new ArgumentException("OutboxOptions.MaxAttempts must be at least 1 (it counts the first attempt).");
        if (Lease <= TimeSpan.Zero) throw new ArgumentException("OutboxOptions.Lease must be positive.");
        if (PollInterval < TimeSpan.Zero) throw new ArgumentException("OutboxOptions.PollInterval must not be negative.");
        if (RetryInitialDelay < TimeSpan.Zero || RetryMaxDelay < RetryInitialDelay) throw new ArgumentException("OutboxOptions retry delays are invalid (RetryMaxDelay must be at least RetryInitialDelay).");
        if (RetryBackoffFactor < 1) throw new ArgumentException("OutboxOptions.RetryBackoffFactor must be at least 1.");
        if (PurgeInterval <= TimeSpan.Zero || Retention < TimeSpan.Zero) throw new ArgumentException("OutboxOptions.PurgeInterval must be positive and Retention not negative.");
    }
}
