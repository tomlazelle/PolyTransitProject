namespace PolyTransit.Scheduling.Hangfire;

/// <summary>Settings for the Hangfire scheduling provider (docs/adr/010-hangfire-scheduling-provider.md).</summary>
public sealed class HangfireSchedulingOptions
{
    /// <summary>How long PolyTransit's record of a dispatched or cancelled schedule stays queryable before Hangfire's storage expires it.</summary>
    public TimeSpan Retention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>How long to wait for the per-idempotency-key lock that serializes concurrent creates.</summary>
    public TimeSpan LockTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Whether the Hangfire storage survives a restart, reported in the provider's capabilities. Null (default) detects Hangfire's in-memory storage by type
    /// name and assumes every other storage is durable; set it explicitly for a custom or non-persistent storage.
    /// </summary>
    public bool? StorageIsDurable { get; set; }

    public void Validate()
    {
        if (Retention < TimeSpan.Zero) throw new ArgumentException("HangfireSchedulingOptions.Retention must not be negative.");
        if (LockTimeout <= TimeSpan.Zero) throw new ArgumentException("HangfireSchedulingOptions.LockTimeout must be positive.");
    }
}
