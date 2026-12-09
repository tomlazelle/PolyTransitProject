using PolyTransit.Inbox;

namespace PolyTransit.Client.Inbox;

/// <summary>Settings for the opt-in inbox (docs/idempotency.md).</summary>
public sealed class InboxOptions
{
    /// <summary>How long one worker may hold a message before another may take it over (covers a crash mid-handler). Set it above your longest handler. Default 5 minutes.</summary>
    public TimeSpan Lease { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>How long processed records are kept. A duplicate arriving after that runs the handler again. Default 7 days.</summary>
    public TimeSpan Retention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>How often expired records are purged (by whichever consumer gets there first). Default 1 hour.</summary>
    public TimeSpan PurgeInterval { get; set; } = TimeSpan.FromHours(1);
}

/// <summary>Shared by all consumers of one application: owns the store, the settings and the purge schedule.</summary>
public sealed class InboxGuard(IInboxStore store, InboxOptions options, TimeProvider? time = null)
{
    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private long _nextPurgeTicks;

    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> _consumers = new();

    public IInboxStore Store => store;

    /// <summary>Registers a consumer whose records this application is responsible for purging.</summary>
    public void Register(string consumer) => _consumers[consumer] = 1;
    public InboxOptions Options => options;

    /// <summary>Runs a purge if one is due. Never throws: housekeeping must not fail a message.</summary>
    public async Task PurgeIfDueAsync(CancellationToken cancellationToken)
    {
        var now = _time.GetUtcNow().UtcTicks;
        var due = Interlocked.Read(ref _nextPurgeTicks);
        if (now < due || Interlocked.CompareExchange(ref _nextPurgeTicks, now + options.PurgeInterval.Ticks, due) != due) return;
        try { await store.PurgeAsync(options.Retention, [.. _consumers.Keys], cancellationToken); }
        catch (Exception) when (!cancellationToken.IsCancellationRequested) { /* try again at the next interval */ }
    }
}
