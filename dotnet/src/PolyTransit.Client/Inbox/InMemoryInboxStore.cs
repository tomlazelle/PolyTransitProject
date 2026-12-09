using System.Collections.Concurrent;
using PolyTransit.Inbox;

namespace PolyTransit.Client.Inbox;

/// <summary>Development and test store: lives in this process only, so it does not survive a restart or span instances.</summary>
public sealed class InMemoryInboxStore(TimeProvider? time = null) : IInboxStore
{
    private sealed record Entry(bool Done, DateTimeOffset Until);

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly ConcurrentDictionary<(string, string), Entry> _entries = new();

    public Task<InboxBeginResult> TryBeginAsync(string consumer, string messageId, TimeSpan lease, CancellationToken cancellationToken)
    {
        var now = _time.GetUtcNow();
        var key = (consumer, messageId);
        var result = InboxBeginResult.Started;
        _entries.AddOrUpdate(key,
            _ => new Entry(false, now + lease),
            (_, existing) =>
            {
                if (existing.Done) { result = InboxBeginResult.Duplicate; return existing; }
                if (existing.Until > now) { result = InboxBeginResult.InProgress; return existing; }
                return new Entry(false, now + lease);   // lease expired: the previous worker is presumed dead
            });
        return Task.FromResult(result);
    }

    public Task CompleteAsync(string consumer, string messageId, CancellationToken cancellationToken)
    {
        _entries[(consumer, messageId)] = new Entry(true, _time.GetUtcNow());
        return Task.CompletedTask;
    }

    public Task AbandonAsync(string consumer, string messageId, CancellationToken cancellationToken)
    {
        if (_entries.TryGetValue((consumer, messageId), out var e) && !e.Done) _entries.TryRemove((consumer, messageId), out _);
        return Task.CompletedTask;
    }

    public Task<int> PurgeAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        var cutoff = _time.GetUtcNow() - retention;
        var removed = 0;
        foreach (var (key, e) in _entries)
            if (e.Done && e.Until < cutoff && _entries.TryRemove(key, out _)) removed++;
        return Task.FromResult(removed);
    }
}
