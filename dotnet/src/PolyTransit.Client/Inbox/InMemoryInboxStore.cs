using PolyTransit.Inbox;

namespace PolyTransit.Client.Inbox;

/// <summary>Development and test store: lives in this process only, so it does not survive a restart or span instances.</summary>
public sealed class InMemoryInboxStore(TimeProvider? time = null) : IInboxStore
{
    private sealed record Entry(bool Done, DateTimeOffset Until, string? Token);

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Dictionary<(string, string), Entry> _entries = [];
    private readonly object _lock = new();

    public Task<InboxClaim> TryBeginAsync(string consumer, string messageId, TimeSpan lease, CancellationToken cancellationToken)
    {
        var now = _time.GetUtcNow();
        lock (_lock)
        {
            if (_entries.TryGetValue((consumer, messageId), out var existing))
            {
                if (existing.Done) return Task.FromResult(new InboxClaim(InboxBeginResult.Duplicate));
                if (existing.Until > now) return Task.FromResult(new InboxClaim(InboxBeginResult.InProgress));
            }
            var token = Guid.NewGuid().ToString("N");
            _entries[(consumer, messageId)] = new Entry(false, now + lease, token);   // new, or the previous lease expired
            return Task.FromResult(new InboxClaim(InboxBeginResult.Started, token));
        }
    }

    public Task CompleteAsync(string consumer, string messageId, CancellationToken cancellationToken)
    {
        lock (_lock) _entries[(consumer, messageId)] = new Entry(true, _time.GetUtcNow(), null);
        return Task.CompletedTask;
    }

    public Task AbandonAsync(string consumer, string messageId, string token, CancellationToken cancellationToken)
    {
        lock (_lock)
            if (_entries.TryGetValue((consumer, messageId), out var e) && !e.Done && e.Token == token) _entries.Remove((consumer, messageId));
        return Task.CompletedTask;
    }

    public Task<int> PurgeAsync(TimeSpan retention, IReadOnlyCollection<string> consumers, CancellationToken cancellationToken)
    {
        var cutoff = _time.GetUtcNow() - retention;
        lock (_lock)
        {
            var old = _entries.Where(kv => kv.Value.Done && kv.Value.Until < cutoff && consumers.Contains(kv.Key.Item1)).Select(kv => kv.Key).ToList();
            foreach (var k in old) _entries.Remove(k);
            return Task.FromResult(old.Count);
        }
    }
}
