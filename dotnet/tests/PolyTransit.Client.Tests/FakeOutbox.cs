using PolyTransit.Outbox;

namespace PolyTransit.Client.Tests;

/// <summary>The fake provider's transaction: rows written through it exist only after <see cref="Commit"/>.</summary>
public sealed class FakeOutboxTransaction
{
    internal List<NewOutboxEntry> Pending { get; } = [];

    public void Commit() => Committed?.Invoke(this);

    public void Rollback() => Pending.Clear();

    internal Action<FakeOutboxTransaction>? Committed { get; set; }
}

/// <summary>
/// A minimal in-memory storage provider (writer and store) used by unit tests, and the reference for what PT-716's conformance suite expects of a provider:
/// rows appear only on commit, claims are exclusive, scoped, and ordered per key (ADR 014).
/// </summary>
public sealed class FakeOutbox(string scope = OutboxScopes.Default) : IOutboxStore, IOutboxWriter
{
    private sealed class Row
    {
        public string Scope = ""; public required long Seq; public required NewOutboxEntry Entry; public OutboxState State = OutboxState.Pending;
        public int Attempts; public string? Claim;
    }

    // Shared between instances of different scopes, to model one database serving several applications.
    private readonly List<Row> _rows = [];
    private readonly object _gate = new();
    private long _seq;

    public string Scope { get; } = scope;

    public string Provider => "fake";

    public int Count(OutboxState state) { lock (Root._gate) return Root._rows.Count(r => r.Scope == Scope && r.State == state); }

    /// <summary>A view of the same storage for another application scope.</summary>
    public FakeOutbox ForScope(string other)
    {
        var view = new FakeOutbox(other);
        view.Share(this);
        return view;
    }

    private FakeOutbox? _root;

    private void Share(FakeOutbox root) => _root = root._root ?? root;

    private FakeOutbox Root => _root ?? this;

    public FakeOutboxTransaction Begin() => new() { Committed = Apply };

    private void Apply(FakeOutboxTransaction tx)
    {
        lock (Root._gate)
            foreach (var entry in tx.Pending)
                Root._rows.Add(new Row { Seq = ++Root._seq, Entry = entry, Scope = Scope });
        tx.Pending.Clear();
    }

    public bool CanJoin(object transaction) => transaction is FakeOutboxTransaction;

    public Task WriteAsync(object transaction, NewOutboxEntry entry, CancellationToken cancellationToken)
    {
        if (transaction is not FakeOutboxTransaction tx) throw new OutboxTransactionMismatchException(Provider, transaction?.GetType());
        tx.Pending.Add(entry);
        return Task.CompletedTask;
    }

    public Task<IReadOnlyList<OutboxEntry>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken cancellationToken)
    {
        lock (Root._gate)
        {
            var token = Guid.NewGuid().ToString("N");
            var claimed = new List<OutboxEntry>();
            foreach (var row in Root._rows.Where(r => r.Scope == Scope && r.State == OutboxState.Pending && r.Claim is null).OrderBy(r => r.Seq))
            {
                if (claimed.Count >= batchSize) break;
                var key = row.Entry.OrderingKey;
                if (key is not null && Root._rows.Any(p => p.Scope == Scope && p.Entry.OrderingKey == key && p.Seq < row.Seq && p.State != OutboxState.Sent)) continue;
                row.Claim = token;
                row.Attempts++;
                var e = row.Entry;
                claimed.Add(new OutboxEntry(row.Seq, e.MessageId, e.Contract, e.Endpoint, e.OrderingKey, e.Headers, e.Body, row.Attempts, token));
            }
            return Task.FromResult<IReadOnlyList<OutboxEntry>>(claimed);
        }
    }

    private Task<bool> Update(OutboxEntry entry, Action<Row> change)
    {
        lock (Root._gate)
        {
            var row = Root._rows.FirstOrDefault(r => r.Scope == Scope && r.Seq == entry.Seq && r.Claim == entry.ClaimToken);
            if (row is null) return Task.FromResult(false);
            change(row);
            return Task.FromResult(true);
        }
    }

    public Task<bool> MarkSentAsync(OutboxEntry entry, CancellationToken cancellationToken) => Update(entry, r => { r.State = OutboxState.Sent; r.Claim = null; });

    /// <summary>Makes the fake behave like a store that implements the not-sent rule (it records the retry like the default; only the publisher's choice of call changes).</summary>
    public bool RefundsNotSent { get; set; }

    public Task<bool> MarkRetryAsync(OutboxEntry entry, TimeSpan delay, string error, CancellationToken cancellationToken) => Update(entry, r => r.Claim = null);

    public Task<bool> MarkFailedAsync(OutboxEntry entry, string error, CancellationToken cancellationToken) => Update(entry, r => { r.State = OutboxState.Failed; r.Claim = null; });

    public Task<bool> ReleaseAsync(OutboxEntry entry, bool attempted, CancellationToken cancellationToken) => Update(entry, r => { r.Claim = null; if (!attempted) r.Attempts--; });

    public Task<int> PurgeSentAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        lock (Root._gate) return Task.FromResult(Root._rows.RemoveAll(r => r.Scope == Scope && r.State == OutboxState.Sent));
    }

    public Task<bool> RequeueFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        lock (Root._gate)
        {
            var row = Root._rows.FirstOrDefault(r => r.Scope == Scope && r.Entry.MessageId == messageId && r.State == OutboxState.Failed);
            if (row is null) return Task.FromResult(false);
            row.State = OutboxState.Pending; row.Attempts = 0;
            return Task.FromResult(true);
        }
    }

    public Task<bool> DiscardFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        lock (Root._gate) return Task.FromResult(Root._rows.RemoveAll(r => r.Scope == Scope && r.Entry.MessageId == messageId && r.State == OutboxState.Failed) > 0);
    }
}
