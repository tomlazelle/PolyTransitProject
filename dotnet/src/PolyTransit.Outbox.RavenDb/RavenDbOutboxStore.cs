using System.Security.Cryptography;
using System.Text;
using PolyTransit.Outbox;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions;
using Raven.Client.Exceptions.Database;
using Raven.Client.Documents.Linq;

namespace PolyTransit.Outbox.RavenDb;

/// <summary>An unsupported RavenDB store or session: atomic participation in the caller's transaction cannot be assured. Never downgraded.</summary>
public sealed class RavenDbOutboxConfigurationException(string message) : InvalidOperationException(message);

/// <summary>The outbox message document (collection <c>PolyTransitOutbox</c>). All times are UTC.</summary>
public sealed class RavenOutboxDocument
{
    public string? Id { get; set; }
    public string Owner { get; set; } = "";
    public string MessageId { get; set; } = "";
    public string Contract { get; set; } = "";
    public string? Endpoint { get; set; }
    public string? OrderingKey { get; set; }
    public long KeySeq { get; set; }
    public bool IsHead { get; set; }
    public Dictionary<string, string> Headers { get; set; } = new();
    public string Body { get; set; } = "";
    public string State { get; set; } = "pending";
    public int Attempts { get; set; }
    public DateTime NextAttemptAt { get; set; }
    public DateTime? LeaseUntil { get; set; }
    public string? ClaimToken { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime? SentAt { get; set; }
    public DateTime? FailedAt { get; set; }
    public string? LastError { get; set; }
}

/// <summary>Per ordering key state (collection <c>PolyTransitOutboxKeys</c>): the ordered ids of its non-sent rows and the last key sequence. Writers of a key serialize on it.</summary>
public sealed class RavenOutboxKeyDocument
{
    public string? Id { get; set; }
    public string Owner { get; set; } = "";
    public string OrderingKey { get; set; } = "";
    /// <summary>Document ids of the key's non-sent rows (pending, in flight or poison) in commit order; the first is the head.</summary>
    public List<string> Rows { get; set; } = new();
    public long Last { get; set; }
}

/// <summary>The index the dispatcher queries (collection <c>PolyTransitOutbox</c>).</summary>
public sealed class RavenOutboxIndex : AbstractIndexCreationTask
{
    public const string Name = "PolyTransitOutbox/Dispatch";

    public override string IndexName => Name;

    public override IndexDefinition CreateIndexDefinition() => new()
    {
        Maps =
        {
            "from d in docs.PolyTransitOutbox select new { d.Owner, d.MessageId, d.State, d.CreatedAt, d.NextAttemptAt, d.LeaseUntil, d.OrderingKey, d.KeySeq, d.IsHead, d.SentAt }",
        },
        // Exact (case-sensitive) matching: keys "Order-1" and "order-1" are different keys, and so are their scopes' rows.
        Fields =
        {
            [nameof(RavenOutboxDocument.Owner)] = new IndexFieldOptions { Indexing = FieldIndexing.Exact },
            [nameof(RavenOutboxDocument.MessageId)] = new IndexFieldOptions { Indexing = FieldIndexing.Exact },
            [nameof(RavenOutboxDocument.OrderingKey)] = new IndexFieldOptions { Indexing = FieldIndexing.Exact },
        },
    };
}

/// <summary>
/// The outbox in RavenDB (docs/outbox.md, ADR 014). A message is a document written by the caller's <see cref="IAsyncDocumentSession"/>, so it commits with the
/// business documents of that session in one RavenDB transaction (<c>SaveChangesAsync</c>). All times are UTC; lease, retry and retention times use the clock of the
/// process that writes them (RavenDB has no server-clock expression for writes), so dispatchers should keep their clocks in sync. Claims use optimistic concurrency on the
/// document change vector: of two dispatchers racing for one row exactly one saves it.
/// </summary>
public sealed class RavenDbOutboxStore : IOutboxStore
{
    public const string CollectionName = "PolyTransitOutbox";
    public const string KeyCollectionName = "PolyTransitOutboxKeys";

    private readonly IDocumentStore _store;
    private readonly bool _createSchema;
    private readonly bool _clusterWide;
    private readonly SemaphoreSlim _initLock = new(1, 1);
    private volatile bool _ready;

    public RavenDbOutboxStore(IDocumentStore store, bool createSchema = true, string scope = OutboxScopes.Default, bool clusterWide = false)
    {
        _clusterWide = clusterWide;
        _store = store ?? throw new ArgumentNullException(nameof(store));
        if (string.IsNullOrWhiteSpace(store.Database))
            throw new RavenDbOutboxConfigurationException("The IDocumentStore has no default Database: the outbox needs the database that holds your business documents.");
        _createSchema = createSchema;
        Scope = scope ?? throw new ArgumentNullException(nameof(scope));
    }

    public string Scope { get; }

    public string Database => _store.Database;

    /// <summary>A session joins when it comes from a store for the same database on the same servers; any other session is refused (its writes would not commit with the outbox row).</summary>
    internal bool CanJoin(IAsyncDocumentSession session)
    {
        var other = session.Advanced.DocumentStore;
        var database = session.Advanced.SessionInfo.DatabaseName;
        if (!string.Equals(database, _store.Database, StringComparison.OrdinalIgnoreCase)) return false;
        return ReferenceEquals(other, _store) || other.Urls.Select(Normalize).Intersect(_store.Urls.Select(Normalize)).Any();
    }

    private static string Normalize(string url) => url.Trim().TrimEnd('/').ToLowerInvariant();

    /// <summary>Verifies the database exists and creates the index unless <c>createSchema</c> is false. Throws <see cref="RavenDbOutboxConfigurationException"/> when the database is missing.</summary>
    public async Task EnsureReadyAsync(CancellationToken cancellationToken = default)
    {
        if (_ready) return;
        await _initLock.WaitAsync(cancellationToken);
        try
        {
            if (_ready) return;
            try { await _store.Maintenance.SendAsync(new GetStatisticsOperation(), cancellationToken); }
            catch (DatabaseDoesNotExistException)
            {
                throw new RavenDbOutboxConfigurationException($"The RavenDB database '{_store.Database}' does not exist. Create it before starting; the outbox lives in the database that holds your business documents.");
            }
            if (_createSchema) await new RavenOutboxIndex().ExecuteAsync(_store, token: cancellationToken);
            _ready = true;
        }
        finally { _initLock.Release(); }
    }

    private string Id(Guid messageId) => $"{CollectionName}/{(Scope.Length == 0 ? "" : Scope + "/")}{messageId:D}";

    private string KeyId(string orderingKey) => $"{KeyCollectionName}/{(Scope.Length == 0 ? "" : Scope + "/")}{Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(orderingKey)))}";

    private static DateTime Utc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);

    private IAsyncDocumentSession Open() => _store.OpenAsyncSession(new SessionOptions { NoCaching = true, TransactionMode = _clusterWide ? TransactionMode.ClusterWide : TransactionMode.SingleNode });

    /// <summary>A session whose saves are checked against what it read: change vectors (single node) or atomic guards (cluster-wide).</summary>
    private IAsyncDocumentSession OpenChecked()
    {
        var session = Open();
        if (!_clusterWide) session.Advanced.OptimisticConcurrencyMode = OptimisticConcurrencyMode.Writes;
        return session;
    }

    /// <summary>
    /// Stages the message in the caller's session. For an ordering key it also updates the key's state document in the same session: two sessions that write the same key
    /// conflict at <c>SaveChangesAsync</c> (<see cref="ConcurrencyException"/>) instead of interleaving, so the application retries its unit of work. Commit order equals key order.
    /// </summary>
    public async Task StageAsync(IAsyncDocumentSession session, NewOutboxEntry entry, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        var singleNode = session.Advanced is not InMemoryDocumentSessionOperations { TransactionMode: TransactionMode.ClusterWide };
        var id = Id(entry.MessageId);
        var doc = new RavenOutboxDocument
        {
            Owner = Scope, MessageId = entry.MessageId.ToString("D"), Contract = entry.Contract, Endpoint = entry.Endpoint, OrderingKey = entry.OrderingKey,
            Headers = entry.Headers.ToDictionary(h => h.Key, h => h.Value), Body = entry.Body, State = "pending", Attempts = 0,
            NextAttemptAt = DateTime.UnixEpoch, CreatedAt = DateTime.UtcNow,
        };
        if (entry.OrderingKey is not null)
        {
            var keyId = KeyId(entry.OrderingKey);
            var key = await session.LoadAsync<RavenOutboxKeyDocument>(keyId, cancellationToken);
            if (key is null)
            {
                key = new RavenOutboxKeyDocument { Owner = Scope, OrderingKey = entry.OrderingKey };
                if (singleNode) await session.StoreAsync(key, "", keyId, cancellationToken); else await session.StoreAsync(key, keyId, cancellationToken);   // "" = must not exist yet
            }
            else if (singleNode && session.Advanced.GetChangeVectorFor(key) is { Length: > 0 } read)
                await session.StoreAsync(key, read, keyId, cancellationToken);   // loaded from the server: changed since -> conflict (a key staged earlier in this session keeps its "must not exist" check)
            key.Last++;
            key.Rows.Add(id);
            doc.KeySeq = key.Last;
            doc.IsHead = key.Rows.Count == 1;   // first non-sent row of the key
            session.Advanced.GetMetadataFor(key)["@collection"] = KeyCollectionName;
        }
        if (singleNode) await session.StoreAsync(doc, "", id, cancellationToken); else await session.StoreAsync(doc, id, cancellationToken);   // a duplicate message id conflicts at SaveChanges
        session.Advanced.GetMetadataFor(doc)["@collection"] = CollectionName;
    }

    private static async Task<List<RavenOutboxDocument>> QueryAsync(IAsyncDocumentSession session, Func<IQueryable<RavenOutboxDocument>, IQueryable<RavenOutboxDocument>> shape, CancellationToken ct)
    {
        try { return await shape(session.Query<RavenOutboxDocument>(RavenOutboxIndex.Name).Customize(c => c.WaitForNonStaleResults(TimeSpan.FromSeconds(5)))).ToListAsync(ct); }
        catch (TimeoutException) { return await shape(session.Query<RavenOutboxDocument>(RavenOutboxIndex.Name)).ToListAsync(ct); }   // constantly busy: act on what the index has, claims re-check the document
    }

    public async Task<IReadOnlyList<OutboxEntry>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        var now = DateTime.UtcNow;
        List<string> candidates;
        using (var query = Open())
        {
            var found = await QueryAsync(query, q => q
                .Where(d => d.Owner == Scope && d.State == "pending" && d.NextAttemptAt <= now && (d.LeaseUntil == null || d.LeaseUntil < now) && (d.OrderingKey == null || d.IsHead))
                .OrderBy(d => d.CreatedAt).Take(batchSize), cancellationToken);
            candidates = found.Select(d => d.Id!).ToList();
        }
        var token = Guid.NewGuid().ToString("N");
        var rows = new List<OutboxEntry>();
        foreach (var id in candidates)
        {
            using var session = OpenChecked();
            var doc = await session.LoadAsync<RavenOutboxDocument>(id, cancellationToken);
            var at = DateTime.UtcNow;
            // The index may lag: re-check the document itself, then save under optimistic concurrency so only one dispatcher wins the row.
            if (doc is null || doc.Owner != Scope || doc.State != "pending" || Utc(doc.NextAttemptAt) > at || (doc.LeaseUntil is { } held && Utc(held) >= at) || (doc.OrderingKey is not null && !doc.IsHead)) continue;
            doc.LeaseUntil = at + lease; doc.ClaimToken = token; doc.Attempts++;
            try { await session.SaveChangesAsync(cancellationToken); }
            catch (ConcurrencyException) { continue; }
            rows.Add(new OutboxEntry(
                Seq: new DateTimeOffset(Utc(doc.CreatedAt)).ToUnixTimeMilliseconds(), MessageId: Guid.Parse(doc.MessageId), Contract: doc.Contract, Endpoint: doc.Endpoint,
                OrderingKey: doc.OrderingKey, Headers: doc.Headers, Body: doc.Body, Attempts: doc.Attempts, ClaimToken: token));
        }
        return rows;
    }

    /// <summary>Loads the row only while this dispatcher still holds the claim.</summary>
    private async Task<RavenOutboxDocument?> HeldAsync(IAsyncDocumentSession session, OutboxEntry entry, CancellationToken ct)
    {
        var doc = await session.LoadAsync<RavenOutboxDocument>(Id(entry.MessageId), ct);
        return doc is not null && doc.Owner == Scope && doc.ClaimToken == entry.ClaimToken && doc.State == "pending" ? doc : null;
    }

    private const int KeyRetries = 8;

    public async Task<bool> MarkSentAsync(OutboxEntry entry, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        for (var attempt = 0; ; attempt++)
        {
            using var session = OpenChecked();
            var doc = await HeldAsync(session, entry, cancellationToken);
            if (doc is null) return false;
            doc.State = "sent"; doc.SentAt = DateTime.UtcNow; doc.LeaseUntil = null; doc.ClaimToken = null; doc.LastError = null;
            if (doc.OrderingKey is not null) await LeaveKeyAsync(session, doc, cancellationToken);
            try { await session.SaveChangesAsync(cancellationToken); return true; }
            catch (ConcurrencyException) when (attempt < KeyRetries) { }   // a writer of the same key (or a competing claim) changed a document: re-read; lost claims return false above
            catch (ConcurrencyException) { return false; }
        }
    }

    /// <summary>A keyed row leaves the key: drop it from the key's ordered list and hand the head to the next row (or delete the key state when none is left), in the same session. No index is involved.</summary>
    private async Task LeaveKeyAsync(IAsyncDocumentSession session, RavenOutboxDocument leaving, CancellationToken ct)
    {
        var key = await session.LoadAsync<RavenOutboxKeyDocument>(KeyId(leaving.OrderingKey!), ct);
        if (key is null) return;
        key.Rows.Remove(leaving.Id!);
        if (key.Rows.Count == 0) { session.Delete(key); return; }   // a concurrent writer of this key then conflicts and retries
        var next = await session.LoadAsync<RavenOutboxDocument>(key.Rows[0], ct);
        if (next is not null) next.IsHead = true;
    }

    private async Task<bool> UpdateHeldAsync(OutboxEntry entry, Action<RavenOutboxDocument> change, CancellationToken ct)
    {
        await EnsureReadyAsync(ct);
        using var session = OpenChecked();
        var doc = await HeldAsync(session, entry, ct);
        if (doc is null) return false;
        change(doc);
        try { await session.SaveChangesAsync(ct); return true; }
        catch (ConcurrencyException) { return false; }
    }

    private static string Truncate(string error) => error.Length <= 2000 ? error : error[..2000];

    public Task<bool> MarkRetryAsync(OutboxEntry entry, TimeSpan delay, string error, CancellationToken cancellationToken) =>
        UpdateHeldAsync(entry, d => { d.NextAttemptAt = DateTime.UtcNow + delay; d.LeaseUntil = null; d.ClaimToken = null; d.LastError = Truncate(error); }, cancellationToken);

    public Task<bool> MarkFailedAsync(OutboxEntry entry, string error, CancellationToken cancellationToken) =>
        UpdateHeldAsync(entry, d => { d.State = "failed"; d.FailedAt = DateTime.UtcNow; d.LeaseUntil = null; d.ClaimToken = null; d.LastError = Truncate(error); }, cancellationToken);   // stays counted in its key: poison blocks the key

    public Task<bool> ReleaseAsync(OutboxEntry entry, bool attempted, CancellationToken cancellationToken) =>
        UpdateHeldAsync(entry, d => { d.LeaseUntil = null; d.ClaimToken = null; d.Attempts = Math.Max(0, d.Attempts - (attempted ? 0 : 1)); }, cancellationToken);

    public async Task<int> PurgeSentAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        var cutoff = DateTime.UtcNow - retention;
        var deleted = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        while (true)
        {
            using var session = Open();
            var page = (await QueryAsync(session, q => q.Where(d => d.Owner == Scope && d.State == "sent" && d.SentAt < cutoff).Take(500), cancellationToken))
                .Where(d => d.Owner == Scope && !deleted.Contains(d.Id!)).ToList();   // a lagging index may still list rows deleted a moment ago
            if (page.Count == 0) return deleted.Count;
            foreach (var d in page) { session.Delete(d.Id!); deleted.Add(d.Id!); }
            await session.SaveChangesAsync(cancellationToken);
        }
    }

    public async Task<bool> RequeueFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        using var session = OpenChecked();
        var doc = await session.LoadAsync<RavenOutboxDocument>(Id(messageId), cancellationToken);
        if (doc is null || doc.Owner != Scope || doc.State != "failed") return false;
        doc.State = "pending"; doc.Attempts = 0; doc.NextAttemptAt = DateTime.UtcNow; doc.FailedAt = null; doc.LastError = null;   // still the head of its key
        try { await session.SaveChangesAsync(cancellationToken); return true; }
        catch (ConcurrencyException) { return false; }
    }

    public async Task<bool> DiscardFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        for (var attempt = 0; ; attempt++)
        {
            using var session = OpenChecked();
            var doc = await session.LoadAsync<RavenOutboxDocument>(Id(messageId), cancellationToken);
            if (doc is null || doc.Owner != Scope || doc.State != "failed") return false;
            session.Delete(doc);
            if (doc.OrderingKey is not null) await LeaveKeyAsync(session, doc, cancellationToken);   // discarding poison unblocks its key
            try { await session.SaveChangesAsync(cancellationToken); return true; }
            catch (ConcurrencyException) when (attempt < KeyRetries) { }
            catch (ConcurrencyException) { return false; }
        }
    }
}
