using System.Text.Json;
using MongoDB.Bson;
using MongoDB.Driver;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.MongoDb;

/// <summary>An unsupported MongoDB deployment or session: atomic participation in the caller's transaction cannot be assured. Never downgraded to a plain insert.</summary>
public sealed class MongoDbOutboxConfigurationException(string message) : InvalidOperationException(message);

/// <summary>
/// The outbox in MongoDB (docs/outbox.md, ADR 014). Messages are documents in <c>polytransit_outbox</c>, written with the caller's
/// <see cref="IClientSessionHandle"/> so they commit with the business writes (multi-document transactions: a replica set or sharded cluster is required and verified).
/// All times are UTC and come from the server clock (<c>$$NOW</c>) for leases, retries and retention. Dispatchers claim one row at a time with an atomic
/// <c>findOneAndUpdate</c>, so any number can run. Ordering keys use a per-key state document (see <see cref="InsertAsync"/>).
/// </summary>
public sealed class MongoDbOutboxStore : IOutboxStore
{
    public const string CollectionName = "polytransit_outbox";
    public const string KeyStateCollectionName = "polytransit_outbox_keys";

    private readonly IMongoClient _client;
    private readonly string _database;
    private readonly bool _createSchema;
    private readonly SemaphoreSlim _initLock = new(1, 1);
    private volatile bool _ready;

    public MongoDbOutboxStore(IMongoClient client, string database, bool createSchema = true, string scope = OutboxScopes.Default)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _database = string.IsNullOrWhiteSpace(database) ? throw new ArgumentException("The MongoDB database name is required.", nameof(database)) : database;
        _createSchema = createSchema;
        Scope = scope ?? throw new ArgumentNullException(nameof(scope));
    }

    public string Scope { get; }

    public string Database => _database;

    /// <summary>The cluster endpoints this store dispatches from; a session on a different deployment is refused.</summary>
    internal bool IsSameDeployment(IMongoClient other) =>
        ReferenceEquals(other, _client) || Endpoints(other).SetEquals(Endpoints(_client));

    private static HashSet<string> Endpoints(IMongoClient client) =>
        client.Settings.Servers.Select(s => $"{s.Host}:{s.Port}".ToLowerInvariant()).ToHashSet();

    private IMongoCollection<BsonDocument> Rows(IMongoClient? client = null) =>
        (client ?? _client).GetDatabase(_database).GetCollection<BsonDocument>(CollectionName);

    private IMongoCollection<BsonDocument> Keys(IMongoClient? client = null) =>
        (client ?? _client).GetDatabase(_database).GetCollection<BsonDocument>(KeyStateCollectionName);

    /// <summary>
    /// Verifies the deployment supports multi-document transactions (a replica set or a sharded cluster) and creates the collections and indexes unless
    /// <c>createSchema</c> is false. Throws <see cref="MongoDbOutboxConfigurationException"/> otherwise: a transactional outbox is never silently downgraded.
    /// </summary>
    public async Task EnsureReadyAsync(CancellationToken cancellationToken = default)
    {
        if (_ready) return;
        await _initLock.WaitAsync(cancellationToken);
        try
        {
            if (_ready) return;
            var hello = await _client.GetDatabase("admin").RunCommandAsync<BsonDocument>(new BsonDocument("hello", 1), cancellationToken: cancellationToken);
            var replicaSet = hello.Contains("setName");
            var sharded = hello.TryGetValue("msg", out var msg) && msg.AsString == "isdbgrid";
            if (!replicaSet && !sharded)
                throw new MongoDbOutboxConfigurationException(
                    "The MongoDB deployment is a standalone server, which does not support multi-document transactions, so the outbox could not commit with your business data. " +
                    "Run MongoDB as a replica set (a single-node replica set is enough for development: start mongod with --replSet and run rs.initiate()) or use a sharded cluster.");
            if (_createSchema)
            {
                var db = _client.GetDatabase(_database);
                var existing = await (await db.ListCollectionNamesAsync(cancellationToken: cancellationToken)).ToListAsync(cancellationToken);
                foreach (var name in new[] { CollectionName, KeyStateCollectionName })
                    if (!existing.Contains(name))
                        try { await db.CreateCollectionAsync(name, cancellationToken: cancellationToken); }
                        catch (MongoCommandException ex) when (ex.CodeName == "NamespaceExists") { }
                var rows = Rows();
                await rows.Indexes.CreateManyAsync(
                [
                    new CreateIndexModel<BsonDocument>(Builders<BsonDocument>.IndexKeys.Ascending("owner").Ascending("state").Ascending("createdAt").Ascending("_id"), new CreateIndexOptions { Name = "polytransit_outbox_due_idx" }),
                    new CreateIndexModel<BsonDocument>(Builders<BsonDocument>.IndexKeys.Ascending("owner").Ascending("orderingKey").Ascending("keySeq"), new CreateIndexOptions<BsonDocument> { Name = "polytransit_outbox_key_idx", PartialFilterExpression = new BsonDocumentFilterDefinition<BsonDocument>(new BsonDocument("orderingKey", new BsonDocument("$type", "string"))) }),
                    new CreateIndexModel<BsonDocument>(Builders<BsonDocument>.IndexKeys.Ascending("owner").Ascending("state").Ascending("sentAt"), new CreateIndexOptions { Name = "polytransit_outbox_sent_idx" }),
                ], cancellationToken);
            }
            _ready = true;
        }
        finally { _initLock.Release(); }
    }

    /// <summary>
    /// Writes the message with <paramref name="session"/>, which must be inside a transaction (<c>session.StartTransaction()</c>) so the row
    /// commits with your business writes. For an ordering key the key's state document is incremented in the same transaction: two transactions writing the same key
    /// conflict (MongoDB's <c>WriteConflict</c>, a <c>TransientTransactionError</c>) instead of waiting, so use the driver's <c>WithTransactionAsync</c> retry as
    /// MongoDB recommends. Commit order therefore equals key order.
    /// </summary>
    public async Task InsertAsync(IClientSessionHandle session, NewOutboxEntry entry, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);   // verified on its own connection: never inside the caller's transaction
        if (!session.IsInTransaction)
            throw new MongoDbOutboxConfigurationException("The session has no active transaction. Call session.StartTransaction() (or use WithTransactionAsync) before enqueueing, otherwise the message would not commit with your data.");
        var client = session.Client;
        var doc = new BsonDocument
        {
            { "_id", entry.MessageId.ToString("D") },
            { "owner", Scope },
            { "contract", entry.Contract },
            { "endpoint", entry.Endpoint is null ? BsonNull.Value : entry.Endpoint },
            { "orderingKey", entry.OrderingKey is null ? BsonNull.Value : entry.OrderingKey },
            { "headers", new BsonDocument(entry.Headers.ToDictionary(h => h.Key, h => (BsonValue)h.Value)) },
            { "body", entry.Body },
            { "state", "pending" },
            { "attempts", 0 },
            { "nextAttemptAt", new BsonDateTime(0) },   // due at once: no dependence on the writer's clock
            { "leaseUntil", BsonNull.Value },
            { "claimToken", BsonNull.Value },
            { "createdAt", new BsonDateTime(DateTime.UtcNow) },
        };
        if (entry.OrderingKey is not null)
        {
            var state = await Keys(client).FindOneAndUpdateAsync(session,
                Builders<BsonDocument>.Filter.Eq("_id", KeyStateId(entry.OrderingKey)),
                Builders<BsonDocument>.Update.Inc("pending", 1).Inc("last", 1L),
                new FindOneAndUpdateOptions<BsonDocument> { IsUpsert = true, ReturnDocument = ReturnDocument.After }, cancellationToken);
            doc["keySeq"] = state["last"].ToInt64();
            doc["isHead"] = state["pending"].ToInt32() == 1;   // first non-sent row of the key
        }
        await Rows(client).InsertOneAsync(session, doc, cancellationToken: cancellationToken);
    }

    private string KeyStateId(string orderingKey) => Scope + "\u0001" + orderingKey;

    public async Task<IReadOnlyList<OutboxEntry>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        var token = Guid.NewGuid().ToString("N");
        var rows = new List<OutboxEntry>();
        // Due, unleased rows oldest first; a keyed row is claimable only while it is the head of its key (the first non-sent row, so an earlier row that is
        // pending, in flight or poison holds it back). Each claim is one atomic findOneAndUpdate, so concurrent dispatchers never take the same row.
        var filter = new BsonDocument
        {
            { "owner", Scope }, { "state", "pending" },
            { "$expr", new BsonDocument("$and", new BsonArray
                {
                    new BsonDocument("$lte", new BsonArray { "$nextAttemptAt", "$$NOW" }),
                    new BsonDocument("$or", new BsonArray { new BsonDocument("$eq", new BsonArray { "$leaseUntil", BsonNull.Value }), new BsonDocument("$lt", new BsonArray { "$leaseUntil", "$$NOW" }) }),
                }) },
            { "$or", new BsonArray { new BsonDocument("orderingKey", BsonNull.Value), new BsonDocument("isHead", true) } },
        };
        var update = Pipeline(new BsonDocument("$set", new BsonDocument
        {
            { "leaseUntil", DateAdd("$$NOW", Milliseconds(lease)) },
            { "claimToken", token },
            { "attempts", new BsonDocument("$add", new BsonArray { "$attempts", 1 }) },
        }));
        var options = new FindOneAndUpdateOptions<BsonDocument> { Sort = Builders<BsonDocument>.Sort.Ascending("createdAt").Ascending("_id"), ReturnDocument = ReturnDocument.After };
        while (rows.Count < batchSize)
        {
            // A row this call already claimed is never taken again, even if a stalled call outlives a short lease.
            var pass = filter.DeepClone().AsBsonDocument;
            if (rows.Count > 0) pass["_id"] = new BsonDocument("$nin", new BsonArray(rows.Select(r => r.MessageId.ToString("D"))));
            var doc = await Rows().FindOneAndUpdateAsync(new BsonDocumentFilterDefinition<BsonDocument>(pass), update, options, cancellationToken);
            if (doc is null) break;
            var headers = doc["headers"].AsBsonDocument.ToDictionary(e => e.Name, e => e.Value.AsString);
            rows.Add(new OutboxEntry(
                Seq: new DateTimeOffset(doc["createdAt"].ToUniversalTime()).ToUnixTimeMilliseconds(),
                MessageId: Guid.Parse(doc["_id"].AsString), Contract: doc["contract"].AsString,
                Endpoint: doc["endpoint"].IsBsonNull ? null : doc["endpoint"].AsString,
                OrderingKey: doc["orderingKey"].IsBsonNull ? null : doc["orderingKey"].AsString,
                Headers: headers, Body: doc["body"].AsString, Attempts: doc["attempts"].ToInt32(), ClaimToken: token));
        }
        return rows;
    }

    private FilterDefinition<BsonDocument> Claimed(OutboxEntry entry) => new BsonDocument { { "_id", entry.MessageId.ToString("D") }, { "claimToken", entry.ClaimToken }, { "owner", Scope } };

    public async Task<bool> MarkSentAsync(OutboxEntry entry, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        var set = new BsonDocument { { "state", "sent" }, { "sentAt", "$$NOW" }, { "leaseUntil", BsonNull.Value }, { "claimToken", BsonNull.Value }, { "lastError", BsonNull.Value } };
        if (entry.OrderingKey is null)
            return (await Rows().UpdateOneAsync(Claimed(entry), Pipeline(new BsonDocument("$set", set)), cancellationToken: cancellationToken)).ModifiedCount > 0;
        // A keyed row leaves the key: record it and hand the head to the next row in one transaction.
        return await InTransactionAsync(async (session, ct) =>
        {
            var done = (await Rows().UpdateOneAsync(session, Claimed(entry), Pipeline(new BsonDocument("$set", set)), cancellationToken: ct)).ModifiedCount > 0;
            if (!done) return false;
            await Keys().UpdateOneAsync(session, Builders<BsonDocument>.Filter.Eq("_id", KeyStateId(entry.OrderingKey)), Builders<BsonDocument>.Update.Inc("pending", -1), cancellationToken: ct);
            await DropIdleKeyAsync(session, entry.OrderingKey, ct);
            await PromoteNextAsync(session, entry.OrderingKey, ct);
            return true;
        }, cancellationToken);
    }

    public async Task<bool> MarkRetryAsync(OutboxEntry entry, TimeSpan delay, string error, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        return (await Rows().UpdateOneAsync(Claimed(entry), Pipeline(new BsonDocument("$set", new BsonDocument
        {
            { "nextAttemptAt", DateAdd("$$NOW", Milliseconds(delay)) }, { "leaseUntil", BsonNull.Value }, { "claimToken", BsonNull.Value }, { "lastError", new BsonDocument("$literal", Truncate(error)) },
        })), cancellationToken: cancellationToken)).ModifiedCount > 0;
    }

    public async Task<bool> MarkFailedAsync(OutboxEntry entry, string error, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        return (await Rows().UpdateOneAsync(Claimed(entry), Pipeline(new BsonDocument("$set", new BsonDocument
        {
            { "state", "failed" }, { "failedAt", "$$NOW" }, { "leaseUntil", BsonNull.Value }, { "claimToken", BsonNull.Value }, { "lastError", new BsonDocument("$literal", Truncate(error)) },
        })), cancellationToken: cancellationToken)).ModifiedCount > 0;   // stays counted in its key: poison blocks the key
    }

    public async Task<bool> ReleaseAsync(OutboxEntry entry, bool attempted, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        return (await Rows().UpdateOneAsync(Claimed(entry), Pipeline(new BsonDocument("$set", new BsonDocument
        {
            { "leaseUntil", BsonNull.Value }, { "claimToken", BsonNull.Value },
            { "attempts", new BsonDocument("$max", new BsonArray { 0, new BsonDocument("$subtract", new BsonArray { "$attempts", attempted ? 0 : 1 }) }) },
        })), cancellationToken: cancellationToken)).ModifiedCount > 0;
    }

    public async Task<int> PurgeSentAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        var filter = new BsonDocument
        {
            { "owner", Scope }, { "state", "sent" },
            { "$expr", new BsonDocument("$lt", new BsonArray { "$sentAt", new BsonDocument("$dateSubtract", new BsonDocument { { "startDate", "$$NOW" }, { "unit", "millisecond" }, { "amount", (long)Math.Max(0, retention.TotalMilliseconds) } }) }) },
        };
        return (int)(await Rows().DeleteManyAsync(new BsonDocumentFilterDefinition<BsonDocument>(filter), cancellationToken)).DeletedCount;
    }

    public async Task<bool> RequeueFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        var filter = new BsonDocument { { "_id", messageId.ToString("D") }, { "owner", Scope }, { "state", "failed" } };
        return (await Rows().UpdateOneAsync(filter, Pipeline(new BsonDocument("$set", new BsonDocument
        {
            { "state", "pending" }, { "attempts", 0 }, { "nextAttemptAt", "$$NOW" }, { "failedAt", BsonNull.Value }, { "lastError", BsonNull.Value },
        })), cancellationToken: cancellationToken)).ModifiedCount > 0;   // still the head of its key
    }

    public async Task<bool> DiscardFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureReadyAsync(cancellationToken);
        var filter = new BsonDocument { { "_id", messageId.ToString("D") }, { "owner", Scope }, { "state", "failed" } };
        return await InTransactionAsync(async (session, ct) =>
        {
            var removed = await Rows().FindOneAndDeleteAsync(session, filter, cancellationToken: ct);
            if (removed is null) return false;
            if (!removed["orderingKey"].IsBsonNull)
            {
                var key = removed["orderingKey"].AsString;
                await Keys().UpdateOneAsync(session, Builders<BsonDocument>.Filter.Eq("_id", KeyStateId(key)), Builders<BsonDocument>.Update.Inc("pending", -1), cancellationToken: ct);
            await DropIdleKeyAsync(session, key, ct);
                await PromoteNextAsync(session, key, ct);   // discarding poison unblocks its key
            }
            return true;
        }, cancellationToken);
    }

    /// <summary>Removes the key state once no non-sent row is left (a concurrent writer of the key conflicts with this delete and retries), so the keys collection never grows without bound.</summary>
    private async Task DropIdleKeyAsync(IClientSessionHandle session, string orderingKey, CancellationToken ct) =>
        await Keys().DeleteOneAsync(session, new BsonDocument { { "_id", KeyStateId(orderingKey) }, { "pending", new BsonDocument("$lte", 0) } }, cancellationToken: ct);

    /// <summary>The first non-sent row of the key becomes the head (the only one a dispatcher may claim).</summary>
    private async Task PromoteNextAsync(IClientSessionHandle session, string orderingKey, CancellationToken ct)
    {
        var next = new BsonDocument { { "owner", Scope }, { "orderingKey", orderingKey }, { "state", new BsonDocument("$ne", "sent") } };
        await Rows().FindOneAndUpdateAsync(session, new BsonDocumentFilterDefinition<BsonDocument>(next), Builders<BsonDocument>.Update.Set("isHead", true),
            new FindOneAndUpdateOptions<BsonDocument> { Sort = Builders<BsonDocument>.Sort.Ascending("keySeq") }, ct);
    }

    private async Task<T> InTransactionAsync<T>(Func<IClientSessionHandle, CancellationToken, Task<T>> work, CancellationToken cancellationToken)
    {
        using var session = await _client.StartSessionAsync(cancellationToken: cancellationToken);
        return await session.WithTransactionAsync(async (s, ct) => await work(s, ct), cancellationToken: cancellationToken);
    }

    private static PipelineUpdateDefinition<BsonDocument> Pipeline(params BsonDocument[] stages) =>
        new PipelineUpdateDefinition<BsonDocument>(new BsonDocumentStagePipelineDefinition<BsonDocument, BsonDocument>(stages));

    private static BsonDocument DateAdd(string start, long ms) =>
        new("$dateAdd", new BsonDocument { { "startDate", start }, { "unit", "millisecond" }, { "amount", ms } });

    private static long Milliseconds(TimeSpan span) => (long)Math.Max(0, span.TotalMilliseconds);

    private static string Truncate(string error) => error.Length <= 2000 ? error : error[..2000];
}
