using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Driver;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;
using PolyTransit.Outbox.Conformance;
using PolyTransit.Outbox.MongoDb;
using Testcontainers.MongoDb;

namespace PolyTransit.IntegrationTests;

/// <summary>A single-node MongoDB replica set: multi-document transactions need one.</summary>
public sealed class MongoDbFixture : IAsyncLifetime
{
    private readonly MongoDbContainer _container = new MongoDbBuilder("mongo:8.0").WithReplicaSet().Build();
    public string ConnectionString => _container.GetConnectionString();
    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();
}

[CollectionDefinition("mongodb")]
public sealed class MongoDbCollection : ICollectionFixture<MongoDbFixture>;

/// <summary>The outbox conformance suite (PT-716) against a real MongoDB replica set (PT-714).</summary>
[Collection("mongodb")]
public sealed class MongoDbOutboxConformanceTests(MongoDbFixture mongo) : OutboxProviderConformanceTests
{
    protected override async Task<IOutboxProviderHarness> CreateHarnessAsync()
    {
        var harness = new MongoDbHarness(mongo.ConnectionString);
        await harness.InitializeAsync();
        return harness;
    }

    internal sealed class MongoDbHarness(string connectionString) : IOutboxProviderHarness
    {
        private readonly string _database = "conf_" + Guid.NewGuid().ToString("N")[..12];
        private readonly IMongoClient _appClient = new MongoClient(connectionString);       // the application's client: where business sessions come from
        private readonly IMongoClient _outboxClient = new MongoClient(connectionString);    // the outbox's own client (a different instance, same deployment)

        public async Task InitializeAsync()
        {
            await new MongoDbOutboxStore(_outboxClient, _database).EnsureReadyAsync();
            await _appClient.GetDatabase(_database).CreateCollectionAsync("conformance_orders");   // collections exist before a transaction uses them
        }

        // The transaction belongs to the deployment, not to a database, so there is no "other database" a session could wrongly target.
        public bool OtherResourceUnsupported => true;

        public bool IsDuplicateRejection(Exception exception) => exception is MongoWriteException { WriteError.Category: ServerErrorCategory.DuplicateKey };

        public OutboxProviderSession OpenSession(string scope)
        {
            var store = new MongoDbOutboxStore(_outboxClient, _database, createSchema: false, scope);
            return new OutboxProviderSession(scope, store, new MongoDbOutboxWriter(store));
        }

        public async Task<IOutboxUnitOfWork> BeginAsync()
        {
            var session = await _appClient.StartSessionAsync();
            session.StartTransaction();
            return new UnitOfWork(session, _appClient.GetDatabase(_database).GetCollection<BsonDocument>("conformance_orders"));
        }

        public Task<IOutboxUnitOfWork?> BeginOtherResourceAsync() => Task.FromResult<IOutboxUnitOfWork?>(null);

        public async Task<bool> BusinessRowExistsAsync(Guid id) =>
            await _outboxClient.GetDatabase(_database).GetCollection<BsonDocument>("conformance_orders").Find(new BsonDocument("_id", id.ToString())).AnyAsync();

        private async Task<BsonDocument?> RowAsync(Guid id) =>
            await _outboxClient.GetDatabase(_database).GetCollection<BsonDocument>(MongoDbOutboxStore.CollectionName).Find(new BsonDocument("_id", id.ToString("D"))).FirstOrDefaultAsync();

        public async Task<OutboxState?> GetStateAsync(Guid messageId) => (await RowAsync(messageId))?["state"].AsString switch
        { "pending" => OutboxState.Pending, "sent" => OutboxState.Sent, "failed" => OutboxState.Failed, _ => null };

        public async Task<int?> GetAttemptsAsync(Guid messageId) => (await RowAsync(messageId))?["attempts"].ToInt32();

        public async ValueTask DisposeAsync() => await _appClient.DropDatabaseAsync(_database);

        private sealed class UnitOfWork(IClientSessionHandle session, IMongoCollection<BsonDocument> orders) : IOutboxUnitOfWork
        {
            public object Transaction => session;

            public Task AddBusinessRowAsync(Guid id) => orders.InsertOneAsync(session, new BsonDocument("_id", id.ToString()));

            public Task CommitAsync() => session.CommitTransactionAsync();

            public Task RollbackAsync() => session.AbortTransactionAsync();

            public ValueTask DisposeAsync()
            {
                session.Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}

/// <summary>MongoDB specifics the shared suite does not cover.</summary>
[Collection("mongodb")]
public class MongoDbOutboxSpecificTests(MongoDbFixture mongo)
{
    private static NewOutboxEntry Entry(string? key = null) { var id = Guid.NewGuid(); return new(id, "c", null, key, new Dictionary<string, string> { ["x"] = "y" }, "{}"); }

    [Fact]
    public async Task A_standalone_server_is_rejected_with_an_actionable_message_never_downgraded()
    {
        await using var standalone = new MongoDbBuilder("mongo:8.0").Build();   // a plain mongod: no replica set, so no multi-document transactions
        await standalone.StartAsync();
        var store = new MongoDbOutboxStore(new MongoClient(standalone.GetConnectionString()), "standalone_check");
        var ex = await Assert.ThrowsAsync<MongoDbOutboxConfigurationException>(() => store.EnsureReadyAsync());
        Assert.Contains("replica set", ex.Message);
        Assert.Contains("transactions", ex.Message);
    }

    [Fact]
    public async Task A_session_without_a_transaction_is_rejected_and_nothing_is_written()
    {
        var db = "tx_" + Guid.NewGuid().ToString("N")[..10];
        var client = new MongoClient(mongo.ConnectionString);
        try
        {
            var store = new MongoDbOutboxStore(client, db);
            var writer = new MongoDbOutboxWriter(store);
            using var session = await client.StartSessionAsync();   // no StartTransaction()
            var ex = await Assert.ThrowsAsync<MongoDbOutboxConfigurationException>(() => writer.WriteAsync(session, Entry(), default));
            Assert.Contains("StartTransaction", ex.Message);
            await Assert.ThrowsAsync<OutboxTransactionMismatchException>(() => writer.WriteAsync("not a session", Entry(), default));
            Assert.Equal(0, await client.GetDatabase(db).GetCollection<BsonDocument>(MongoDbOutboxStore.CollectionName).CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty));
        }
        finally { await client.DropDatabaseAsync(db); }
    }

    [Fact]
    public async Task A_session_from_a_different_deployment_is_refused()
    {
        var db = "dep_" + Guid.NewGuid().ToString("N")[..10];
        var client = new MongoClient(mongo.ConnectionString);
        var store = new MongoDbOutboxStore(client, db, createSchema: false);
        var writer = new MongoDbOutboxWriter(store);
        using var foreign = new MongoClient("mongodb://other-host.invalid:27017/?replicaSet=rs0").StartSession();
        foreign.StartTransaction();
        Assert.False(writer.CanJoin(foreign));
        await Assert.ThrowsAsync<OutboxTransactionMismatchException>(() => writer.WriteAsync(foreign, Entry(), default));
    }

    [Fact]
    public async Task Writers_of_one_ordering_key_conflict_instead_of_interleaving_and_the_loser_retries_in_order()
    {
        var db = "key_" + Guid.NewGuid().ToString("N")[..10];
        var client = new MongoClient(mongo.ConnectionString);
        try
        {
            var store = new MongoDbOutboxStore(client, db);
            await store.EnsureReadyAsync();
            var writer = new MongoDbOutboxWriter(store);
            using var s1 = await client.StartSessionAsync(); s1.StartTransaction();
            using var s2 = await client.StartSessionAsync(); s2.StartTransaction();
            var first = Entry("k"); var second = Entry("k");
            await writer.WriteAsync(s1, first, default);
            var conflict = await Assert.ThrowsAsync<MongoCommandException>(() => writer.WriteAsync(s2, second, default));   // WriteConflict while s1 is open
            Assert.Contains("TransientTransactionError", conflict.ErrorLabels);
            await s1.CommitTransactionAsync();
            await s2.AbortTransactionAsync();

            // The documented retry pattern (WithTransactionAsync) now succeeds, after the first.
            using var s3 = await client.StartSessionAsync();
            await s3.WithTransactionAsync(async (s, ct) => { await writer.WriteAsync(s, second, ct); return 0; });

            var claimed = Assert.Single(await store.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
            Assert.Equal(first.MessageId, claimed.MessageId);                       // head of the key
            Assert.True(await store.MarkSentAsync(claimed, default));               // promotes the second in the same transaction
            Assert.Equal(second.MessageId, Assert.Single(await store.ClaimAsync(10, TimeSpan.FromMinutes(1), default)).MessageId);
        }
        finally { await client.DropDatabaseAsync(db); }
    }

    [Fact]
    public async Task The_neutral_outbox_registers_with_an_existing_client_and_a_scope()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        var db = "reg_" + Guid.NewGuid().ToString("N")[..10];
        services.AddMessaging(o => { o.ApplicationName = "orders"; o.UseOutbox(b => b.UseMongoDb(new MongoClient(mongo.ConnectionString), db, scope: "orders"), x => x.Mode = OutboxMode.DispatcherOnly); });
        await using var sp = services.BuildServiceProvider();
        var store = sp.GetRequiredService<IOutboxStore>();
        Assert.Equal("orders", store.Scope);
        Assert.IsType<MongoDbOutboxStore>(store);
        await ((MongoDbOutboxStore)store).EnsureReadyAsync();
        await new MongoClient(mongo.ConnectionString).DropDatabaseAsync(db);
    }
}

/// <summary>The same business-level <see cref="IMessageOutbox"/> API through MongoDB, with a real broker (PT-714).</summary>
public class MongoDbOutboxEndToEndTests(TestRegistry registry, RabbitMqFixture rabbit, MongoDbFixture mongo)
    : IClassFixture<TestRegistry>, IClassFixture<RabbitMqFixture>, IClassFixture<MongoDbFixture>
{
    [Fact]
    public async Task A_committed_message_is_delivered_and_an_aborted_one_is_not_even_while_the_broker_is_down_for_a_while()
    {
        var db = "e2e_" + Guid.NewGuid().ToString("N")[..10];
        var appClient = new MongoClient(mongo.ConnectionString);
        await appClient.GetDatabase(db).CreateCollectionAsync("orders");
        try
        {
            await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<Sample.Contracts.OrderSubmitted, RecordingOrderConsumer>());
            await using var app = await TestApp.StartAsync(registry, rabbit, "app", o =>
            {
                o.AddPublisher<Sample.Contracts.OrderSubmitted>();
                o.UseOutbox(b => b.UseMongoDb(mongo.ConnectionString, db, scope: "orders"), x =>
                {
                    x.PollInterval = TimeSpan.FromMilliseconds(100); x.RetryInitialDelay = TimeSpan.FromMilliseconds(200); x.RetryMaxDelay = TimeSpan.FromSeconds(1); x.MaxAttempts = 100;
                });
            }, tune: r => r.ConfirmTimeout = TimeSpan.FromSeconds(2));
            var outbox = app.Services.GetRequiredService<IMessageOutbox>();

            async Task EnqueueAsync(Sample.Contracts.OrderSubmitted order, bool commit)
            {
                using var session = await appClient.StartSessionAsync();
                session.StartTransaction();
                await appClient.GetDatabase(db).GetCollection<BsonDocument>("orders").InsertOneAsync(session, new BsonDocument("_id", order.OrderId.ToString()));
                await outbox.EnqueueAsync(session, order, new OutboxEnqueueOptions { OrderingKey = "order-" + order.OrderId });
                if (commit) await session.CommitTransactionAsync(); else await session.AbortTransactionAsync();
            }

            var committed = new Sample.Contracts.OrderSubmitted(Guid.NewGuid(), 10m, DateTimeOffset.UtcNow);
            var aborted = new Sample.Contracts.OrderSubmitted(Guid.NewGuid(), 20m, DateTimeOffset.UtcNow);
            var duringOutage = new Sample.Contracts.OrderSubmitted(Guid.NewGuid(), 30m, DateTimeOffset.UtcNow);
            await EnqueueAsync(committed, commit: true);
            await EnqueueAsync(aborted, commit: false);
            Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == committed.OrderId), TimeSpan.FromSeconds(30)));

            await rabbit.PauseAsync();
            try
            {
                await EnqueueAsync(duringOutage, commit: true);   // the business transaction does not need the broker
                await Task.Delay(3000);
                Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == duringOutage.OrderId);
            }
            finally { await rabbit.UnpauseAsync(); }
            Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == duringOutage.OrderId), TimeSpan.FromSeconds(60)));
            Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == aborted.OrderId);
            Assert.Single(consumer.Received.Messages, m => m.Message.OrderId == committed.OrderId);
        }
        finally { await appClient.DropDatabaseAsync(db); }
    }
}
