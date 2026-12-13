using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;
using PolyTransit.Outbox.Conformance;
using PolyTransit.Outbox.RavenDb;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Session;
using Raven.Client.Exceptions;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Testcontainers.RavenDb;

namespace PolyTransit.IntegrationTests;

/// <summary>A single RavenDB server (a one-node cluster, unsecured, for tests).</summary>
public sealed class RavenDbFixture : IAsyncLifetime
{
    private readonly RavenDbContainer _container = new RavenDbBuilder("ravendb/ravendb:7.2-ubuntu-latest").Build();
    public string Url => _container.GetConnectionString();

    public async Task InitializeAsync() => await _container.StartAsync();

    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    public IDocumentStore OpenStore(string database) => new DocumentStore { Urls = [Url], Database = database }.Initialize();

    public async Task<string> CreateDatabaseAsync(string prefix)
    {
        var name = prefix + Guid.NewGuid().ToString("N")[..10];
        using var admin = new DocumentStore { Urls = [Url] }.Initialize();
        await admin.Maintenance.Server.SendAsync(new CreateDatabaseOperation(new DatabaseRecord(name)));
        return name;
    }

    public async Task DeleteDatabaseAsync(string name)
    {
        using var admin = new DocumentStore { Urls = [Url] }.Initialize();
        await admin.Maintenance.Server.SendAsync(new DeleteDatabasesOperation(new DeleteDatabasesOperation.Parameters { DatabaseNames = [name], HardDelete = true }));
    }
}

[CollectionDefinition("ravendb")]
public sealed class RavenDbCollection : ICollectionFixture<RavenDbFixture>;

public sealed class ConformanceOrder { public string? Id { get; set; } }

/// <summary>The outbox conformance suite (PT-716) against a real RavenDB server (PT-715).</summary>
[Collection("ravendb")]
public sealed class RavenDbOutboxConformanceTests(RavenDbFixture raven) : OutboxProviderConformanceTests
{
    protected override async Task<IOutboxProviderHarness> CreateHarnessAsync()
    {
        var harness = new RavenDbHarness(raven);
        await harness.InitializeAsync();
        return harness;
    }

    internal sealed class RavenDbHarness(RavenDbFixture raven) : IOutboxProviderHarness
    {
        private string _database = "";
        private string _otherDatabase = "";
        private IDocumentStore _app = null!;      // the application's store: where business sessions come from
        private IDocumentStore _outbox = null!;   // the outbox's own store (a different instance, same database)

        public async Task InitializeAsync()
        {
            _database = await raven.CreateDatabaseAsync("conf");
            _otherDatabase = await raven.CreateDatabaseAsync("other");
            _app = raven.OpenStore(_database);
            _outbox = raven.OpenStore(_database);
            await new RavenDbOutboxStore(_outbox).EnsureReadyAsync();
        }

        public bool IsDuplicateRejection(Exception exception) => exception is ConcurrencyException;

        public OutboxProviderSession OpenSession(string scope)
        {
            var store = new RavenDbOutboxStore(_outbox, createSchema: false, scope);
            return new OutboxProviderSession(scope, store, new RavenDbOutboxWriter(store));
        }

        public Task<IOutboxUnitOfWork> BeginAsync() => Task.FromResult<IOutboxUnitOfWork>(new UnitOfWork(_app.OpenAsyncSession()));

        public Task<IOutboxUnitOfWork?> BeginOtherResourceAsync() =>
            Task.FromResult<IOutboxUnitOfWork?>(new UnitOfWork(_app.OpenAsyncSession(new SessionOptions { Database = _otherDatabase })));   // a session on another database

        public async Task<bool> BusinessRowExistsAsync(Guid id)
        {
            using var s = _outbox.OpenAsyncSession();
            return await s.Advanced.ExistsAsync("orders/" + id);
        }

        private async Task<RavenOutboxDocument?> RowAsync(Guid id)
        {
            using var s = _outbox.OpenAsyncSession();
            return (await Raven.Client.Documents.LinqExtensions.ToListAsync(
                s.Query<RavenOutboxDocument>(RavenOutboxIndex.Name).Customize(c => c.WaitForNonStaleResults()).Where(d => d.MessageId == id.ToString("D")))).FirstOrDefault();
        }

        public async Task<OutboxState?> GetStateAsync(Guid messageId) => (await RowAsync(messageId))?.State switch
        { "pending" => OutboxState.Pending, "sent" => OutboxState.Sent, "failed" => OutboxState.Failed, _ => null };

        public async Task<int?> GetAttemptsAsync(Guid messageId) => (await RowAsync(messageId))?.Attempts;

        public async ValueTask DisposeAsync()
        {
            _app.Dispose(); _outbox.Dispose();
            await raven.DeleteDatabaseAsync(_database);
            await raven.DeleteDatabaseAsync(_otherDatabase);
        }

        private sealed class UnitOfWork(IAsyncDocumentSession session) : IOutboxUnitOfWork
        {
            public object Transaction => session;

            public Task AddBusinessRowAsync(Guid id) => session.StoreAsync(new ConformanceOrder(), "orders/" + id);

            public Task CommitAsync() => session.SaveChangesAsync();

            public Task RollbackAsync() => Task.CompletedTask;   // nothing is sent to the server until SaveChanges

            public ValueTask DisposeAsync()
            {
                session.Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}

/// <summary>RavenDB specifics the shared suite does not cover.</summary>
[Collection("ravendb")]
public class RavenDbOutboxSpecificTests(RavenDbFixture raven)
{
    private static NewOutboxEntry Entry(string? key = null) { var id = Guid.NewGuid(); return new(id, "c", null, key, new Dictionary<string, string> { ["x"] = "y" }, "{}"); }

    [Fact]
    public async Task A_missing_database_is_rejected_with_an_actionable_message()
    {
        using var store = raven.OpenStore("does_not_exist_" + Guid.NewGuid().ToString("N")[..8]);
        var ex = await Assert.ThrowsAsync<RavenDbOutboxConfigurationException>(() => new RavenDbOutboxStore(store).EnsureReadyAsync());
        Assert.Contains("does not exist", ex.Message);
        Assert.Throws<RavenDbOutboxConfigurationException>(() => new RavenDbOutboxStore(new DocumentStore { Urls = [raven.Url] }));   // no default database
    }

    [Fact]
    public async Task Foreign_sessions_are_refused_and_nothing_is_written_until_SaveChanges()
    {
        var db = await raven.CreateDatabaseAsync("join");
        var other = await raven.CreateDatabaseAsync("join_other");
        try
        {
            using var store = raven.OpenStore(db);
            var outbox = new RavenDbOutboxStore(store);
            var writer = new RavenDbOutboxWriter(outbox);
            await Assert.ThrowsAsync<OutboxTransactionMismatchException>(() => writer.WriteAsync("not a session", Entry(), default));
            using var elsewhere = store.OpenAsyncSession(new SessionOptions { Database = other });
            Assert.False(writer.CanJoin(elsewhere));
            using var foreign = new DocumentStore { Urls = ["http://other-host.invalid:8080"], Database = db }.Initialize().OpenAsyncSession();
            Assert.False(writer.CanJoin(foreign));

            using var session = store.OpenAsyncSession();
            Assert.True(writer.CanJoin(session));
            await writer.WriteAsync(session, Entry(), default);
            Assert.Empty(await outbox.ClaimAsync(10, TimeSpan.FromMinutes(1), default));   // staged only: not committed yet
            await session.SaveChangesAsync();
            Assert.Single(await outbox.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
        }
        finally { await raven.DeleteDatabaseAsync(db); await raven.DeleteDatabaseAsync(other); }
    }

    [Theory]
    [InlineData(TransactionMode.SingleNode)]
    [InlineData(TransactionMode.ClusterWide)]
    public async Task Writers_of_one_ordering_key_conflict_instead_of_interleaving_and_the_loser_retries_in_order(TransactionMode mode)
    {
        var db = await raven.CreateDatabaseAsync("key");
        try
        {
            using var store = raven.OpenStore(db);
            var outbox = new RavenDbOutboxStore(store);
            await outbox.EnsureReadyAsync();
            var writer = new RavenDbOutboxWriter(outbox);
            var first = Entry("k"); var second = Entry("k");
            using var s1 = store.OpenAsyncSession(new SessionOptions { TransactionMode = mode });
            using var s2 = store.OpenAsyncSession(new SessionOptions { TransactionMode = mode });
            await writer.WriteAsync(s1, first, default);
            await writer.WriteAsync(s2, second, default);
            await s1.SaveChangesAsync();
            await Assert.ThrowsAnyAsync<ConcurrencyException>(() => s2.SaveChangesAsync());   // the same key: the loser retries its unit of work

            using var s3 = store.OpenAsyncSession(new SessionOptions { TransactionMode = mode });   // the retry
            await writer.WriteAsync(s3, second, default);
            await s3.SaveChangesAsync();

            var claimed = Assert.Single(await outbox.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
            Assert.Equal(first.MessageId, claimed.MessageId);                       // head of the key
            Assert.True(await outbox.MarkSentAsync(claimed, default));               // promotes the second in the same transaction
            var next = Assert.Single(await outbox.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
            Assert.Equal(second.MessageId, next.MessageId);
            Assert.True(await outbox.MarkSentAsync(next, default));                  // no pending row left: the key state document is removed
            using var check = store.OpenAsyncSession();
            Assert.Empty(await Raven.Client.Documents.LinqExtensions.ToListAsync(check.Query<RavenOutboxKeyDocument>(collectionName: RavenDbOutboxStore.KeyCollectionName).Customize(c => c.WaitForNonStaleResults())));
        }
        finally { await raven.DeleteDatabaseAsync(db); }
    }

    [Fact]
    public async Task Keys_that_differ_only_by_case_are_different_keys_and_two_messages_of_one_new_key_in_one_session_keep_their_order()
    {
        var db = await raven.CreateDatabaseAsync("case");
        try
        {
            using var store = raven.OpenStore(db);
            var outbox = new RavenDbOutboxStore(store);
            await outbox.EnsureReadyAsync();
            var writer = new RavenDbOutboxWriter(outbox);
            var upper1 = Entry("Order-1"); var upper2 = Entry("Order-1"); var lower1 = Entry("order-1");
            using (var s = store.OpenAsyncSession())
            {
                await writer.WriteAsync(s, upper1, default); await writer.WriteAsync(s, upper2, default); await writer.WriteAsync(s, lower1, default);   // two of a brand-new key in one session
                await s.SaveChangesAsync();
            }
            var heads = await outbox.ClaimAsync(10, TimeSpan.FromMinutes(1), default);
            Assert.Equal(new[] { upper1.MessageId, lower1.MessageId }.Order(), heads.Select(h => h.MessageId).Order());   // one head per key, never the second of a key
            Assert.True(await outbox.MarkSentAsync(heads.Single(h => h.MessageId == upper1.MessageId), default));
            Assert.Equal(upper2.MessageId, Assert.Single(await outbox.ClaimAsync(10, TimeSpan.FromMinutes(1), default)).MessageId);
        }
        finally { await raven.DeleteDatabaseAsync(db); }
    }

    [Fact]
    public async Task Cluster_wide_writers_and_a_cluster_wide_dispatcher_work_through_the_whole_key_lifecycle()
    {
        var db = await raven.CreateDatabaseAsync("cw");
        try
        {
            using var store = raven.OpenStore(db);
            var outbox = new RavenDbOutboxStore(store, clusterWide: true);
            await outbox.EnsureReadyAsync();
            var writer = new RavenDbOutboxWriter(outbox);
            var first = Entry("k"); var second = Entry("k");
            for (var round = 0; round < 2; round++)   // the second round re-creates the key after it was deleted: no stale guard may block it
            {
                using (var s = store.OpenAsyncSession(new SessionOptions { TransactionMode = TransactionMode.ClusterWide }))
                {
                    await writer.WriteAsync(s, round == 0 ? first : Entry("k"), default); await s.SaveChangesAsync();
                }
                var one = Assert.Single(await outbox.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
                Assert.True(await outbox.MarkSentAsync(one, default));
            }
        }
        finally { await raven.DeleteDatabaseAsync(db); }
    }

    [Fact]
    public async Task The_neutral_outbox_registers_with_an_existing_store_and_a_scope()
    {
        var db = await raven.CreateDatabaseAsync("reg");
        try
        {
            var services = new ServiceCollection();
            services.AddLogging();
            using var store = raven.OpenStore(db);
            services.AddMessaging(o => { o.ApplicationName = "orders"; o.UseOutbox(b => b.UseRavenDb(store, scope: "orders"), x => x.Mode = OutboxMode.DispatcherOnly); });
            await using var sp = services.BuildServiceProvider();
            var outboxStore = sp.GetRequiredService<IOutboxStore>();
            Assert.Equal("orders", outboxStore.Scope);
            Assert.IsType<RavenDbOutboxStore>(outboxStore);
            await ((RavenDbOutboxStore)outboxStore).EnsureReadyAsync();
        }
        finally { await raven.DeleteDatabaseAsync(db); }
    }
}

/// <summary>The same business-level <see cref="IMessageOutbox"/> API through RavenDB, with a real broker (PT-715).</summary>
[Collection("ravendb")]
public class RavenDbOutboxEndToEndTests(TestRegistry registry, RabbitMqFixture rabbit, RavenDbFixture raven)
    : IClassFixture<TestRegistry>, IClassFixture<RabbitMqFixture>
{
    [Fact]
    public async Task A_saved_message_is_delivered_and_an_unsaved_one_is_not_even_while_the_broker_is_down_for_a_while()
    {
        var db = await raven.CreateDatabaseAsync("e2e");
        using var appStore = raven.OpenStore(db);
        try
        {
            await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<Sample.Contracts.OrderSubmitted, RecordingOrderConsumer>());
            await using var app = await TestApp.StartAsync(registry, rabbit, "app", o =>
            {
                o.AddPublisher<Sample.Contracts.OrderSubmitted>();
                o.UseOutbox(b => b.UseRavenDb(appStore, scope: "orders"), x =>
                {
                    x.PollInterval = TimeSpan.FromMilliseconds(100); x.RetryInitialDelay = TimeSpan.FromMilliseconds(200); x.RetryMaxDelay = TimeSpan.FromSeconds(1); x.MaxAttempts = 100;
                });
            }, tune: r => r.ConfirmTimeout = TimeSpan.FromSeconds(2));
            var outbox = app.Services.GetRequiredService<IMessageOutbox>();

            async Task EnqueueAsync(Sample.Contracts.OrderSubmitted order, bool save)
            {
                using var session = appStore.OpenAsyncSession();
                await session.StoreAsync(new ConformanceOrder(), "orders/" + order.OrderId);
                await outbox.EnqueueAsync(session, order, new OutboxEnqueueOptions { OrderingKey = "order-" + order.OrderId });
                if (save) await session.SaveChangesAsync();   // otherwise the session is dropped: neither the order nor the message exists
            }

            var committed = new Sample.Contracts.OrderSubmitted(Guid.NewGuid(), 10m, DateTimeOffset.UtcNow);
            var dropped = new Sample.Contracts.OrderSubmitted(Guid.NewGuid(), 20m, DateTimeOffset.UtcNow);
            var duringOutage = new Sample.Contracts.OrderSubmitted(Guid.NewGuid(), 30m, DateTimeOffset.UtcNow);
            await EnqueueAsync(committed, save: true);
            await EnqueueAsync(dropped, save: false);
            Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == committed.OrderId), TimeSpan.FromSeconds(30)));

            await rabbit.PauseAsync();
            try
            {
                await EnqueueAsync(duringOutage, save: true);   // the business transaction does not need the broker
                await Task.Delay(3000);
                Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == duringOutage.OrderId);
            }
            finally { await rabbit.UnpauseAsync(); }
            Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == duringOutage.OrderId), TimeSpan.FromSeconds(60)));
            Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == dropped.OrderId);
            Assert.Single(consumer.Received.Messages, m => m.Message.OrderId == committed.OrderId);
        }
        finally { await raven.DeleteDatabaseAsync(db); }
    }
}
