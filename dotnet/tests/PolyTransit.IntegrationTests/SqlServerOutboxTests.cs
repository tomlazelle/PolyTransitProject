using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;
using PolyTransit.Outbox.Conformance;
using PolyTransit.Outbox.SqlServer;
using Testcontainers.MsSql;

namespace PolyTransit.IntegrationTests;

public sealed class SqlServerFixture : IAsyncLifetime
{
    private readonly MsSqlContainer _container = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-latest").Build();
    public string ConnectionString => new SqlConnectionStringBuilder(_container.GetConnectionString()) { InitialCatalog = "master", TrustServerCertificate = true, Encrypt = SqlConnectionEncryptOption.Optional }.ConnectionString;
    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();
}

[CollectionDefinition("sqlserver")]
public sealed class SqlServerCollection : ICollectionFixture<SqlServerFixture>;

/// <summary>The outbox conformance suite (PT-716) against real SQL Server (PT-713).</summary>
[Collection("sqlserver")]
public sealed class SqlServerOutboxConformanceTests(SqlServerFixture sql) : OutboxProviderConformanceTests
{
    protected override async Task<IOutboxProviderHarness> CreateHarnessAsync()
    {
        var harness = new SqlServerHarness(sql.ConnectionString);
        await harness.InitializeAsync();
        return harness;
    }

    internal sealed class SqlServerHarness(string masterConnectionString) : IOutboxProviderHarness
    {
        // One database per harness (test): it is dropped on dispose, so nothing leaks between tests.
        private readonly string _database = "conf_" + Guid.NewGuid().ToString("N")[..12];
        private readonly List<string> _otherDatabases = [];
        public string ConnectionString => new SqlConnectionStringBuilder(masterConnectionString) { InitialCatalog = _database }.ConnectionString;

        public async Task InitializeAsync()
        {
            await RunAsync(masterConnectionString, $"CREATE DATABASE [{_database}]");
            await new SqlServerOutboxStore(ConnectionString).EnsureSchemaAsync();
            await RunAsync(ConnectionString, "CREATE TABLE conformance_orders (id uniqueidentifier PRIMARY KEY)");
        }

        public bool IsDuplicateRejection(Exception exception) => exception is SqlException { Number: 2627 or 2601 };

        public OutboxProviderSession OpenSession(string scope)
        {
            var store = new SqlServerOutboxStore(ConnectionString, createSchema: false, scope);
            return new OutboxProviderSession(scope, store, new SqlServerOutboxWriter(store));
        }

        public async Task<IOutboxUnitOfWork> BeginAsync() => await UnitOfWork.BeginAsync(ConnectionString);

        public async Task<IOutboxUnitOfWork?> BeginOtherResourceAsync()
        {
            var name = "conf_other_" + Guid.NewGuid().ToString("N")[..10];
            await RunAsync(masterConnectionString, $"CREATE DATABASE [{name}]");
            _otherDatabases.Add(name);
            var cs = new SqlConnectionStringBuilder(masterConnectionString) { InitialCatalog = name }.ConnectionString;
            await RunAsync(cs, "CREATE TABLE conformance_orders (id uniqueidentifier PRIMARY KEY)");
            return await UnitOfWork.BeginAsync(cs);
        }

        public async Task<bool> BusinessRowExistsAsync(Guid id) => await ScalarAsync("SELECT 1 FROM conformance_orders WHERE id = @id", id) is not null;

        public async Task<OutboxState?> GetStateAsync(Guid messageId) =>
            await ScalarAsync("SELECT state FROM dbo.polytransit_outbox WHERE message_id = @id", messageId) switch
            { "pending" => OutboxState.Pending, "sent" => OutboxState.Sent, "failed" => OutboxState.Failed, _ => null };

        public async Task<int?> GetAttemptsAsync(Guid messageId) => await ScalarAsync("SELECT attempts FROM dbo.polytransit_outbox WHERE message_id = @id", messageId) as int?;

        private async Task<object?> ScalarAsync(string sql, Guid id)
        {
            await using var conn = new SqlConnection(ConnectionString);
            await conn.OpenAsync();
            await using var cmd = new SqlCommand(sql, conn);
            cmd.Parameters.AddWithValue("@id", id);
            return await cmd.ExecuteScalarAsync();
        }

        public async ValueTask DisposeAsync()
        {
            SqlConnection.ClearAllPools();   // pooled connections would keep the databases from being dropped
            foreach (var name in _otherDatabases.Append(_database))
                await RunAsync(masterConnectionString, $"IF DB_ID(N'{name}') IS NOT NULL BEGIN ALTER DATABASE [{name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{name}]; END");
        }

        internal static async Task RunAsync(string connectionString, string sql)
        {
            await using var conn = new SqlConnection(connectionString);
            await conn.OpenAsync();
            await using var cmd = new SqlCommand(sql, conn);
            await cmd.ExecuteNonQueryAsync();
        }

        private sealed class UnitOfWork(SqlConnection connection, SqlTransaction transaction) : IOutboxUnitOfWork
        {
            public static async Task<UnitOfWork> BeginAsync(string connectionString)
            {
                var connection = new SqlConnection(connectionString);
                await connection.OpenAsync();
                return new UnitOfWork(connection, (SqlTransaction)await connection.BeginTransactionAsync());
            }

            public object Transaction => transaction;

            public async Task AddBusinessRowAsync(Guid id)
            {
                await using var cmd = new SqlCommand("INSERT INTO conformance_orders (id) VALUES (@id)", connection, transaction);
                cmd.Parameters.AddWithValue("@id", id);
                await cmd.ExecuteNonQueryAsync();
            }

            public Task CommitAsync() => transaction.CommitAsync();

            public Task RollbackAsync() => transaction.RollbackAsync();

            public async ValueTask DisposeAsync()
            {
                await transaction.DisposeAsync();
                await connection.DisposeAsync();
            }
        }
    }
}

/// <summary>SQL Server specifics that the shared suite does not cover.</summary>
[Collection("sqlserver")]
public class SqlServerOutboxSpecificTests(SqlServerFixture sql)
{
    [Fact]
    public void The_embedded_schema_matches_the_shared_schema_file()
    {
        string Normalize(string s) => string.Join('\n', s.Split('\n').Where(l => !l.TrimStart().StartsWith("--")).Select(l => l.Trim()).Where(l => l.Length > 0));
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (!File.Exists(Path.Combine(dir.FullName, "docs", "outbox-sqlserver.sql"))) dir = dir.Parent!;
        Assert.Equal(Normalize(File.ReadAllText(Path.Combine(dir.FullName, "docs", "outbox-sqlserver.sql"))), Normalize(SqlServerOutboxStore.Schema));
    }

    [Fact]
    public async Task Concurrent_first_use_creates_the_schema_without_error()
    {
        var db = "first_" + Guid.NewGuid().ToString("N")[..10];
        await SqlServerOutboxConformanceTests.SqlServerHarness.RunAsync(sql.ConnectionString, $"CREATE DATABASE [{db}]");
        try
        {
            var cs = new SqlConnectionStringBuilder(sql.ConnectionString) { InitialCatalog = db }.ConnectionString;
            await Task.WhenAll(Enumerable.Range(0, 6).Select(_ => Task.Run(() => new SqlServerOutboxStore(cs).EnsureSchemaAsync())));
            await new SqlServerOutboxStore(cs).EnsureSchemaAsync();   // and again: idempotent
        }
        finally
        {
            SqlConnection.ClearAllPools();
            await SqlServerOutboxConformanceTests.SqlServerHarness.RunAsync(sql.ConnectionString, $"ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{db}]");
        }
    }

    [Fact]
    public async Task Writers_of_one_ordering_key_serialize_until_commit_and_a_long_retention_does_not_overflow()
    {
        var db = "order_" + Guid.NewGuid().ToString("N")[..10];
        await SqlServerOutboxConformanceTests.SqlServerHarness.RunAsync(sql.ConnectionString, $"CREATE DATABASE [{db}]");
        try
        {
            var cs = new SqlConnectionStringBuilder(sql.ConnectionString) { InitialCatalog = db }.ConnectionString;
            var store = new SqlServerOutboxStore(cs);
            var writer = new SqlServerOutboxWriter(store);
            NewOutboxEntry Entry() { var id = Guid.NewGuid(); return new(id, "c", null, "k", new Dictionary<string, string>(), "{}"); }

            await using var c1 = new SqlConnection(cs); await c1.OpenAsync();
            await using var c2 = new SqlConnection(cs); await c2.OpenAsync();
            await using var t1 = (SqlTransaction)await c1.BeginTransactionAsync();
            await using var t2 = (SqlTransaction)await c2.BeginTransactionAsync();
            var first = Entry(); var second = Entry();
            await writer.WriteAsync(t1, first, default);
            var secondWrite = writer.WriteAsync(t2, second, default);   // waits for t1: same key
            await Task.Delay(500);
            Assert.False(secondWrite.IsCompleted);
            await t1.CommitAsync();
            await secondWrite;
            await t2.CommitAsync();

            var claimed = Assert.Single(await store.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
            Assert.Equal(first.MessageId, claimed.MessageId);                      // commit order equals sequence order
            Assert.Equal(0, await store.PurgeSentAsync(TimeSpan.FromDays(3650), default));   // years of retention: no arithmetic overflow
        }
        finally
        {
            SqlConnection.ClearAllPools();
            await SqlServerOutboxConformanceTests.SqlServerHarness.RunAsync(sql.ConnectionString, $"ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{db}]");
        }
    }

    [Fact]
    public async Task A_claim_skips_a_row_a_long_transaction_holds_and_gives_up_after_the_lock_timeout_instead_of_failing()
    {
        var db = "lock_" + Guid.NewGuid().ToString("N")[..10];
        await SqlServerOutboxConformanceTests.SqlServerHarness.RunAsync(sql.ConnectionString, $"CREATE DATABASE [{db}]");
        try
        {
            var cs = new SqlConnectionStringBuilder(sql.ConnectionString) { InitialCatalog = db }.ConnectionString;
            var store = new SqlServerOutboxStore(cs);
            var writer = new SqlServerOutboxWriter(store);
            NewOutboxEntry Entry(string? key) { var id = Guid.NewGuid(); return new(id, "c", null, key, new Dictionary<string, string>(), "{}"); }
            var first = Entry("k"); var second = Entry("k"); var unkeyed = Entry(null);
            await using (var c = new SqlConnection(cs))
            {
                await c.OpenAsync();
                await using var t = (SqlTransaction)await c.BeginTransactionAsync();
                foreach (var e in new[] { first, second, unkeyed }) await writer.WriteAsync(t, e, default);
                await t.CommitAsync();
            }

            // A long transaction holds the first row of key "k" (an unrelated update keeps its lock until the end).
            await using var open = new SqlConnection(cs); await open.OpenAsync();
            await using var openTx = (SqlTransaction)await open.BeginTransactionAsync();
            await using (var cmd = new SqlCommand("UPDATE dbo.polytransit_outbox SET attempts = attempts WHERE message_id = @id", open, openTx))
            { cmd.Parameters.AddWithValue("@id", first.MessageId); await cmd.ExecuteNonQueryAsync(); }

            // The ordering check for the second row must read the locked first row: it waits (LOCK_TIMEOUT, 1 s) and the round yields nothing, without throwing.
            var sw = System.Diagnostics.Stopwatch.StartNew();
            var during = await store.ClaimAsync(10, TimeSpan.FromMinutes(1), default);
            Assert.Empty(during);
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(15));   // bounded by the lock timeout; the exact wait depends on which lock the engine hits first, so only the upper bound is asserted

            await openTx.RollbackAsync();
            var after = await store.ClaimAsync(10, TimeSpan.FromMinutes(1), default);
            Assert.Equal(new[] { first.MessageId, unkeyed.MessageId }.Order(), after.Select(e => e.MessageId).Order());   // the key's first row and the unkeyed row; not the second
        }
        finally
        {
            SqlConnection.ClearAllPools();
            await SqlServerOutboxConformanceTests.SqlServerHarness.RunAsync(sql.ConnectionString, $"ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{db}]");
        }
    }

    [Fact]
    public async Task Values_longer_than_the_columns_are_rejected_instead_of_silently_cut()
    {
        var store = new SqlServerOutboxStore(sql.ConnectionString, createSchema: false);
        Assert.Throws<ArgumentException>(() => new SqlServerOutboxStore(sql.ConnectionString, scope: new string('s', 201)));
        var writer = new SqlServerOutboxWriter(store);
        await using var conn = new SqlConnection(sql.ConnectionString);
        await conn.OpenAsync();
        await using var tx = (SqlTransaction)await conn.BeginTransactionAsync();
        var longKey = new NewOutboxEntry(Guid.NewGuid(), "c", null, new string('k', 401), new Dictionary<string, string>(), "{}");
        await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(tx, longKey, default));
        await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(tx, longKey with { OrderingKey = null, Contract = new string('c', 401) }, default));
        await Assert.ThrowsAsync<ArgumentException>(() => writer.WriteAsync(tx, longKey with { OrderingKey = null, Endpoint = new string('e', 401) }, default));
    }
}

/// <summary>The same business-level <see cref="IMessageOutbox"/> API through SQL Server, with a real broker (PT-713).</summary>
public class SqlServerOutboxEndToEndTests(TestRegistry registry, RabbitMqFixture rabbit, SqlServerFixture sql)
    : IClassFixture<TestRegistry>, IClassFixture<RabbitMqFixture>, IClassFixture<SqlServerFixture>
{
    [Fact]
    public async Task A_committed_message_is_delivered_with_a_dedicated_worker_and_a_rolled_back_one_is_not()
    {
        var db = "e2e_" + Guid.NewGuid().ToString("N")[..10];
        await SqlServerOutboxConformanceTests.SqlServerHarness.RunAsync(sql.ConnectionString, $"CREATE DATABASE [{db}]");
        try
        {
            var cs = new SqlConnectionStringBuilder(sql.ConnectionString) { InitialCatalog = db }.ConnectionString;
            await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<Sample.Contracts.OrderSubmitted, RecordingOrderConsumer>());
            await using var writer = await TestApp.StartAsync(registry, rabbit, "writer", o =>
            {
                o.AddPublisher<Sample.Contracts.OrderSubmitted>();
                o.UseOutbox(b => b.UseSqlServer(cs, scope: "orders"), x => x.Mode = OutboxMode.WriterOnly);
            });
            await using var worker = await TestApp.StartAsync(registry, rabbit, "worker", o =>
                o.UseOutbox(b => b.UseSqlServer(cs, createSchema: false, scope: "orders"), x => { x.Mode = OutboxMode.DispatcherOnly; x.PollInterval = TimeSpan.FromMilliseconds(100); }));
            var outbox = writer.Services.GetRequiredService<IMessageOutbox>();

            var committed = new Sample.Contracts.OrderSubmitted(Guid.NewGuid(), 10m, DateTimeOffset.UtcNow);
            var rolledBack = new Sample.Contracts.OrderSubmitted(Guid.NewGuid(), 20m, DateTimeOffset.UtcNow);
            foreach (var (order, commit) in new[] { (committed, true), (rolledBack, false) })
            {
                await using var conn = new SqlConnection(cs);
                await conn.OpenAsync();
                await using var tx = (SqlTransaction)await conn.BeginTransactionAsync();
                await outbox.EnqueueAsync(tx, order);
                if (commit) await tx.CommitAsync(); else await tx.RollbackAsync();
            }

            Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == committed.OrderId), TimeSpan.FromSeconds(30)));
            await Task.Delay(500);
            Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == rolledBack.OrderId);
            Assert.Single(consumer.Received.Messages, m => m.Message.OrderId == committed.OrderId);
        }
        finally
        {
            SqlConnection.ClearAllPools();
            await SqlServerOutboxConformanceTests.SqlServerHarness.RunAsync(sql.ConnectionString, $"ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{db}]");
        }
    }
}
