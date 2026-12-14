using Npgsql;
using PolyTransit.Outbox;
using PolyTransit.Outbox.Conformance;
using PolyTransit.Outbox.Postgres;

namespace PolyTransit.IntegrationTests;

/// <summary>The outbox conformance suite (PT-716) against real PostgreSQL: the first and mandatory provider.</summary>
[Collection("postgres")]
public sealed class PostgresOutboxConformanceTests(PostgresFixture pg) : OutboxProviderConformanceTests
{
    protected override async Task<IOutboxProviderHarness> CreateHarnessAsync()
    {
        var harness = new PostgresHarness(pg.ConnectionString);
        await harness.InitializeAsync();
        return harness;
    }

    private sealed class PostgresHarness(string connectionString) : IOutboxProviderHarness
    {
        private readonly NpgsqlDataSource _source = NpgsqlDataSource.Create(connectionString);
        private readonly List<string> _otherDatabases = [];

        public async Task InitializeAsync()
        {
            await new PostgresOutboxStore(_source).EnsureSchemaAsync();
            await Run(_source, "CREATE TABLE IF NOT EXISTS conformance_orders (id uuid PRIMARY KEY)");
        }

        public bool IsDuplicateRejection(Exception exception) => exception is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation } or OutboxDuplicateMessageException;

        public OutboxProviderSession OpenSession(string scope)
        {
            var store = new PostgresOutboxStore(_source, createSchema: false, scope);
            return new OutboxProviderSession(scope, store, new PostgresOutboxWriter(store));
        }

        public async Task<IOutboxUnitOfWork> BeginAsync() => await UnitOfWork.BeginAsync(_source);

        public async Task<IOutboxUnitOfWork?> BeginOtherResourceAsync()
        {
            var name = "conf_other_" + Guid.NewGuid().ToString("N")[..10];
            await Run(_source, $"CREATE DATABASE {name}");
            _otherDatabases.Add(name);
            var other = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(connectionString) { Database = name }.ConnectionString);
            await Run(other, "CREATE TABLE conformance_orders (id uuid PRIMARY KEY)");
            return await UnitOfWork.BeginAsync(other, other);
        }

        public async Task<bool> BusinessRowExistsAsync(Guid id)
        {
            await using var cmd = _source.CreateCommand("SELECT 1 FROM conformance_orders WHERE id = $1");
            cmd.Parameters.AddWithValue(id);
            return await cmd.ExecuteScalarAsync() is not null;
        }

        public async Task<OutboxState?> GetStateAsync(Guid messageId)
        {
            await using var cmd = _source.CreateCommand("SELECT state FROM polytransit_outbox WHERE message_id = $1");
            cmd.Parameters.AddWithValue(messageId);
            return await cmd.ExecuteScalarAsync() switch { "pending" => OutboxState.Pending, "sent" => OutboxState.Sent, "failed" => OutboxState.Failed, _ => null };
        }

        public async Task<int?> GetAttemptsAsync(Guid messageId)
        {
            await using var cmd = _source.CreateCommand("SELECT attempts FROM polytransit_outbox WHERE message_id = $1");
            cmd.Parameters.AddWithValue(messageId);
            return await cmd.ExecuteScalarAsync() as int?;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var name in _otherDatabases) await Run(_source, $"DROP DATABASE IF EXISTS {name} WITH (FORCE)");
            await _source.DisposeAsync();
        }

        private static async Task Run(NpgsqlDataSource source, string sql)
        {
            await using var cmd = source.CreateCommand(sql);
            await cmd.ExecuteNonQueryAsync();
        }

        private sealed class UnitOfWork(NpgsqlConnection connection, NpgsqlTransaction transaction, NpgsqlDataSource? owned) : IOutboxUnitOfWork
        {
            public static async Task<UnitOfWork> BeginAsync(NpgsqlDataSource source, NpgsqlDataSource? owned = null)
            {
                var connection = await source.OpenConnectionAsync();
                return new UnitOfWork(connection, await connection.BeginTransactionAsync(), owned);
            }

            public object Transaction => transaction;

            public async Task AddBusinessRowAsync(Guid id)
            {
                await using var cmd = new NpgsqlCommand("INSERT INTO conformance_orders VALUES ($1)", connection, transaction);
                cmd.Parameters.AddWithValue(id);
                await cmd.ExecuteNonQueryAsync();
            }

            public Task CommitAsync() => transaction.CommitAsync();

            public Task RollbackAsync() => transaction.RollbackAsync();

            public async ValueTask DisposeAsync()
            {
                await transaction.DisposeAsync();
                await connection.DisposeAsync();
                if (owned is not null) await owned.DisposeAsync();
            }
        }
    }
}
