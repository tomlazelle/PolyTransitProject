using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.Postgres;

/// <summary>
/// The outbox table in PostgreSQL (schema: docs/outbox-postgres.sql). The database clock decides leases and due times, so dispatcher hosts need no
/// synchronized clocks. Rows are claimed with <c>FOR UPDATE SKIP LOCKED</c>, so any number of dispatchers can run.
/// </summary>
public sealed class PostgresOutboxStore(NpgsqlDataSource dataSource, bool createSchema = true, string scope = OutboxScopes.Default, bool verifyDatabase = true) : IOutboxStore
{
    public string Scope { get; } = scope ?? throw new ArgumentNullException(nameof(scope));

    public const string Schema = """
        CREATE TABLE IF NOT EXISTS polytransit_outbox (
            seq             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            message_id      uuid        NOT NULL UNIQUE,
            contract        text        NOT NULL,
            endpoint        text,
            ordering_key    text,
            headers         jsonb       NOT NULL,
            body            text        NOT NULL,
            state           text        NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'sent', 'failed')),
            attempts        integer     NOT NULL DEFAULT 0,
            next_attempt_at timestamptz NOT NULL DEFAULT now(),
            lease_until     timestamptz,
            claim_token     text,
            last_error      text,
            created_at      timestamptz NOT NULL DEFAULT now(),
            sent_at         timestamptz,
            failed_at       timestamptz,
            owner           text        NOT NULL DEFAULT ''
        );
        DO $$ BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('polytransit_outbox') AND attname = 'owner' AND NOT attisdropped) THEN
                ALTER TABLE polytransit_outbox ADD COLUMN owner text NOT NULL DEFAULT '';
                DROP INDEX IF EXISTS polytransit_outbox_pending_idx;
                DROP INDEX IF EXISTS polytransit_outbox_key_idx;
            END IF;
        END $$;
        CREATE INDEX IF NOT EXISTS polytransit_outbox_pending_owner_idx ON polytransit_outbox (owner, next_attempt_at, seq) WHERE state = 'pending';
        CREATE INDEX IF NOT EXISTS polytransit_outbox_key_owner_idx ON polytransit_outbox (owner, ordering_key, seq) WHERE ordering_key IS NOT NULL AND state <> 'sent';
        CREATE INDEX IF NOT EXISTS polytransit_outbox_sent_idx ON polytransit_outbox (sent_at) WHERE state = 'sent';
        """;

    private readonly SemaphoreSlim _schemaLock = new(1, 1);
    private volatile bool _schemaReady = !createSchema;

    private readonly string? _database = DatabaseOf(dataSource, verifyDatabase);

    private static string? DatabaseOf(NpgsqlDataSource source, bool verify)
    {
        if (!verify) return null;
        var b = new NpgsqlConnectionStringBuilder(source.ConnectionString);
        return string.IsNullOrEmpty(b.Database) ? b.Username : b.Database;   // Npgsql defaults the database to the user name
    }

    /// <summary>
    /// False when <paramref name="connection"/> is to a database with a different <b>name</b> than this store's, so the row would land where no dispatcher of this
    /// store looks. A best-effort guard: host and port are not compared (poolers, proxies and aliases legitimately differ), so the same name on another server
    /// is not caught. Turn it off with <c>verifyDatabase: false</c> when the application reaches the database under a different name (for example a pooler alias).
    /// </summary>
    internal bool IsSameDatabase(NpgsqlConnection connection) =>
        _database is null || string.Equals(connection.Database, _database, StringComparison.Ordinal);

    public async Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
    {
        if (_schemaReady) return;
        await _schemaLock.WaitAsync(cancellationToken);
        try
        {
            if (_schemaReady) return;
            // Replicas can start together: serialize the DDL across processes, or CREATE ... IF NOT EXISTS can still collide on the catalogs.
            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            await using (var lockCmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('polytransit_outbox_schema', 0))", connection, transaction))
                await lockCmd.ExecuteNonQueryAsync(cancellationToken);
            await using (var cmd = new NpgsqlCommand(Schema, connection, transaction))
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            _schemaReady = true;
        }
        finally { _schemaLock.Release(); }
    }

    /// <summary>Inserts the row inside <paramref name="transaction"/>: it exists if and only if your business changes commit.</summary>
    public async Task InsertAsync(NpgsqlTransaction transaction, NewOutboxEntry entry, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);   // DDL on its own connection: never inside the caller's transaction
        if (entry.OrderingKey is not null)
        {
            // seq is assigned at insert, not commit: serialize writers of one key until commit so commit order equals seq order.
            await using var lockCmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 1))", transaction.Connection, transaction);
            lockCmd.Parameters.AddWithValue(Scope.Length == 0 ? entry.OrderingKey : Scope + "\u0001" + entry.OrderingKey);   // the default scope keeps the pre-scope lock key (rolling upgrades)
            await lockCmd.ExecuteNonQueryAsync(cancellationToken);
        }
        await using var cmd = new NpgsqlCommand("""
            INSERT INTO polytransit_outbox (message_id, contract, endpoint, ordering_key, headers, body, owner)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            """, transaction.Connection, transaction);
        cmd.Parameters.AddWithValue(entry.MessageId);
        cmd.Parameters.AddWithValue(entry.Contract);
        cmd.Parameters.Add(new NpgsqlParameter { Value = (object?)entry.Endpoint ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        cmd.Parameters.Add(new NpgsqlParameter { Value = (object?)entry.OrderingKey ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        cmd.Parameters.Add(new NpgsqlParameter { Value = JsonSerializer.Serialize(entry.Headers), NpgsqlDbType = NpgsqlDbType.Jsonb });
        cmd.Parameters.AddWithValue(entry.Body);
        cmd.Parameters.AddWithValue(Scope);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<OutboxEntry>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        var token = Guid.NewGuid().ToString("N");
        // Due, unleased rows in seq order; a row of an ordering key waits while an earlier row of that key is pending (retrying, in flight) or failed (poison).
        await using var cmd = dataSource.CreateCommand("""
            WITH due AS (
                SELECT o.seq FROM polytransit_outbox o
                 WHERE o.owner = $4 AND o.state = 'pending' AND o.next_attempt_at <= now() AND (o.lease_until IS NULL OR o.lease_until < now())
                   AND (o.ordering_key IS NULL OR NOT EXISTS (
                        SELECT 1 FROM polytransit_outbox p
                         WHERE p.owner = o.owner AND p.ordering_key = o.ordering_key AND p.seq < o.seq AND p.state <> 'sent'))
                 ORDER BY o.seq LIMIT $1
                 FOR UPDATE OF o SKIP LOCKED)
            UPDATE polytransit_outbox o
               SET lease_until = now() + $2, claim_token = $3, attempts = o.attempts + 1
              FROM due WHERE o.seq = due.seq
            RETURNING o.seq, o.message_id, o.contract, o.endpoint, o.ordering_key, o.headers::text, o.body, o.attempts
            """);
        cmd.Parameters.AddWithValue(batchSize);
        cmd.Parameters.AddWithValue(lease);
        cmd.Parameters.AddWithValue(token);
        cmd.Parameters.AddWithValue(Scope);
        var rows = new List<OutboxEntry>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(reader.GetString(5)) ?? [];
            rows.Add(new OutboxEntry(reader.GetInt64(0), reader.GetGuid(1), reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3), reader.IsDBNull(4) ? null : reader.GetString(4),
                headers, reader.GetString(6), reader.GetInt32(7), token));
        }
        rows.Sort((a, b) => a.Seq.CompareTo(b.Seq));
        return rows;
    }

    public Task<bool> MarkSentAsync(OutboxEntry entry, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE polytransit_outbox SET state = 'sent', sent_at = now(), lease_until = NULL, claim_token = NULL, last_error = NULL
         WHERE seq = $1 AND claim_token = $2 AND owner = $3
        """, entry, cancellationToken);

    public Task<bool> MarkRetryAsync(OutboxEntry entry, TimeSpan delay, string error, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE polytransit_outbox SET next_attempt_at = now() + $3, lease_until = NULL, claim_token = NULL, last_error = $4
         WHERE seq = $1 AND claim_token = $2 AND owner = $5
        """, entry, cancellationToken, delay, Truncate(error));

    public Task<bool> MarkFailedAsync(OutboxEntry entry, string error, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE polytransit_outbox SET state = 'failed', failed_at = now(), lease_until = NULL, claim_token = NULL, last_error = $3
         WHERE seq = $1 AND claim_token = $2 AND owner = $4
        """, entry, cancellationToken, Truncate(error));

    public Task<bool> ReleaseAsync(OutboxEntry entry, bool attempted, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE polytransit_outbox SET lease_until = NULL, claim_token = NULL, attempts = GREATEST(attempts - $3, 0)
         WHERE seq = $1 AND claim_token = $2 AND owner = $4
        """, entry, cancellationToken, attempted ? 0 : 1);

    public async Task<int> PurgeSentAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var cmd = dataSource.CreateCommand("DELETE FROM polytransit_outbox WHERE owner = $2 AND state = 'sent' AND sent_at < now() - $1");
        cmd.Parameters.AddWithValue(retention);
        cmd.Parameters.AddWithValue(Scope);
        return await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<bool> RequeueFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var cmd = dataSource.CreateCommand("""
            UPDATE polytransit_outbox SET state = 'pending', attempts = 0, next_attempt_at = now(), failed_at = NULL, last_error = NULL
             WHERE owner = $2 AND message_id = $1 AND state = 'failed'
            """);
        cmd.Parameters.AddWithValue(messageId);
        cmd.Parameters.AddWithValue(Scope);
        return await cmd.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    public async Task<bool> DiscardFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var cmd = dataSource.CreateCommand("DELETE FROM polytransit_outbox WHERE owner = $2 AND message_id = $1 AND state = 'failed'");
        cmd.Parameters.AddWithValue(messageId);
        cmd.Parameters.AddWithValue(Scope);
        return await cmd.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    private async Task<bool> ExecuteAsync(string sql, OutboxEntry entry, CancellationToken cancellationToken, params object[] extra)
    {
        await using var cmd = dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(entry.Seq);
        cmd.Parameters.AddWithValue(entry.ClaimToken);
        foreach (var value in extra) cmd.Parameters.AddWithValue(value);
        cmd.Parameters.AddWithValue(Scope);   // a claim can only be resolved by the scope that made it
        return await cmd.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    private static string Truncate(string error) => error.Length <= 2000 ? error : error[..2000];
}
