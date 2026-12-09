using Npgsql;
using PolyTransit.Inbox;

namespace PolyTransit.Inbox.Postgres;

/// <summary>
/// Durable inbox in PostgreSQL (schema: docs/inbox-postgres.sql, shared with the Python and TypeScript SDKs). The database
/// clock decides lease expiry, so application hosts need no synchronized clocks. To make a business write and the
/// "processed" mark atomic, call <see cref="CompleteAsync(string, string, NpgsqlTransaction, CancellationToken)"/> inside the same transaction.
/// </summary>
public sealed class PostgresInboxStore(NpgsqlDataSource dataSource, bool createSchema = true) : IInboxStore
{
    public const string Schema = """
        CREATE TABLE IF NOT EXISTS polytransit_inbox (
            consumer     text        NOT NULL,
            message_id   text        NOT NULL,
            state        text        NOT NULL CHECK (state IN ('processing', 'done')),
            lease_until  timestamptz NOT NULL,
            completed_at timestamptz,
            created_at   timestamptz NOT NULL DEFAULT now(),
            claim_token  text,
            PRIMARY KEY (consumer, message_id)
        );
        ALTER TABLE polytransit_inbox ADD COLUMN IF NOT EXISTS claim_token text;
        CREATE INDEX IF NOT EXISTS polytransit_inbox_done_idx ON polytransit_inbox (completed_at) WHERE state = 'done';
        """;

    private readonly SemaphoreSlim _schemaLock = new(1, 1);
    private bool _schemaReady = !createSchema;

    public async Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
    {
        if (_schemaReady) return;
        await _schemaLock.WaitAsync(cancellationToken);
        try
        {
            if (_schemaReady) return;
            await using var cmd = dataSource.CreateCommand(Schema);
            await cmd.ExecuteNonQueryAsync(cancellationToken);
            _schemaReady = true;
        }
        finally { _schemaLock.Release(); }
    }

    public async Task<InboxClaim> TryBeginAsync(string consumer, string messageId, TimeSpan lease, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        // Insert, or take over an expired lease. Exactly one concurrent caller gets a row back.
        await using var claim = dataSource.CreateCommand("""
            INSERT INTO polytransit_inbox (consumer, message_id, state, lease_until, claim_token)
            VALUES ($1, $2, 'processing', now() + $3, $4)
            ON CONFLICT (consumer, message_id) DO UPDATE
               SET state = 'processing', lease_until = EXCLUDED.lease_until, claim_token = EXCLUDED.claim_token
             WHERE polytransit_inbox.state = 'processing' AND polytransit_inbox.lease_until < now()
            RETURNING 1
            """);
        claim.Parameters.AddWithValue(consumer);
        claim.Parameters.AddWithValue(messageId);
        claim.Parameters.AddWithValue(lease);
        var token = Guid.NewGuid().ToString("N");
        claim.Parameters.AddWithValue(token);
        if (await claim.ExecuteScalarAsync(cancellationToken) is not null) return new InboxClaim(InboxBeginResult.Started, token);

        await using var look = dataSource.CreateCommand("SELECT state FROM polytransit_inbox WHERE consumer = $1 AND message_id = $2");
        look.Parameters.AddWithValue(consumer);
        look.Parameters.AddWithValue(messageId);
        return new InboxClaim(await look.ExecuteScalarAsync(cancellationToken) as string == "done" ? InboxBeginResult.Duplicate : InboxBeginResult.InProgress);
    }

    public async Task CompleteAsync(string consumer, string messageId, CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand(CompleteSql);
        Bind(cmd, consumer, messageId);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Marks the message processed inside <paramref name="transaction"/>, so it commits or rolls back together with your business writes.</summary>
    public async Task CompleteAsync(string consumer, string messageId, NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(CompleteSql, transaction.Connection, transaction);
        Bind(cmd, consumer, messageId);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task AbandonAsync(string consumer, string messageId, string token, CancellationToken cancellationToken)
    {
        await using var cmd = dataSource.CreateCommand("DELETE FROM polytransit_inbox WHERE consumer = $1 AND message_id = $2 AND state = 'processing' AND claim_token = $3");
        Bind(cmd, consumer, messageId);
        cmd.Parameters.AddWithValue(token);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<int> PurgeAsync(TimeSpan retention, IReadOnlyCollection<string> consumers, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var cmd = dataSource.CreateCommand("DELETE FROM polytransit_inbox WHERE state = 'done' AND completed_at < now() - $1 AND consumer = ANY($2)");
        cmd.Parameters.AddWithValue(retention);
        cmd.Parameters.AddWithValue(consumers.ToArray());
        return await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private const string CompleteSql = """
        INSERT INTO polytransit_inbox (consumer, message_id, state, lease_until, completed_at)
        VALUES ($1, $2, 'done', now(), now())
        ON CONFLICT (consumer, message_id) DO UPDATE SET state = 'done', completed_at = now()
        """;

    private static void Bind(NpgsqlCommand cmd, string consumer, string messageId)
    {
        cmd.Parameters.AddWithValue(consumer);
        cmd.Parameters.AddWithValue(messageId);
    }
}
