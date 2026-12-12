using System.Data;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using PolyTransit.Outbox;

namespace PolyTransit.Outbox.SqlServer;

/// <summary>
/// The outbox table in SQL Server (schema: docs/outbox-sqlserver.sql, ADR 014). The database clock decides leases and due times, and it is always UTC (<c>SYSUTCDATETIME()</c>; never local time).
/// Dispatchers claim rows with <c>UPDLOCK, READPAST</c> inside one <c>UPDATE ... OUTPUT</c>, so any number of them can run and none sees a row another holds.
/// Writers of one ordering key serialize with a transaction-owned application lock, so commit order equals sequence order.
/// </summary>
public sealed class SqlServerOutboxStore(string connectionString, bool createSchema = true, string scope = OutboxScopes.Default, bool verifyDatabase = true) : IOutboxStore
{
    public const string Schema = """
        IF OBJECT_ID(N'dbo.polytransit_outbox', N'U') IS NULL
        BEGIN
            CREATE TABLE dbo.polytransit_outbox (
                seq             bigint IDENTITY(1,1) NOT NULL CONSTRAINT pk_polytransit_outbox PRIMARY KEY,
                message_id      uniqueidentifier NOT NULL CONSTRAINT uq_polytransit_outbox_message_id UNIQUE,
                contract        nvarchar(400)  NOT NULL,
                endpoint        nvarchar(400)  NULL,
                ordering_key    nvarchar(400)  NULL,
                headers         nvarchar(max)  NOT NULL,
                body            nvarchar(max)  NOT NULL,
                state           varchar(10)    NOT NULL CONSTRAINT df_polytransit_outbox_state DEFAULT 'pending' CONSTRAINT ck_polytransit_outbox_state CHECK (state IN ('pending', 'sent', 'failed')),
                attempts        int            NOT NULL CONSTRAINT df_polytransit_outbox_attempts DEFAULT 0,
                next_attempt_at datetime2(7)   NOT NULL CONSTRAINT df_polytransit_outbox_next DEFAULT SYSUTCDATETIME(),
                lease_until     datetime2(7)   NULL,
                claim_token     nvarchar(64)   NULL,
                last_error      nvarchar(2000) NULL,
                created_at      datetime2(7)   NOT NULL CONSTRAINT df_polytransit_outbox_created DEFAULT SYSUTCDATETIME(),
                sent_at         datetime2(7)   NULL,
                failed_at       datetime2(7)   NULL,
                owner           nvarchar(200)  NOT NULL CONSTRAINT df_polytransit_outbox_owner DEFAULT N''
            );
        END;
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'polytransit_outbox_pending_owner_idx' AND object_id = OBJECT_ID(N'dbo.polytransit_outbox'))
            EXEC(N'CREATE INDEX polytransit_outbox_pending_owner_idx ON dbo.polytransit_outbox (owner, next_attempt_at, seq) WHERE state = ''pending'';');
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'polytransit_outbox_key_owner_idx' AND object_id = OBJECT_ID(N'dbo.polytransit_outbox'))
            EXEC(N'CREATE INDEX polytransit_outbox_key_owner_idx ON dbo.polytransit_outbox (owner, ordering_key, seq) WHERE ordering_key IS NOT NULL AND state <> ''sent'';');
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'polytransit_outbox_sent_idx' AND object_id = OBJECT_ID(N'dbo.polytransit_outbox'))
            EXEC(N'CREATE INDEX polytransit_outbox_sent_idx ON dbo.polytransit_outbox (owner, sent_at) WHERE state = ''sent'';');
        """;

    /// <summary>How long a claim waits on a row locked by a writer's open transaction (an earlier row of the same ordering key) before giving up for this round.</summary>
    private const int ClaimLockTimeoutMs = 1000;

    private readonly SemaphoreSlim _schemaLock = new(1, 1);
    private volatile bool _schemaReady = !createSchema;
    private readonly string? _database = verifyDatabase ? DatabaseOf(connectionString) : null;

    public string Scope { get; } = Validate(scope, "scope", MaxScopeLength);

    private const int MaxScopeLength = 200, MaxTextLength = 400;

    private static string Validate(string? value, string name, int max) =>
        value is null ? throw new ArgumentNullException(name)
        : value.Length > max ? throw new ArgumentException($"The outbox {name} is {value.Length} characters; SQL Server stores at most {max} (a longer value would be silently cut and change its meaning).", name)
        : value;

    private static string? DatabaseOf(string connectionString)
    {
        var b = new SqlConnectionStringBuilder(connectionString);
        return string.IsNullOrEmpty(b.InitialCatalog) ? null : b.InitialCatalog;   // no catalog: the login's default database, which cannot be compared up front, so the guard is off: set Initial Catalog
    }

    /// <summary>
    /// False when <paramref name="connection"/> is to a database with a different name than this store's, so the row would land where no dispatcher of this store
    /// looks. Best effort: server names are not compared. Turn it off with <c>verifyDatabase: false</c> (for example when the application reaches the database
    /// through an alias).
    /// </summary>
    internal bool IsSameDatabase(SqlConnection connection) =>
        _database is null || string.Equals(connection.Database, _database, StringComparison.OrdinalIgnoreCase);

    private async Task<SqlConnection> OpenAsync(CancellationToken cancellationToken)
    {
        var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(cancellationToken);
        return connection;
    }

    public async Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
    {
        if (_schemaReady) return;
        await _schemaLock.WaitAsync(cancellationToken);
        try
        {
            if (_schemaReady) return;
            await using var connection = await OpenAsync(cancellationToken);
            await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(cancellationToken);
            // Replicas can start together: serialize the DDL across processes.
            await using (var lockCmd = new SqlCommand("DECLARE @r int; EXEC @r = sp_getapplock @Resource = N'polytransit_outbox_schema', @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 60000; IF @r < 0 THROW 50001, 'Could not take the outbox schema lock.', 1;", connection, transaction) { CommandTimeout = 90 })
                await lockCmd.ExecuteNonQueryAsync(cancellationToken);
            await using (var cmd = new SqlCommand(Schema, connection, transaction))
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            _schemaReady = true;
        }
        finally { _schemaLock.Release(); }
    }

    /// <summary>Inserts the row inside <paramref name="transaction"/>: it exists if and only if your business changes commit.</summary>
    public async Task InsertAsync(SqlTransaction transaction, NewOutboxEntry entry, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);   // DDL on its own connection: never inside the caller's transaction
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction has already been completed.");
        Validate(entry.Contract, "contract", MaxTextLength);
        if (entry.Endpoint is not null) Validate(entry.Endpoint, "endpoint", MaxTextLength);
        if (entry.OrderingKey is not null) Validate(entry.OrderingKey, "ordering key", MaxTextLength);
        if (entry.OrderingKey is not null)
        {
            // seq is assigned at insert, not commit: serialize writers of one key until commit so commit order equals seq order.
            await using var lockCmd = new SqlCommand("DECLARE @r int; EXEC @r = sp_getapplock @Resource = @resource, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 30000; IF @r < 0 THROW 50002, 'Timed out waiting for an earlier transaction that wrote the same outbox ordering key.', 1;", connection, transaction) { CommandTimeout = 45 };   // longer than the 30 s lock wait, so the server's message wins
            lockCmd.Parameters.Add("@resource", SqlDbType.NVarChar, 255).Value = "polytransit_outbox:" + Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(Scope + "\u0001" + entry.OrderingKey)))[..32];
            await lockCmd.ExecuteNonQueryAsync(cancellationToken);
        }
        await using var cmd = new SqlCommand("""
            INSERT INTO dbo.polytransit_outbox (message_id, contract, endpoint, ordering_key, headers, body, owner)
            VALUES (@id, @contract, @endpoint, @key, @headers, @body, @owner)
            """, connection, transaction);
        cmd.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = entry.MessageId;
        cmd.Parameters.Add("@contract", SqlDbType.NVarChar, 400).Value = entry.Contract;
        cmd.Parameters.Add("@endpoint", SqlDbType.NVarChar, 400).Value = (object?)entry.Endpoint ?? DBNull.Value;
        cmd.Parameters.Add("@key", SqlDbType.NVarChar, 400).Value = (object?)entry.OrderingKey ?? DBNull.Value;
        cmd.Parameters.Add("@headers", SqlDbType.NVarChar, -1).Value = JsonSerializer.Serialize(entry.Headers);
        cmd.Parameters.Add("@body", SqlDbType.NVarChar, -1).Value = entry.Body;
        cmd.Parameters.Add("@owner", SqlDbType.NVarChar, 200).Value = Scope;
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<OutboxEntry>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        var token = Guid.NewGuid().ToString("N");
        await using var connection = await OpenAsync(cancellationToken);
        // Due, unleased rows in seq order; a row of an ordering key waits while an earlier row of that key is pending (retrying, in flight) or failed (poison).
        // UPDLOCK + READPAST: rows another dispatcher is claiming are skipped, not waited for. The ordering test reads the key's earlier rows normally, so it
        // waits (up to the lock timeout) for a writer that has not yet committed an earlier row of the same key, which is what keeps the order safe.
        await using var cmd = new SqlCommand($"""
            SET LOCK_TIMEOUT {ClaimLockTimeoutMs};
            DECLARE @claimed TABLE (seq bigint, message_id uniqueidentifier, contract nvarchar(400), endpoint nvarchar(400), ordering_key nvarchar(400), headers nvarchar(max), body nvarchar(max), attempts int);   -- OUTPUT INTO keeps claims working on a table with triggers
            WITH due AS (
                SELECT TOP (@batch) o.seq, o.message_id, o.contract, o.endpoint, o.ordering_key, o.headers, o.body, o.lease_until, o.claim_token, o.attempts
                  FROM dbo.polytransit_outbox o WITH (UPDLOCK, READPAST, ROWLOCK)
                 WHERE o.owner = @owner AND o.state = 'pending' AND o.next_attempt_at <= SYSUTCDATETIME()
                   AND (o.lease_until IS NULL OR o.lease_until < SYSUTCDATETIME())
                   AND (o.ordering_key IS NULL OR NOT EXISTS (
                        SELECT 1 FROM dbo.polytransit_outbox p
                         WHERE p.owner = o.owner AND p.ordering_key = o.ordering_key AND p.seq < o.seq AND p.state <> 'sent'))
                 ORDER BY o.seq)
            UPDATE due SET lease_until = DATEADD(millisecond, @leaseMs, SYSUTCDATETIME()), claim_token = @token, attempts = due.attempts + 1
            OUTPUT inserted.seq, inserted.message_id, inserted.contract, inserted.endpoint, inserted.ordering_key, inserted.headers, inserted.body, inserted.attempts INTO @claimed;
            SELECT seq, message_id, contract, endpoint, ordering_key, headers, body, attempts FROM @claimed;
            """, connection);
        cmd.Parameters.Add("@batch", SqlDbType.Int).Value = batchSize;
        cmd.Parameters.Add("@owner", SqlDbType.NVarChar, 200).Value = Scope;
        cmd.Parameters.Add("@leaseMs", SqlDbType.Int).Value = Milliseconds(lease);
        cmd.Parameters.Add("@token", SqlDbType.NVarChar, 64).Value = token;
        var rows = new List<OutboxEntry>();
        try
        {
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(reader.GetString(5)) ?? [];
                rows.Add(new OutboxEntry(reader.GetInt64(0), reader.GetGuid(1), reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3), reader.IsDBNull(4) ? null : reader.GetString(4),
                    headers, reader.GetString(6), reader.GetInt32(7), token));
            }
        }
        catch (SqlException ex) when (ex.Number == 1222)
        {
            // A writer's open transaction holds an earlier row of an ordering key: nothing claimable this round (documented limitation). Nothing was changed.
            return [];
        }
        rows.Sort((a, b) => a.Seq.CompareTo(b.Seq));
        return rows;
    }

    public Task<bool> MarkSentAsync(OutboxEntry entry, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE dbo.polytransit_outbox SET state = 'sent', sent_at = SYSUTCDATETIME(), lease_until = NULL, claim_token = NULL, last_error = NULL
         WHERE seq = @seq AND claim_token = @token AND owner = @owner
        """, entry, cancellationToken);

    public Task<bool> MarkRetryAsync(OutboxEntry entry, TimeSpan delay, string error, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE dbo.polytransit_outbox SET next_attempt_at = DATEADD(millisecond, @delayMs, SYSUTCDATETIME()), lease_until = NULL, claim_token = NULL, last_error = @error
         WHERE seq = @seq AND claim_token = @token AND owner = @owner
        """, entry, cancellationToken, c =>
        {
            c.Parameters.Add("@delayMs", SqlDbType.Int).Value = Milliseconds(delay);
            c.Parameters.Add("@error", SqlDbType.NVarChar, 2000).Value = Truncate(error);
        });

    public Task<bool> MarkFailedAsync(OutboxEntry entry, string error, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE dbo.polytransit_outbox SET state = 'failed', failed_at = SYSUTCDATETIME(), lease_until = NULL, claim_token = NULL, last_error = @error
         WHERE seq = @seq AND claim_token = @token AND owner = @owner
        """, entry, cancellationToken, c => c.Parameters.Add("@error", SqlDbType.NVarChar, 2000).Value = Truncate(error));

    public Task<bool> ReleaseAsync(OutboxEntry entry, bool attempted, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE dbo.polytransit_outbox SET lease_until = NULL, claim_token = NULL, attempts = CASE WHEN attempts - @refund < 0 THEN 0 ELSE attempts - @refund END
         WHERE seq = @seq AND claim_token = @token AND owner = @owner
        """, entry, cancellationToken, c => c.Parameters.Add("@refund", SqlDbType.Int).Value = attempted ? 0 : 1);

    public async Task<int> PurgeSentAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var connection = await OpenAsync(cancellationToken);
        // DATEADD takes an int: split the retention into seconds + remaining milliseconds so long retentions (90 days and more) do not overflow.
        await using var cmd = new SqlCommand("DELETE FROM dbo.polytransit_outbox WHERE owner = @owner AND state = 'sent' AND sent_at < DATEADD(millisecond, -@ms, DATEADD(second, -@s, SYSUTCDATETIME()))", connection);
        cmd.Parameters.Add("@owner", SqlDbType.NVarChar, 200).Value = Scope;
        var total = (long)Math.Max(0, retention.TotalMilliseconds);
        cmd.Parameters.Add("@s", SqlDbType.Int).Value = (int)Math.Min(total / 1000, int.MaxValue);
        cmd.Parameters.Add("@ms", SqlDbType.Int).Value = (int)(total % 1000);
        return await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    public async Task<bool> RequeueFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var connection = await OpenAsync(cancellationToken);
        await using var cmd = new SqlCommand("""
            UPDATE dbo.polytransit_outbox SET state = 'pending', attempts = 0, next_attempt_at = SYSUTCDATETIME(), failed_at = NULL, last_error = NULL
             WHERE owner = @owner AND message_id = @id AND state = 'failed'
            """, connection);
        cmd.Parameters.Add("@owner", SqlDbType.NVarChar, 200).Value = Scope;
        cmd.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = messageId;
        return await cmd.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    public async Task<bool> DiscardFailedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var connection = await OpenAsync(cancellationToken);
        await using var cmd = new SqlCommand("DELETE FROM dbo.polytransit_outbox WHERE owner = @owner AND message_id = @id AND state = 'failed'", connection);
        cmd.Parameters.Add("@owner", SqlDbType.NVarChar, 200).Value = Scope;
        cmd.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = messageId;
        return await cmd.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    private async Task<bool> ExecuteAsync(string sql, OutboxEntry entry, CancellationToken cancellationToken, Action<SqlCommand>? extra = null)
    {
        await using var connection = await OpenAsync(cancellationToken);
        await using var cmd = new SqlCommand(sql, connection);
        cmd.Parameters.Add("@seq", SqlDbType.BigInt).Value = entry.Seq;
        cmd.Parameters.Add("@token", SqlDbType.NVarChar, 64).Value = entry.ClaimToken;
        cmd.Parameters.Add("@owner", SqlDbType.NVarChar, 200).Value = Scope;   // a claim can only be resolved by the scope that made it
        extra?.Invoke(cmd);
        return await cmd.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    /// <summary>DATEADD takes an int number of milliseconds: clamp (about 24 days is far beyond any sensible lease or retry delay).</summary>
    private static int Milliseconds(TimeSpan span) => (int)Math.Clamp(span.TotalMilliseconds, 0, int.MaxValue);

    private static string Truncate(string error) => error.Length <= 2000 ? error : error[..2000];
}
