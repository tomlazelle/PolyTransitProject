using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace PolyTransit.Scheduling.Postgres;

/// <summary>A schedule claimed by a worker; <see cref="ClaimToken"/> proves the claim when recording the result.</summary>
public sealed record ClaimedSchedule(ScheduleSubmission Submission, int Attempts, string ClaimToken);

/// <summary>
/// The schedule table in PostgreSQL (schema: docs/scheduling-postgres.sql). The database clock decides due times and leases, so API hosts and
/// workers need no synchronized clocks and a message is never dispatched before the database says it is due. Rows are claimed with
/// <c>FOR UPDATE SKIP LOCKED</c>, so any number of workers can run. One table, not one queue per delay.
/// </summary>
public class PostgresScheduleStore(NpgsqlDataSource dataSource, bool createSchema = true)
{
    public const string Schema = """
        CREATE TABLE IF NOT EXISTS polytransit_schedules (
            id               text        PRIMARY KEY,
            kind             text        NOT NULL CHECK (kind IN ('event', 'command')),
            contract         text        NOT NULL,
            contract_version text        NOT NULL,
            endpoint         text,
            message_id       uuid        NOT NULL,
            headers          jsonb       NOT NULL,
            body             text        NOT NULL,
            owner_key        text        NOT NULL DEFAULT '',
            idempotency_key  text,
            fingerprint      text,
            state            text        NOT NULL DEFAULT 'scheduled' CHECK (state IN ('scheduled', 'dispatching', 'dispatched', 'cancelled', 'failed')),
            due_at           timestamptz NOT NULL,
            next_attempt_at  timestamptz NOT NULL DEFAULT now(),
            attempts         integer     NOT NULL DEFAULT 0,
            lease_until      timestamptz,
            claim_token      text,
            last_error       text,
            created_at       timestamptz NOT NULL,
            updated_at       timestamptz NOT NULL DEFAULT now(),
            dispatched_at    timestamptz
        );
        CREATE UNIQUE INDEX IF NOT EXISTS polytransit_schedules_idem_idx ON polytransit_schedules (owner_key, idempotency_key) WHERE idempotency_key IS NOT NULL;
        CREATE INDEX IF NOT EXISTS polytransit_schedules_due_idx ON polytransit_schedules (due_at) WHERE state = 'scheduled';
        CREATE INDEX IF NOT EXISTS polytransit_schedules_lease_idx ON polytransit_schedules (lease_until) WHERE state = 'dispatching';
        CREATE INDEX IF NOT EXISTS polytransit_schedules_done_idx ON polytransit_schedules (updated_at) WHERE state IN ('dispatched', 'cancelled');
        """;

    private readonly SemaphoreSlim _schemaLock = new(1, 1);
    private volatile bool _schemaReady = !createSchema;

    public async Task EnsureSchemaAsync(CancellationToken cancellationToken = default)
    {
        if (_schemaReady) return;
        await _schemaLock.WaitAsync(cancellationToken);
        try
        {
            if (_schemaReady) return;
            // Replicas can start together: serialize the DDL across processes.
            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            await using (var lockCmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('polytransit_schedules_schema', 0))", connection, transaction))
                await lockCmd.ExecuteNonQueryAsync(cancellationToken);
            await using (var cmd = new NpgsqlCommand(Schema, connection, transaction))
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            _schemaReady = true;
        }
        finally { _schemaLock.Release(); }
    }

    private static string StateName(ScheduleStatus s) => s.ToString().ToLowerInvariant();

    private static ScheduleStatus ParseState(string s) => Enum.Parse<ScheduleStatus>(s, ignoreCase: true);

    /// <summary>timestamptz has microsecond precision: round up so a stored due time can never be earlier than the one requested.</summary>
    public static DateTime CeilToMicrosecond(DateTimeOffset value)
    {
        var utc = value.UtcDateTime;
        var remainder = utc.Ticks % 10;
        return remainder == 0 ? utc : new DateTime(utc.Ticks + (10 - remainder), DateTimeKind.Utc);
    }

    public async Task<ScheduleResult> CreateAsync(ScheduleSubmission s, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        var owner = s.Owner ?? "";
        await using var cmd = dataSource.CreateCommand("""
            INSERT INTO polytransit_schedules (id, kind, contract, contract_version, endpoint, message_id, headers, body, owner_key,
                                               idempotency_key, fingerprint, due_at, created_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            ON CONFLICT (owner_key, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
            RETURNING id
            """);
        cmd.Parameters.AddWithValue(s.Id.Value);
        cmd.Parameters.AddWithValue(s.Kind == ScheduleKind.Event ? "event" : "command");
        cmd.Parameters.AddWithValue(s.Contract);
        cmd.Parameters.AddWithValue(s.ContractVersion);
        cmd.Parameters.Add(new NpgsqlParameter { Value = (object?)s.Endpoint ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        cmd.Parameters.AddWithValue(s.MessageId);
        cmd.Parameters.Add(new NpgsqlParameter { Value = JsonSerializer.Serialize(s.Headers), NpgsqlDbType = NpgsqlDbType.Jsonb });
        cmd.Parameters.AddWithValue(System.Text.Encoding.UTF8.GetString(s.Body.Span));
        cmd.Parameters.AddWithValue(owner);
        cmd.Parameters.Add(new NpgsqlParameter { Value = (object?)s.IdempotencyKey ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        cmd.Parameters.Add(new NpgsqlParameter { Value = (object?)s.Fingerprint ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
        cmd.Parameters.Add(new NpgsqlParameter { Value = CeilToMicrosecond(s.DueAtUtc), NpgsqlDbType = NpgsqlDbType.TimestampTz });
        cmd.Parameters.Add(new NpgsqlParameter { Value = s.CreatedAtUtc.UtcDateTime, NpgsqlDbType = NpgsqlDbType.TimestampTz });
        if (await cmd.ExecuteScalarAsync(cancellationToken) is not null)
            return new ScheduleResult(s.Id, CreateOutcome.Created, ScheduleStatus.Scheduled, Utc(CeilToMicrosecond(s.DueAtUtc)), s.MessageId);

        // The idempotency key is taken: same content returns the existing schedule, different content is a conflict.
        await using var existing = dataSource.CreateCommand("""
            SELECT id, fingerprint, state, due_at, message_id FROM polytransit_schedules WHERE owner_key = $1 AND idempotency_key = $2
            """);
        existing.Parameters.AddWithValue(owner);
        existing.Parameters.AddWithValue(s.IdempotencyKey!);
        await using var reader = await existing.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
            throw new InvalidOperationException($"Idempotency key '{s.IdempotencyKey}' conflicted but the schedule cannot be read (deleted concurrently); retry.");
        if (reader.IsDBNull(1) || reader.GetString(1) != s.Fingerprint) throw new ScheduleConflictException(s.IdempotencyKey!);
        return new ScheduleResult(new ScheduleId(reader.GetString(0)), CreateOutcome.AlreadyExists, ParseState(reader.GetString(2)),
            new DateTimeOffset(reader.GetDateTime(3), TimeSpan.Zero), reader.GetGuid(4));
    }

    public async Task<ScheduleInfo?> GetAsync(ScheduleId id, string? owner, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var cmd = dataSource.CreateCommand("""
            SELECT id, state, kind, contract, contract_version, endpoint, due_at, message_id, created_at, dispatched_at, attempts, last_error
              FROM polytransit_schedules WHERE id = $1 AND owner_key = $2
            """);
        cmd.Parameters.AddWithValue(id.Value);
        cmd.Parameters.AddWithValue(owner ?? "");
        await using var r = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await r.ReadAsync(cancellationToken)) return null;
        return new ScheduleInfo(new ScheduleId(r.GetString(0)), ParseState(r.GetString(1)),
            r.GetString(2) == "event" ? ScheduleKind.Event : ScheduleKind.Command, r.GetString(3), r.GetString(4),
            r.IsDBNull(5) ? null : r.GetString(5), Utc(r.GetDateTime(6)), r.GetGuid(7), Utc(r.GetDateTime(8)),
            r.IsDBNull(9) ? null : Utc(r.GetDateTime(9)), r.GetInt32(10), r.IsDBNull(11) ? null : r.GetString(11));
    }

    private static DateTimeOffset Utc(DateTime value) => new(DateTime.SpecifyKind(value, DateTimeKind.Utc), TimeSpan.Zero);

    /// <summary>
    /// Cancels while the schedule is still <c>scheduled</c>. The state change is one atomic UPDATE, as is a worker's claim, so exactly one wins:
    /// a claimed schedule (<c>dispatching</c> or later) is <see cref="CancelOutcome.TooLate"/>.
    /// </summary>
    public async Task<CancelOutcome> CancelAsync(ScheduleId id, string? owner, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var cmd = dataSource.CreateCommand("""
            WITH changed AS (
                UPDATE polytransit_schedules SET state = 'cancelled', updated_at = now()
                 WHERE id = $1 AND owner_key = $2 AND state = 'scheduled' RETURNING 1)
            SELECT (SELECT count(*) FROM changed), (SELECT state FROM polytransit_schedules WHERE id = $1 AND owner_key = $2)
            """);
        cmd.Parameters.AddWithValue(id.Value);
        cmd.Parameters.AddWithValue(owner ?? "");
        await using var r = await cmd.ExecuteReaderAsync(cancellationToken);
        await r.ReadAsync(cancellationToken);
        if (r.GetInt64(0) > 0) return CancelOutcome.Cancelled;
        if (r.IsDBNull(1)) return CancelOutcome.NotFound;
        return r.GetString(1) == "cancelled" ? CancelOutcome.AlreadyCancelled : CancelOutcome.TooLate;
    }

    public async Task<RescheduleResult> RescheduleAsync(ScheduleId id, string? owner, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var cmd = dataSource.CreateCommand("""
            WITH changed AS (
                UPDATE polytransit_schedules SET due_at = $3, next_attempt_at = now(), updated_at = now()
                 WHERE id = $1 AND owner_key = $2 AND state = 'scheduled' RETURNING 1)
            SELECT (SELECT count(*) FROM changed), (SELECT state FROM polytransit_schedules WHERE id = $1 AND owner_key = $2)
            """);
        cmd.Parameters.AddWithValue(id.Value);
        cmd.Parameters.AddWithValue(owner ?? "");
        cmd.Parameters.Add(new NpgsqlParameter { Value = CeilToMicrosecond(newDueAtUtc), NpgsqlDbType = NpgsqlDbType.TimestampTz });
        await using var r = await cmd.ExecuteReaderAsync(cancellationToken);
        await r.ReadAsync(cancellationToken);
        if (r.GetInt64(0) > 0) return new RescheduleResult(RescheduleOutcome.Rescheduled, Utc(CeilToMicrosecond(newDueAtUtc)));   // what is stored, so status agrees
        if (r.IsDBNull(1)) return new RescheduleResult(RescheduleOutcome.NotFound, null);
        return new RescheduleResult(r.GetString(1) == "cancelled" ? RescheduleOutcome.Cancelled : RescheduleOutcome.TooLate, null);
    }

    /// <summary>
    /// Schedules whose lease expired after <paramref name="maxAttempts"/> claims (a crash loop) become <c>failed</c> instead of being dispatched
    /// again. Returns how many.
    /// </summary>
    public async Task<int> FailExhaustedAsync(int maxAttempts, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var cmd = dataSource.CreateCommand("""
            UPDATE polytransit_schedules
               SET state = 'failed', lease_until = NULL, claim_token = NULL, updated_at = now(),
                   last_error = 'Claimed ' || attempts || ' times without a recorded result (crash loop).'
             WHERE state = 'dispatching' AND lease_until < now() AND attempts >= $1
            """);
        cmd.Parameters.AddWithValue(maxAttempts);
        return await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Claims due schedules: <c>scheduled</c> ones whose due time and retry time have passed by the database clock, plus <c>dispatching</c> ones
    /// whose lease expired (a crashed worker). The claim is the cutoff after which cancel and reschedule are too late.
    /// </summary>
    public async Task<IReadOnlyList<ClaimedSchedule>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        var token = Guid.NewGuid().ToString("N");
        await using var cmd = dataSource.CreateCommand("""
            WITH due AS (
                SELECT id FROM polytransit_schedules
                 WHERE (state = 'scheduled' AND due_at <= now() AND next_attempt_at <= now())
                    OR (state = 'dispatching' AND lease_until < now())
                 ORDER BY due_at LIMIT $1
                 FOR UPDATE SKIP LOCKED)
            UPDATE polytransit_schedules s
               SET state = 'dispatching', lease_until = now() + $2, claim_token = $3, attempts = s.attempts + 1, updated_at = now()
              FROM due WHERE s.id = due.id
            RETURNING s.id, s.kind, s.contract, s.contract_version, s.endpoint, s.due_at, s.message_id, s.body, s.headers::text, s.created_at,
                      s.idempotency_key, s.fingerprint, s.owner_key, s.attempts
            """);
        cmd.Parameters.AddWithValue(batchSize);
        cmd.Parameters.AddWithValue(lease);
        cmd.Parameters.AddWithValue(token);
        var rows = new List<ClaimedSchedule>();
        await using var r = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await r.ReadAsync(cancellationToken))
        {
            var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(r.GetString(8)) ?? [];
            var owner = r.GetString(12);
            var submission = new ScheduleSubmission(
                new ScheduleId(r.GetString(0)), r.GetString(1) == "event" ? ScheduleKind.Event : ScheduleKind.Command,
                r.GetString(2), r.GetString(3), r.IsDBNull(4) ? null : r.GetString(4), Utc(r.GetDateTime(5)), r.GetGuid(6),
                System.Text.Encoding.UTF8.GetBytes(r.GetString(7)), headers, Utc(r.GetDateTime(9)),
                r.IsDBNull(10) ? null : r.GetString(10), r.IsDBNull(11) ? null : r.GetString(11), owner.Length == 0 ? null : owner);
            rows.Add(new ClaimedSchedule(submission, r.GetInt32(13), token));
        }
        rows.Sort((a, b) => a.Submission.DueAtUtc.CompareTo(b.Submission.DueAtUtc));
        return rows;
    }

    public Task<bool> MarkDispatchedAsync(ClaimedSchedule c, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE polytransit_schedules SET state = 'dispatched', dispatched_at = now(), lease_until = NULL, claim_token = NULL, last_error = NULL, updated_at = now()
         WHERE id = $1 AND claim_token = $2
        """, c, cancellationToken);

    public virtual Task<bool> MarkRetryAsync(ClaimedSchedule c, TimeSpan delay, string error, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE polytransit_schedules SET state = 'scheduled', next_attempt_at = now() + $3, lease_until = NULL, claim_token = NULL, last_error = $4, updated_at = now()
         WHERE id = $1 AND claim_token = $2
        """, c, cancellationToken, delay, Truncate(error));

    public Task<bool> MarkFailedAsync(ClaimedSchedule c, string error, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE polytransit_schedules SET state = 'failed', lease_until = NULL, claim_token = NULL, last_error = $3, updated_at = now()
         WHERE id = $1 AND claim_token = $2
        """, c, cancellationToken, Truncate(error));

    /// <summary>Hands a claimed schedule back unattempted (shutdown, lease running out): it returns to <c>scheduled</c> and the attempt is not counted.</summary>
    public Task<bool> ReleaseAsync(ClaimedSchedule c, bool attempted, CancellationToken cancellationToken) => ExecuteAsync("""
        UPDATE polytransit_schedules SET state = 'scheduled', lease_until = NULL, claim_token = NULL, attempts = GREATEST(attempts - $3, 0), updated_at = now()
         WHERE id = $1 AND claim_token = $2
        """, c, cancellationToken, attempted ? 0 : 1);

    public async Task<int> PurgeAsync(TimeSpan retention, CancellationToken cancellationToken)
    {
        await EnsureSchemaAsync(cancellationToken);
        await using var cmd = dataSource.CreateCommand("DELETE FROM polytransit_schedules WHERE state IN ('dispatched', 'cancelled') AND updated_at < now() - $1");
        cmd.Parameters.AddWithValue(retention);
        return await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    private async Task<bool> ExecuteAsync(string sql, ClaimedSchedule c, CancellationToken cancellationToken, params object[] extra)
    {
        await using var cmd = dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(c.Submission.Id.Value);
        cmd.Parameters.AddWithValue(c.ClaimToken);
        foreach (var value in extra) cmd.Parameters.AddWithValue(value);
        return await cmd.ExecuteNonQueryAsync(cancellationToken) > 0;
    }

    private static string Truncate(string error) => error.Length <= 2000 ? error : error[..2000];
}
