using System.Data;
using System.Reflection;
using System.Security.Cryptography;
using System.Text.Json;
using Npgsql;
using NpgsqlTypes;

namespace PolyTransit.Dashboard.Audit;

/// <summary>The audit table's script, for the migration that creates it (docs/dashboard-audit-postgres.sql, embedded so tests and tools apply the very same text).</summary>
public static class PostgresAuditSchema
{
    public static string Script
    {
        get
        {
            using var stream = typeof(PostgresAuditSchema).Assembly.GetManifestResourceStream("dashboard-audit-postgres.sql")!;
            using var reader = new StreamReader(stream);
            return reader.ReadToEnd();
        }
    }
}

/// <summary>
/// <see cref="IAuditTrail"/> on PostgreSQL. It needs only <c>INSERT</c>, <c>SELECT</c> and column-level <c>UPDATE</c> on the audit table (role <c>dashboard_audit_writer</c>) and never creates a table.
/// Any database failure is reported as <see cref="AuditUnavailableException"/> without the database's own text.
/// </summary>
public sealed class PostgresAuditTrail(NpgsqlDataSource dataSource, AuditCipher cipher, TimeProvider? clock = null) : IAuditTrail
{
    private const int CommandTimeoutSeconds = 5;
    private const int MaxText = 256;
    private const int MaxMessageIds = 1000;
    private const int MaxDetail = 500;
    private const int MaxDiff = 1024 * 1024;

    private readonly TimeProvider _clock = clock ?? TimeProvider.System;
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private const string Columns = "id, seq, actor_subject, actor_name, actor_roles, action, environment, provider, destination, message_ids, correlation_id, started_at, completed_at, result, outcomes, detail, " +
                                   "repair_original_id, repair_new_id, repair_original_sha256, repair_new_sha256, repair_diff, repair_key_id";

    public async Task<IAuditAction> BeginAsync(AuditIntent intent, CancellationToken ct = default)
    {
        Validate(intent);
        var id = Guid.NewGuid();
        try
        {
            await InsertAsync(id, intent, _clock.GetUtcNow(), completion: null, ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { throw Unavailable(ex); }
        return new Action(this, id);
    }

    public async Task RecordDeniedAsync(AuditIntent intent, string? reason, CancellationToken ct = default)
    {
        Validate(intent);
        try
        {
            await InsertAsync(Guid.NewGuid(), intent, _clock.GetUtcNow(), new AuditCompletion(AuditResults.Denied, Detail: Truncate(reason, MaxDetail)), ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { throw Unavailable(ex); }
    }

    private async Task InsertAsync(Guid id, AuditIntent intent, DateTimeOffset now, AuditCompletion? completion, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand(
            "INSERT INTO dashboard_audit.actions (id, actor_subject, actor_name, actor_roles, action, environment, provider, destination, message_ids, correlation_id, started_at, completed_at, result, detail) " +
            "VALUES (@id, @sub, @name, @roles, @action, @env, @provider, @dest, @ids, @corr, @started, @completed, @result, @detail)");
        cmd.CommandTimeout = CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("id", id);
        cmd.Parameters.AddWithValue("sub", intent.Actor.Subject);
        cmd.Parameters.AddWithValue("name", (object?)intent.Actor.Name ?? DBNull.Value);
        cmd.Parameters.Add(new NpgsqlParameter("roles", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = intent.Actor.Roles.ToArray() });
        cmd.Parameters.AddWithValue("action", intent.Action);
        cmd.Parameters.AddWithValue("env", (object?)intent.Environment ?? DBNull.Value);
        cmd.Parameters.AddWithValue("provider", (object?)intent.Provider ?? DBNull.Value);
        cmd.Parameters.AddWithValue("dest", (object?)intent.Destination ?? DBNull.Value);
        cmd.Parameters.Add(new NpgsqlParameter("ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = intent.MessageIds.ToArray() });
        cmd.Parameters.AddWithValue("corr", intent.CorrelationId);
        cmd.Parameters.Add(new NpgsqlParameter("started", NpgsqlDbType.TimestampTz) { Value = now });
        cmd.Parameters.Add(new NpgsqlParameter("completed", NpgsqlDbType.TimestampTz) { Value = completion is null ? DBNull.Value : now });
        cmd.Parameters.AddWithValue("result", (object?)completion?.Result ?? DBNull.Value);
        cmd.Parameters.AddWithValue("detail", (object?)completion?.Detail ?? DBNull.Value);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task CompleteAsync(Guid id, AuditCompletion completion, CancellationToken ct)
    {
        if (!AuditResults.All.Contains(completion.Result)) throw new ArgumentException("Unknown audit result.", nameof(completion));
        if ((completion.Outcomes?.Count ?? 0) > MaxMessageIds) throw new ArgumentException("Too many outcomes to record.", nameof(completion));
        var outcomes = (completion.Outcomes ?? []).Select(o => o with { MessageId = Truncate(o.MessageId, MaxText)!, Detail = Truncate(o.Detail, MaxDetail) }).ToList();
        var repair = completion.Repair;
        if (repair?.Diff is { } diff && System.Text.Encoding.UTF8.GetByteCount(diff) > MaxDiff) throw new ArgumentException("The repair diff is too large to record.", nameof(completion));
        int rows;
        try
        {
            await using var cmd = dataSource.CreateCommand(
                "UPDATE dashboard_audit.actions SET completed_at = @completed, result = @result, outcomes = @outcomes, detail = @detail, repair_original_id = @rid, repair_new_id = @rnew, " +
                "repair_original_sha256 = @rosha, repair_new_sha256 = @rnsha, repair_diff = @diff, repair_key_id = @key WHERE id = @id AND completed_at IS NULL");
            cmd.CommandTimeout = CommandTimeoutSeconds;
            cmd.Parameters.AddWithValue("id", id);
            cmd.Parameters.Add(new NpgsqlParameter("completed", NpgsqlDbType.TimestampTz) { Value = _clock.GetUtcNow() });
            cmd.Parameters.AddWithValue("result", completion.Result);
            cmd.Parameters.Add(new NpgsqlParameter("outcomes", NpgsqlDbType.Jsonb) { Value = JsonSerializer.Serialize(outcomes, Json) });
            cmd.Parameters.AddWithValue("detail", (object?)Truncate(completion.Detail, MaxDetail) ?? DBNull.Value);
            cmd.Parameters.AddWithValue("rid", (object?)Truncate(repair?.OriginalMessageId, MaxText) ?? DBNull.Value);
            cmd.Parameters.AddWithValue("rnew", (object?)Truncate(repair?.NewMessageId, MaxText) ?? DBNull.Value);
            cmd.Parameters.AddWithValue("rosha", (object?)Truncate(repair?.OriginalSha256, 128) ?? DBNull.Value);
            cmd.Parameters.AddWithValue("rnsha", (object?)Truncate(repair?.NewSha256, 128) ?? DBNull.Value);
            // The diff is message content: encrypted here, so the database only ever holds ciphertext.
            cmd.Parameters.Add(new NpgsqlParameter("diff", NpgsqlDbType.Bytea) { Value = repair?.Diff is { } d ? cipher.Encrypt(d, id) : DBNull.Value });
            cmd.Parameters.AddWithValue("key", repair?.Diff is null ? DBNull.Value : cipher.CurrentKeyId);
            rows = await cmd.ExecuteNonQueryAsync(ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { throw Unavailable(ex); }   // includes the pool-exhausted and disposed-source cases, which Npgsql reports as InvalidOperationException
        if (rows == 0) throw new InvalidOperationException("This audit record is already completed, or does not exist.");
    }

    public async Task<AuditPage> QueryAsync(AuditQuery query, CancellationToken ct = default)
    {
        var limit = Math.Clamp(query.Limit, 1, AuditQuery.MaxLimit);
        var where = new List<string>();
        await using var cmd = dataSource.CreateCommand();
        cmd.CommandTimeout = CommandTimeoutSeconds;
        if (query.Actor is { Length: > 0 } actor) { where.Add("actor_subject = @actor"); cmd.Parameters.AddWithValue("actor", actor); }
        if (query.Action is { Length: > 0 } action) { where.Add("action = @action"); cmd.Parameters.AddWithValue("action", action); }
        if (query.Environment is { Length: > 0 } env) { where.Add("environment = @env"); cmd.Parameters.AddWithValue("env", env); }
        if (query.From is { } from) { where.Add("started_at >= @from"); cmd.Parameters.Add(new NpgsqlParameter("from", NpgsqlDbType.TimestampTz) { Value = from }); }
        if (query.To is { } to) { where.Add("started_at < @to"); cmd.Parameters.Add(new NpgsqlParameter("to", NpgsqlDbType.TimestampTz) { Value = to }); }
        if (query.MessageId is { Length: > 0 } messageId) { where.Add("message_ids @> ARRAY[@mid]::text[]"); cmd.Parameters.AddWithValue("mid", messageId); }
        if (query.Before is { } before) { where.Add("seq < @before"); cmd.Parameters.AddWithValue("before", before); }
        cmd.CommandText = $"SELECT {Columns} FROM dashboard_audit.actions" + (where.Count > 0 ? " WHERE " + string.Join(" AND ", where) : "") + " ORDER BY seq DESC LIMIT @limit";
        cmd.Parameters.AddWithValue("limit", limit + 1);   // one more than asked, to know whether there is a next page
        try
        {
            var items = new List<AuditRecord>();
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) items.Add(Read(reader, includeDiff: false));
            var more = items.Count > limit;
            if (more) items.RemoveAt(items.Count - 1);
            return new AuditPage(items, more ? items[^1].Seq : null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { throw Unavailable(ex); }
    }

    public async Task<AuditRecord?> GetAsync(Guid id, bool includeRepairDiff, CancellationToken ct = default)
    {
        await using var cmd = dataSource.CreateCommand($"SELECT {Columns} FROM dashboard_audit.actions WHERE id = @id");
        cmd.CommandTimeout = CommandTimeoutSeconds;
        cmd.Parameters.AddWithValue("id", id);
        try
        {
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            return await reader.ReadAsync(ct) ? Read(reader, includeRepairDiff) : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException) { throw Unavailable(ex); }
    }

    private AuditRecord Read(NpgsqlDataReader r, bool includeDiff)
    {
        var id = r.GetGuid(0);
        string? S(int i) => r.IsDBNull(i) ? null : r.GetString(i);
        var outcomes = r.IsDBNull(14) ? [] : JsonSerializer.Deserialize<List<AuditMessageOutcome>>(r.GetString(14), Json) ?? [];
        RepairAuditRecord? repair = null;
        if (!r.IsDBNull(16) || !r.IsDBNull(17) || !r.IsDBNull(18) || !r.IsDBNull(19) || !r.IsDBNull(20))
        {
            var hasDiff = !r.IsDBNull(20);
            string? diff = null, unavailable = null;
            if (hasDiff && includeDiff)
            {
                var keyId = S(21);
                try
                {
                    diff = keyId is null ? null : cipher.Decrypt((byte[])r.GetValue(20), keyId, id);
                    if (diff is null) unavailable = "The key that encrypted this diff is not configured.";
                }
                catch (CryptographicException) { unavailable = "The stored diff could not be decrypted."; }
            }
            repair = new RepairAuditRecord(S(16), S(17), S(18), S(19), hasDiff, diff, unavailable);
        }
        return new AuditRecord(
            id, r.GetInt64(1), new AuditActor(r.GetString(2), S(3), r.GetFieldValue<string[]>(4)), r.GetString(5), S(6), S(7), S(8), r.GetFieldValue<string[]>(9), r.GetString(10),
            r.GetFieldValue<DateTimeOffset>(11), r.IsDBNull(12) ? null : r.GetFieldValue<DateTimeOffset>(12), S(13), outcomes, S(15), repair);
    }

    private static void Validate(AuditIntent intent)
    {
        if (!AuditActions.All.Contains(intent.Action)) throw new ArgumentException("Unknown audit action.", nameof(intent));
        if (string.IsNullOrWhiteSpace(intent.Actor.Subject) || intent.Actor.Subject.Length > MaxText) throw new ArgumentException("The audit actor needs a subject of at most 256 characters.", nameof(intent));
        if (string.IsNullOrWhiteSpace(intent.CorrelationId) || intent.CorrelationId.Length > MaxText) throw new ArgumentException("The audit record needs a correlation id of at most 256 characters.", nameof(intent));
        if (intent.MessageIds.Count > MaxMessageIds || intent.MessageIds.Any(m => string.IsNullOrEmpty(m) || m.Length > MaxText)) throw new ArgumentException("Too many message ids, or one is empty or too long.", nameof(intent));
        if ((intent.Actor.Name?.Length ?? 0) > MaxText || new[] { intent.Environment, intent.Provider, intent.Destination }.Any(v => (v?.Length ?? 0) > MaxText)) throw new ArgumentException("An audit field is too long.", nameof(intent));
    }

    /// <summary>Cuts to at most <paramref name="max"/> characters without splitting a surrogate pair (a lone surrogate is not valid text and would make the insert fail).</summary>
    private static string? Truncate(string? value, int max)
    {
        if (value is not { } v || v.Length <= max) return value;
        var cut = char.IsHighSurrogate(v[max - 1]) ? max - 1 : max;
        return v[..cut];
    }

    private static AuditUnavailableException Unavailable(Exception inner) => new("The audit store is unavailable.", inner);

    private sealed class Action(PostgresAuditTrail owner, Guid id) : IAuditAction
    {
        public Guid Id { get; } = id;
        public Task CompleteAsync(AuditCompletion completion, CancellationToken ct = default) => owner.CompleteAsync(Id, completion, ct);
    }
}

/// <summary>Deletes expired audit records with the retention role's own connection (<c>dashboard_audit_retention</c>), which the dashboard's own connection cannot do.</summary>
public sealed class PostgresAuditRetention(NpgsqlDataSource dataSource) : IAuditRetention
{
    public async Task<int> PurgeStartedBeforeAsync(DateTimeOffset cutoff, CancellationToken ct = default)
    {
        await using var cmd = dataSource.CreateCommand("DELETE FROM dashboard_audit.actions WHERE started_at < @cutoff");
        cmd.CommandTimeout = 60;
        cmd.Parameters.Add(new NpgsqlParameter("cutoff", NpgsqlDbType.TimestampTz) { Value = cutoff });
        return await cmd.ExecuteNonQueryAsync(ct);
    }
}
