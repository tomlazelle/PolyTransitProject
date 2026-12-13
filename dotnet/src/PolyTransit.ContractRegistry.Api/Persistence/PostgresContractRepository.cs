using System.Text.Json;
using Npgsql;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Api.Persistence;

/// <summary>
/// The registry's shared store (PT-952): several replicas can use one PostgreSQL database. The schema is created idempotently at
/// startup under an advisory lock, so replicas starting together cannot race on it. The schema document is kept as text, byte for
/// byte as published (<c>jsonb</c> would reorder keys and change what a client reads back).
/// </summary>
public sealed class PostgresContractRepository : IContractRepository, IDisposable
{
    private const string UniqueViolation = "23505";
    private const long SchemaLock = 0x506F6C7954726E73; // arbitrary, stable: "PolyTrns"
    private readonly NpgsqlDataSource _data;

    public PostgresContractRepository(string connectionString)
    {
        _data = NpgsqlDataSource.Create(connectionString);
        try
        {
            EnsureSchema();
        }
        catch
        {
            _data.Dispose(); // a failed start must not leave a pool behind
            throw;
        }
    }

    private static readonly string[] Columns = ["name", "version", "schema_type", "schema_version", "schema", "hash"];

    private void EnsureSchema()
    {
        using var conn = _data.OpenConnection();
        using var tx = conn.BeginTransaction();
        using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = $"""
            SELECT pg_advisory_xact_lock({SchemaLock});
            CREATE TABLE IF NOT EXISTS contracts (
                name TEXT NOT NULL,
                version TEXT NOT NULL,
                schema_type TEXT NOT NULL,
                schema_version TEXT NOT NULL,
                schema TEXT NOT NULL,
                hash TEXT NOT NULL,
                PRIMARY KEY (name, version));
            """;
        cmd.ExecuteNonQuery();

        // CREATE TABLE IF NOT EXISTS succeeds silently on an unrelated table of the same name: refuse that at startup, not at the first publish.
        using var check = conn.CreateCommand();
        check.Transaction = tx;
        check.CommandText = "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'contracts'";
        var found = new HashSet<string>();
        using (var r = check.ExecuteReader())
            while (r.Read()) found.Add(r.GetString(0));
        var missing = Columns.Where(c => !found.Contains(c)).ToArray();
        if (missing.Length > 0)
            throw new InvalidOperationException(
                $"The database already has a 'contracts' table without the registry's columns ({string.Join(", ", missing)} missing). " +
                "Use a dedicated database or schema for the registry (for example add 'Search Path=registry' to the connection string).");
        tx.Commit();
    }

    public async Task<ContractDefinition?> GetAsync(ContractIdentity identity, CancellationToken ct)
    {
        await using var cmd = _data.CreateCommand("SELECT name, version, schema_type, schema_version, schema, hash FROM contracts WHERE name=$1 AND version=$2");
        cmd.Parameters.AddWithValue(identity.Name);
        cmd.Parameters.AddWithValue(identity.Version);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct) ? Map(r) : null;
    }

    public async Task<IReadOnlyCollection<ContractDefinition>> GetAllAsync(CancellationToken ct)
    {
        await using var cmd = _data.CreateCommand("SELECT name, version, schema_type, schema_version, schema, hash FROM contracts ORDER BY name COLLATE \"C\", version COLLATE \"C\"");
        return await ReadAll(cmd, ct);
    }

    public async Task<IReadOnlyCollection<ContractDefinition>> GetByNameAsync(string name, CancellationToken ct)
    {
        await using var cmd = _data.CreateCommand("SELECT name, version, schema_type, schema_version, schema, hash FROM contracts WHERE name=$1 ORDER BY version COLLATE \"C\"");
        cmd.Parameters.AddWithValue(name);
        return await ReadAll(cmd, ct);
    }

    public async Task AddAsync(ContractDefinition c, CancellationToken ct)
    {
        await using var cmd = _data.CreateCommand("INSERT INTO contracts (name, version, schema_type, schema_version, schema, hash) VALUES ($1,$2,$3,$4,$5,$6)");
        cmd.Parameters.AddWithValue(c.Identity.Name);
        cmd.Parameters.AddWithValue(c.Identity.Version);
        cmd.Parameters.AddWithValue(c.SchemaType);
        cmd.Parameters.AddWithValue(c.SchemaVersion);
        cmd.Parameters.AddWithValue(c.Schema.GetRawText());
        cmd.Parameters.AddWithValue(c.Hash);
        try
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }
        catch (PostgresException ex) when (ex.SqlState == UniqueViolation)
        {
            throw new DuplicateContractException(c.Identity);
        }
    }

    public void Dispose() => _data.Dispose();

    private static async Task<IReadOnlyCollection<ContractDefinition>> ReadAll(NpgsqlCommand cmd, CancellationToken ct)
    {
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<ContractDefinition>();
        while (await r.ReadAsync(ct)) list.Add(Map(r));
        return list;
    }

    private static ContractDefinition Map(NpgsqlDataReader r)
    {
        using var doc = JsonDocument.Parse(r.GetString(4));
        return new ContractDefinition(
            new ContractIdentity(r.GetString(0), r.GetString(1)),
            r.GetString(2), r.GetString(3), doc.RootElement.Clone(), r.GetString(5));
    }
}
