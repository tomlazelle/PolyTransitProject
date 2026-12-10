using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.Contracts;
using Microsoft.Data.Sqlite;

namespace PolyTransit.ContractRegistry.Api.Persistence;

public sealed class SqliteContractRepository : IContractRepository
{
    private const int SqliteConstraint = 19;
    private readonly string _connectionString;

    public SqliteContractRepository(string connectionString)
    {
        _connectionString = connectionString;
        using var conn = Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = """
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
    }

    public async Task<ContractDefinition?> GetAsync(ContractIdentity identity, CancellationToken ct)
    {
        await using var conn = Open();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT name, version, schema_type, schema_version, schema, hash FROM contracts WHERE name=$n AND version=$v";
        cmd.Parameters.AddWithValue("$n", identity.Name);
        cmd.Parameters.AddWithValue("$v", identity.Version);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct) ? Map(r) : null;
    }

    public async Task<IReadOnlyCollection<ContractDefinition>> GetAllAsync(CancellationToken ct)
    {
        await using var conn = Open();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT name, version, schema_type, schema_version, schema, hash FROM contracts ORDER BY name, version";
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<ContractDefinition>();
        while (await r.ReadAsync(ct)) list.Add(Map(r));
        return list;
    }

    public async Task<IReadOnlyCollection<ContractDefinition>> GetByNameAsync(string name, CancellationToken ct)
    {
        await using var conn = Open();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT name, version, schema_type, schema_version, schema, hash FROM contracts WHERE name = $n ORDER BY version";
        cmd.Parameters.AddWithValue("$n", name);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        var list = new List<ContractDefinition>();
        while (await r.ReadAsync(ct)) list.Add(Map(r));
        return list;
    }

    public async Task AddAsync(ContractDefinition c, CancellationToken ct)
    {
        await using var conn = Open();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = "INSERT INTO contracts (name, version, schema_type, schema_version, schema, hash) VALUES ($n,$v,$t,$sv,$s,$h)";
        cmd.Parameters.AddWithValue("$n", c.Identity.Name);
        cmd.Parameters.AddWithValue("$v", c.Identity.Version);
        cmd.Parameters.AddWithValue("$t", c.SchemaType);
        cmd.Parameters.AddWithValue("$sv", c.SchemaVersion);
        cmd.Parameters.AddWithValue("$s", c.Schema.GetRawText());
        cmd.Parameters.AddWithValue("$h", c.Hash);
        try
        {
            await cmd.ExecuteNonQueryAsync(ct);
        }
        catch (SqliteException ex) when (ex.SqliteErrorCode == SqliteConstraint)
        {
            throw new DuplicateContractException(c.Identity);
        }
    }

    private SqliteConnection Open()
    {
        var conn = new SqliteConnection(_connectionString);
        conn.Open();
        return conn;
    }

    private static ContractDefinition Map(SqliteDataReader r)
    {
        using var doc = JsonDocument.Parse(r.GetString(4));
        return new ContractDefinition(
            new ContractIdentity(r.GetString(0), r.GetString(1)),
            r.GetString(2), r.GetString(3), doc.RootElement.Clone(), r.GetString(5));
    }
}
