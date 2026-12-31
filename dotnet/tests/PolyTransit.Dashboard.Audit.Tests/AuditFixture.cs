using Npgsql;
using PolyTransit.Dashboard.Audit;
using Testcontainers.PostgreSql;

namespace PolyTransit.Dashboard.Audit.Tests;

/// <summary>
/// A real PostgreSQL with the audit script applied the way a migration would, and three logins: the dashboard's (member of dashboard_audit_writer), the retention job's
/// (dashboard_audit_retention) and one that is a member of neither. Tests that need a clean table call <see cref="ResetAsync"/>.
/// </summary>
public sealed class AuditFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public string Admin => _container.GetConnectionString();
    public string Writer => As("audit_writer_login");
    public string Retention => As("audit_retention_login");
    public string Stranger => As("audit_stranger_login");

    public static readonly byte[] KeyA = Enumerable.Range(1, 32).Select(i => (byte)i).ToArray();
    public static readonly byte[] KeyB = Enumerable.Range(101, 32).Select(i => (byte)i).ToArray();
    public static AuditCipher CipherA() => new(new Dictionary<string, byte[]> { ["a"] = KeyA }, "a");

    private string As(string user) => new NpgsqlConnectionStringBuilder(_container.GetConnectionString()) { Username = user, Password = "pw-" + user }.ConnectionString;

    public async Task InitializeAsync()
    {
        await _container.StartAsync();
        await using var admin = NpgsqlDataSource.Create(Admin);
        await Run(admin, PostgresAuditSchema.Script);
        foreach (var (login, group) in new[] { ("audit_writer_login", "dashboard_audit_writer"), ("audit_retention_login", "dashboard_audit_retention"), ("audit_stranger_login", null) })
        {
            await Run(admin, $"CREATE ROLE {login} LOGIN PASSWORD 'pw-{login}'");
            if (group is not null) await Run(admin, $"GRANT {group} TO {login}");
        }
    }

    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    public async Task ResetAsync()
    {
        await using var admin = NpgsqlDataSource.Create(Admin);
        await Run(admin, "DELETE FROM dashboard_audit.actions");
    }

    public static async Task<long> Run(NpgsqlDataSource source, string sql)
    {
        await using var cmd = source.CreateCommand(sql);
        return await cmd.ExecuteNonQueryAsync();
    }
}

[CollectionDefinition("audit-postgres")]
public sealed class AuditCollection : ICollectionFixture<AuditFixture>;

public sealed class FakeClock(DateTimeOffset start) : TimeProvider
{
    private DateTimeOffset _now = start;
    public void Advance(TimeSpan by) => _now += by;
    public override DateTimeOffset GetUtcNow() => _now;
}
