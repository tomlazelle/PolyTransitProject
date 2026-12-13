using Microsoft.Extensions.Configuration;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Tests;

namespace PolyTransit.IntegrationTests;

/// <summary>PT-952: the registry's PostgreSQL provider passes the same scenarios as SQLite (RepositoryContract), against a real database.</summary>
[Collection("postgres")]
public class PostgresRegistryRepositoryTests(PostgresFixture pg) : RepositoryContract, IDisposable
{
    private readonly List<PostgresContractRepository> _created = [];

    protected override IContractRepository NewRepository()
    {
        var repo = new PostgresContractRepository(pg.ConnectionString);
        lock (_created) _created.Add(repo);
        return repo;
    }

    public void Dispose()
    {
        foreach (var r in _created) r.Dispose();
    }

    private sealed class ProdEnv : Microsoft.Extensions.Hosting.IHostEnvironment
    {
        public string EnvironmentName { get; set; } = "Production";
        public string ApplicationName { get; set; } = "test";
        public string ContentRootPath { get; set; } = ".";
        public Microsoft.Extensions.FileProviders.IFileProvider ContentRootFileProvider { get; set; } = new Microsoft.Extensions.FileProviders.NullFileProvider();
    }

    [Fact]
    public async Task An_unrelated_contracts_table_is_refused_at_startup()
    {
        await using var admin = new Npgsql.NpgsqlConnection(pg.ConnectionString);
        await admin.OpenAsync();
        var schema = "other_" + Guid.NewGuid().ToString("N")[..8];
        await new Npgsql.NpgsqlCommand($"CREATE SCHEMA {schema}; CREATE TABLE {schema}.contracts (id int);", admin).ExecuteNonQueryAsync();
        var ex = Assert.Throws<InvalidOperationException>(() => new PostgresContractRepository(pg.ConnectionString + ";Search Path=" + schema));
        Assert.Contains("without the registry's columns", ex.Message);
    }

    [Fact]
    public async Task Replicas_starting_together_create_the_schema_without_racing()
    {
        var gate = new TaskCompletionSource();
        var starts = Enumerable.Range(0, 8).Select(_ => Task.Run(async () => { await gate.Task; using var r = new PostgresContractRepository(pg.ConnectionString); })).ToArray();
        gate.SetResult();
        await Task.WhenAll(starts);
    }

    [Fact]
    public void A_bad_connection_is_reported_without_the_password()
    {
        var o = RegistryStorageOptions.From(
            new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Registry:Storage:Provider"] = "postgres",
                ["Registry:Storage:ConnectionString"] = "Host=127.0.0.1;Port=1;Username=u;Password=s3cret-value;Timeout=2;Command Timeout=2",
            }).Build(), new ProdEnv());
        var ex = Assert.Throws<InvalidOperationException>(o.CreateRepository);
        Assert.DoesNotContain("s3cret-value", ex.ToString());
    }
}
