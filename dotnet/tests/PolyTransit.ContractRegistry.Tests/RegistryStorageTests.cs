using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.FileProviders;
using Microsoft.Extensions.Hosting;
using PolyTransit.ContractRegistry.Api.Persistence;

namespace PolyTransit.ContractRegistry.Tests;

/// <summary>PT-951: the data store is configuration, never a default baked into the image.</summary>
public class RegistryStorageTests
{
    private sealed class Env(string name) : IHostEnvironment
    {
        public string EnvironmentName { get; set; } = name;
        public string ApplicationName { get; set; } = "test";
        public string ContentRootPath { get; set; } = ".";
        public IFileProvider ContentRootFileProvider { get; set; } = new NullFileProvider();
    }

    private static IConfiguration Config(params (string Key, string? Value)[] values) =>
        new ConfigurationBuilder().AddInMemoryCollection(values.ToDictionary(v => v.Key, v => v.Value)).Build();

    [Fact]
    public void Outside_development_the_provider_is_required_and_the_message_names_the_setting()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => RegistryStorageOptions.From(Config(), new Env("Production")));
        Assert.Contains("Registry:Storage:Provider", ex.Message);
    }

    [Fact]
    public void The_legacy_connection_string_alone_selects_sqlite()
    {
        var o = RegistryStorageOptions.From(Config(("ConnectionStrings:Registry", "Data Source=/data/x.db")), new Env("Production"));
        Assert.Equal((StorageProvider.Sqlite, "Data Source=/data/x.db"), (o.Provider, o.ConnectionString));
    }

    [Theory]
    [InlineData("1")]
    [InlineData("0")]
    [InlineData("Sqlite, Memory")]
    public void Numeric_and_list_values_are_not_provider_names(string raw) =>
        Assert.Throws<InvalidOperationException>(() => RegistryStorageOptions.From(Config(("Registry:Storage:Provider", raw)), new Env("Development")));

    [Fact]
    public void A_database_that_cannot_be_opened_names_the_setting()
    {
        var o = RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "sqlite"), ("Registry:Storage:ConnectionString", "Data Source=/proc/nope/x.db")), new Env("Production"));
        Assert.Contains("Registry:Storage:ConnectionString", Assert.Throws<InvalidOperationException>(o.CreateRepository).Message);
    }

    [Fact]
    public void Sqlite_needs_a_connection_string_outside_development()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "sqlite")), new Env("Production")));
        Assert.Contains("Registry:Storage:ConnectionString", ex.Message);
    }

    [Fact]
    public void An_unknown_provider_names_the_valid_ones()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "mongo")), new Env("Development")));
        Assert.Contains("sqlite", ex.Message);
        Assert.Contains("memory", ex.Message);
        Assert.Contains("postgres", ex.Message);
    }

    [Fact]
    public void Sqlite_reads_the_new_setting_and_still_the_legacy_connection_string()
    {
        var a = RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "SQLite"), ("Registry:Storage:ConnectionString", "Data Source=/data/a.db")), new Env("Production"));
        Assert.Equal((StorageProvider.Sqlite, "Data Source=/data/a.db"), (a.Provider, a.ConnectionString));
        var b = RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "sqlite"), ("ConnectionStrings:Registry", "Data Source=/data/b.db")), new Env("Production"));
        Assert.Equal("Data Source=/data/b.db", b.ConnectionString);
    }

    [Fact]
    public void Development_has_a_local_file_default_and_memory_is_refused_outside_it()
    {
        Assert.Equal(RegistryStorageOptions.DevelopmentConnectionString, RegistryStorageOptions.From(Config(), new Env("Development")).ConnectionString);
        Assert.Throws<InvalidOperationException>(() => RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "memory")), new Env("Production")));
        Assert.Throws<InvalidOperationException>(() => RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "memory")), new Env("Staging")));
        Assert.IsType<InMemoryContractRepository>(RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "memory")), new Env("Development")).CreateRepository());
    }

    [Fact]
    public void Postgres_needs_a_connection_string_and_is_not_sqlite()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "postgres")), new Env("Development")));
        Assert.Contains("Registry:Storage:ConnectionString", ex.Message);
        var o = RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "Postgres"), ("Registry:Storage:ConnectionString", "Host=db;Database=r")), new Env("Production"));
        Assert.Equal(StorageProvider.Postgres, o.Provider);
    }

    [Fact]
    public void Sqlite_through_configuration_creates_a_working_repository()
    {
        var path = Path.Combine(Path.GetTempPath(), $"pt951-{Guid.NewGuid():N}.db");
        try
        {
            var repo = RegistryStorageOptions.From(Config(("Registry:Storage:Provider", "sqlite"), ("Registry:Storage:ConnectionString", $"Data Source={path}")), new Env("Production")).CreateRepository();
            Assert.IsType<SqliteContractRepository>(repo);
            Assert.True(File.Exists(path));
        }
        finally
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            File.Delete(path);
        }
    }

    [Fact]
    public void A_production_host_without_storage_settings_fails_startup()
    {
        using var f = new Host(new Dictionary<string, string?> { ["Auth:Mode"] = "Jwt", ["Auth:Jwt:SymmetricKey"] = "test-signing-key-test-signing-key-0123456789", ["Auth:Jwt:Issuer"] = "https://i.test", ["Auth:Jwt:Audience"] = "a" });
        var ex = Assert.ThrowsAny<Exception>(() => f.CreateClient());
        Assert.Contains("Registry:Storage:Provider", ex.ToString());
    }

    private sealed class Host(Dictionary<string, string?> settings) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Production");
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(settings));
        }
    }
}
