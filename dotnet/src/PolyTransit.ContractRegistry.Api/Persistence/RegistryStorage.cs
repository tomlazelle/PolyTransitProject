namespace PolyTransit.ContractRegistry.Api.Persistence;

public enum StorageProvider { Sqlite, Postgres, Memory }

/// <summary>
/// Which data store the registry uses. Storage is configuration, never baked into the image: <c>Registry:Storage:Provider</c>
/// (<c>sqlite</c>, <c>postgres</c> or <c>memory</c>) and, for sqlite and postgres, <c>Registry:Storage:ConnectionString</c> (<c>ConnectionStrings:Registry</c> is
/// still read). Outside Development both must be set explicitly; in Development a local <c>contracts.db</c> is the convenience
/// default, like <c>Auth:Mode=Disabled</c>. <c>memory</c> loses everything on restart and is allowed only in Development.
/// </summary>
public sealed class RegistryStorageOptions
{
    public const string DevelopmentConnectionString = "Data Source=contracts.db";

    public StorageProvider Provider { get; private init; }
    public string? ConnectionString { get; private init; }

    public static RegistryStorageOptions From(IConfiguration configuration, IHostEnvironment environment)
    {
        var raw = configuration["Registry:Storage:Provider"];
        var connection = configuration["Registry:Storage:ConnectionString"];
        var legacy = configuration.GetConnectionString("Registry");
        if (string.IsNullOrWhiteSpace(connection)) connection = legacy;
        if (string.IsNullOrWhiteSpace(connection)) connection = null;
        // An explicit ConnectionStrings:Registry (the setting before PT-951) is a deliberate sqlite choice: honour it.
        if (string.IsNullOrWhiteSpace(raw) && !string.IsNullOrWhiteSpace(legacy)) raw = "sqlite";

        if (string.IsNullOrWhiteSpace(raw))
        {
            if (!environment.IsDevelopment())
                throw new InvalidOperationException(
                    "Registry:Storage:Provider is not set. Choose 'sqlite' (a database file on a mounted volume, " +
                    "single replica) or 'postgres' (shared, several replicas) and set Registry:Storage:ConnectionString. See docs/registry-docker.md.");
            return new RegistryStorageOptions { Provider = StorageProvider.Sqlite, ConnectionString = connection ?? DevelopmentConnectionString };
        }

        // Names only: Enum.TryParse would also accept "1" (memory) and "Sqlite, Memory".
        StorageProvider provider;
        if (string.Equals(raw.Trim(), "sqlite", StringComparison.OrdinalIgnoreCase)) provider = StorageProvider.Sqlite;
        else if (string.Equals(raw.Trim(), "postgres", StringComparison.OrdinalIgnoreCase)) provider = StorageProvider.Postgres;
        else if (string.Equals(raw.Trim(), "memory", StringComparison.OrdinalIgnoreCase)) provider = StorageProvider.Memory;
        else throw new InvalidOperationException($"Registry:Storage:Provider is '{raw}'. Use 'sqlite', 'postgres' or 'memory'.");

        switch (provider)
        {
            case StorageProvider.Memory:
                if (!environment.IsDevelopment())
                    throw new InvalidOperationException(
                        "Registry:Storage:Provider=memory loses every contract on restart and is allowed only in the Development environment. Use 'sqlite'.");
                return new RegistryStorageOptions { Provider = provider };
            default:
                if (provider == StorageProvider.Postgres && connection is null)
                    throw new InvalidOperationException(
                        "Registry:Storage:ConnectionString is not set. For postgres pass an Npgsql connection string, for example " +
                        "\"Host=db;Database=registry;Username=registry;Password=...\" (supply the password from a secret, not the image).");
                if (connection is null)
                {
                    if (!environment.IsDevelopment())
                        throw new InvalidOperationException(
                            "Registry:Storage:ConnectionString is not set. For sqlite pass the database file, for example \"Data Source=/data/contracts.db\".");
                    connection = DevelopmentConnectionString;
                }
                return new RegistryStorageOptions { Provider = provider, ConnectionString = connection };
        }
    }

    public IContractRepository CreateRepository()
    {
        if (Provider == StorageProvider.Memory) return new InMemoryContractRepository();
        if (Provider == StorageProvider.Postgres)
        {
            try
            {
                return new PostgresContractRepository(ConnectionString!);
            }
            catch (InvalidOperationException ex) when (ex.Message.StartsWith("The database already has", StringComparison.Ordinal))
            {
                throw; // our own schema check: it names no secret
            }
            catch (Exception ex)
            {
                // Never echo the driver's message or keep it as the inner exception: it can quote the connection string, which carries the password.
                var code = ex is Npgsql.PostgresException pe ? $" (SQLSTATE {pe.SqlState})" : "";
                throw new InvalidOperationException(
                    $"The postgres database in Registry:Storage:ConnectionString cannot be used: {ex.GetType().Name}{code}. " +
                    "Check the host, port, database, credentials and that the user may create tables; the connection string is not logged.");
            }
        }
        try
        {
            return new SqliteContractRepository(ConnectionString!);
        }
        catch (Microsoft.Data.Sqlite.SqliteException ex)
        {
            throw new InvalidOperationException(
                $"The sqlite database in Registry:Storage:ConnectionString ('{ConnectionString}') cannot be opened: {ex.Message} " +
                "Point it at a directory the process can write (for a container, a mounted volume such as /data).", ex);
        }
    }
}
