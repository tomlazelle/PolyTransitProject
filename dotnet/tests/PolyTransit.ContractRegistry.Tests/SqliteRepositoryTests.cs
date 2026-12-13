using PolyTransit.ContractRegistry.Api.Persistence;

namespace PolyTransit.ContractRegistry.Tests;

public class SqliteRepositoryTests : RepositoryContract, IDisposable
{
    private readonly string _file = Path.Combine(Path.GetTempPath(), $"contracts-{Guid.NewGuid():N}.db");

    protected override IContractRepository NewRepository() => new SqliteContractRepository($"Data Source={_file};Pooling=False");

    public void Dispose()
    {
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        File.Delete(_file);
    }
}
