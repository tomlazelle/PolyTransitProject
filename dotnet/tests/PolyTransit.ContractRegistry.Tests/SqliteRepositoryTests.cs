using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Tests;

public class SqliteRepositoryTests : IDisposable
{
    private readonly string _file = Path.Combine(Path.GetTempPath(), $"contracts-{Guid.NewGuid():N}.db");
    private SqliteContractRepository Repo() => new($"Data Source={_file};Pooling=False");

    private static ContractDefinition Def(string version) => new(
        new ContractIdentity("orders.x-y", version), "json-schema", "2020-12",
        JsonDocument.Parse("""{"type":"object"}""").RootElement.Clone(), "sha256:abc");

    [Fact]
    public async Task Persists_across_instances_and_rejects_duplicates()
    {
        await Repo().AddAsync(Def("1.0"), default);

        var second = Repo();
        var loaded = await second.GetAsync(new ContractIdentity("orders.x-y", "1.0"), default);
        Assert.NotNull(loaded);
        Assert.Equal("object", loaded.Schema.GetProperty("type").GetString());
        await Assert.ThrowsAsync<DuplicateContractException>(() => second.AddAsync(Def("1.0"), default));
        Assert.Single(await second.GetAllAsync(default));
        Assert.Single(await second.GetByNameAsync("orders.x-y", default));
        Assert.Empty(await second.GetByNameAsync("orders.other", default));
    }

    [Fact]
    public async Task Missing_returns_null() =>
        Assert.Null(await Repo().GetAsync(new ContractIdentity("orders.x-y", "9.9"), default));

    public void Dispose()
    {
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        File.Delete(_file);
    }
}
