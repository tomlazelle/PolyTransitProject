using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Tests;

/// <summary>
/// What every registry storage provider must do (PT-951, PT-952). Each provider subclasses this and supplies <see cref="NewRepository"/>:
/// a new instance over the SAME store each call, as a second replica or a restart would see it. This file is also compiled into the
/// integration tests, so the PostgreSQL provider runs the identical scenarios.
/// </summary>
public abstract class RepositoryContract
{
    protected abstract IContractRepository NewRepository();

    protected string Name { get; } = "orders.t" + Guid.NewGuid().ToString("N")[..8];

    protected ContractDefinition Def(string version, string schemaJson = """{"type":"object"}""") => new(
        new ContractIdentity(Name, version), "json-schema", "2020-12", JsonDocument.Parse(schemaJson).RootElement.Clone(), "sha256:abc");

    [Fact]
    public async Task Persists_across_instances_and_rejects_duplicates()
    {
        await NewRepository().AddAsync(Def("1.0"), default);

        var second = NewRepository();
        var loaded = await second.GetAsync(new ContractIdentity(Name, "1.0"), default);
        Assert.NotNull(loaded);
        Assert.Equal("object", loaded.Schema.GetProperty("type").GetString());
        await Assert.ThrowsAsync<DuplicateContractException>(() => second.AddAsync(Def("1.0"), default));
        Assert.Single(await second.GetByNameAsync(Name, default));
        Assert.Empty(await second.GetByNameAsync(Name + ".other", default));
        Assert.Contains(await second.GetAllAsync(default), c => c.Identity.Name == Name);
    }

    [Fact]
    public async Task Missing_returns_null() =>
        Assert.Null(await NewRepository().GetAsync(new ContractIdentity(Name, "9.9"), default));

    [Fact]
    public async Task The_schema_is_returned_exactly_as_published()
    {
        const string schema = """{"type":"object","required":["b","a"],"properties":{"b":{"type":"string"},"a":{"type":"integer"}}}""";
        await NewRepository().AddAsync(Def("1.0", schema), default);
        var loaded = await NewRepository().GetAsync(new ContractIdentity(Name, "1.0"), default);
        Assert.Equal(schema, loaded!.Schema.GetRawText());
    }

    [Fact]
    public async Task Versions_come_back_in_a_stable_order()
    {
        var repo = NewRepository();
        foreach (var v in new[] { "1.10", "1.2", "1.0" }) await repo.AddAsync(Def(v), default);
        Assert.Equal(new[] { "1.0", "1.10", "1.2" }, (await repo.GetByNameAsync(Name, default)).Select(c => c.Identity.Version).ToArray());
    }

    [Fact]
    public async Task Two_replicas_publishing_the_same_version_yield_one_success_and_one_duplicate()
    {
        var a = NewRepository();
        var b = NewRepository();
        var results = await Task.WhenAll(Race(a), Race(b), Race(a), Race(b));
        Assert.Equal(1, results.Count(r => r == "added"));
        Assert.Equal(3, results.Count(r => r == "duplicate"));
        Assert.Single(await a.GetByNameAsync(Name, default));

        async Task<string> Race(IContractRepository repo)
        {
            try { await repo.AddAsync(Def("1.0"), default); return "added"; }
            catch (DuplicateContractException) { return "duplicate"; }
        }
    }
}
