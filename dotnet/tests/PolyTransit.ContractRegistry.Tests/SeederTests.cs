using Microsoft.Extensions.Configuration;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Api.Services;
using PolyTransit.ContractRegistry.Api.Validation;
using PolyTransit.Contracts;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.ContractRegistry.Tests;

public sealed class SeederTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"seed-{Guid.NewGuid():N}");
    private readonly InMemoryContractRepository _repo = new();

    private ContractSeeder Seeder() =>
        new(new ContractService(_repo, new JsonSchemaNetSchemaValidator(),
            new PolyTransit.ContractRegistry.Api.Compatibility.CompatibilityPolicy(new Microsoft.Extensions.Configuration.ConfigurationBuilder().Build())), NullLogger<ContractSeeder>.Instance);

    private void Write(string relative, string json)
    {
        var path = Path.Combine(_root, relative);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        File.WriteAllText(path, json);
    }

    [Fact]
    public async Task Folder_layout_maps_to_contract_identity()
    {
        Write("orders/order-submitted/1.0.json", """{"type":"object"}""");
        Write("orders/order-submitted/2.0.json", """{"type":"object","title":"v2"}""");
        Write("payments/payment-authorized/1.0.json", """{"type":"object"}""");

        Assert.Equal(3, await Seeder().SeedAsync(_root, default));

        Assert.NotNull(await _repo.GetAsync(new ContractIdentity("orders.order-submitted", "2.0"), default));
        Assert.NotNull(await _repo.GetAsync(new ContractIdentity("payments.payment-authorized", "1.0"), default));
    }

    [Fact]
    public async Task Reseeding_is_idempotent()
    {
        Write("orders/order-submitted/1.0.json", """{"type":"object"}""");
        Assert.Equal(1, await Seeder().SeedAsync(_root, default));
        Assert.Equal(0, await Seeder().SeedAsync(_root, default));
    }

    [Fact]
    public async Task Changed_content_for_an_existing_version_fails_loudly()
    {
        Write("orders/order-submitted/1.0.json", """{"type":"object"}""");
        await Seeder().SeedAsync(_root, default);
        Write("orders/order-submitted/1.0.json", """{"type":"string"}""");

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => Seeder().SeedAsync(_root, default));
        Assert.Contains("different content", ex.Message);
    }

    [Fact]
    public async Task Incompatible_seed_fails_loudly_when_compatibility_is_enforced()
    {
        Write("orders/order-submitted/1.0.json", """{"type":"object","required":["a"]}""");
        Write("orders/order-submitted/2.0.json", """{"type":"object","required":["a","b"]}""");
        var config = new Microsoft.Extensions.Configuration.ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["Compatibility:Mode"] = "backward" }).Build();
        var seeder = new ContractSeeder(new ContractService(_repo, new JsonSchemaNetSchemaValidator(),
            new PolyTransit.ContractRegistry.Api.Compatibility.CompatibilityPolicy(config)), NullLogger<ContractSeeder>.Instance);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => seeder.SeedAsync(_root, default));
        Assert.Contains("backward-compatible", ex.Message);
        Assert.Contains("orders.order-submitted:2.0", ex.Message);
    }

    [Fact]
    public async Task Versions_are_seeded_in_numeric_order_so_1_10_is_checked_against_1_9()
    {
        Write("orders/order-submitted/1.9.json", """{"type":"object","required":["a"]}""");
        Write("orders/order-submitted/1.10.json", """{"type":"object","required":["a","b"]}""");
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["Compatibility:Mode"] = "backward" }).Build();
        var seeder = new ContractSeeder(new ContractService(_repo, new JsonSchemaNetSchemaValidator(),
            new PolyTransit.ContractRegistry.Api.Compatibility.CompatibilityPolicy(config)), NullLogger<ContractSeeder>.Instance);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => seeder.SeedAsync(_root, default));
        Assert.Contains("orders.order-submitted:1.10", ex.Message);
    }

    [Fact]
    public async Task Invalid_schema_file_fails_naming_the_file()
    {
        Write("orders/bad/1.0.json", """{"type":"not-a-type"}""");
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => Seeder().SeedAsync(_root, default));
        Assert.Contains("orders", ex.Message);
    }

    [Fact]
    public async Task File_outside_the_layout_is_rejected()
    {
        Write("1.0.json", """{"type":"object"}""");
        await Assert.ThrowsAsync<InvalidOperationException>(() => Seeder().SeedAsync(_root, default));
    }

    [Fact]
    public async Task Missing_directory_fails() =>
        await Assert.ThrowsAsync<DirectoryNotFoundException>(() => Seeder().SeedAsync(_root + "-nope", default));

    [Fact]
    public async Task The_repositorys_canonical_contracts_folder_seeds_cleanly()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !Directory.Exists(Path.Combine(dir.FullName, "contracts"))) dir = dir.Parent;
        Assert.NotNull(dir);

        await Seeder().SeedAsync(Path.Combine(dir.FullName, "contracts"), default);

        Assert.NotNull(await _repo.GetAsync(new ContractIdentity("orders.order-submitted", "1.0"), default));
    }

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }
}
