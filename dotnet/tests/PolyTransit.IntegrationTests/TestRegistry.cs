using System.Net.Http.Json;
using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Persistence;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace PolyTransit.IntegrationTests;

/// <summary>The real Contract Registry API, hosted in-process with an in-memory store.</summary>
public sealed class TestRegistry : WebApplicationFactory<Program>
{
    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        // These tests exercise messaging, not registry security: use the explicit development bypass (docs/registry-security.md).
        builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?> { ["Auth:Mode"] = "Disabled" }));
        builder.ConfigureServices(s =>
        {
            s.RemoveAll<IContractRepository>();
            s.AddSingleton<IContractRepository, InMemoryContractRepository>();
        });
    }

    private static string SeedPath(string name, string version)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !Directory.Exists(Path.Combine(dir.FullName, "contracts"))) dir = dir.Parent;
        var parts = name.Split('.', 2);
        return Path.Combine(dir?.FullName ?? throw new DirectoryNotFoundException("contracts/ folder not found"),
            "contracts", parts[0], parts[1], version + ".json");
    }

    /// <summary>Registers a canonical schema from the repository's contracts/ folder (idempotent).</summary>
    public async Task SeedAsync(string name, string version)
    {
        var schema = JsonDocument.Parse(await File.ReadAllTextAsync(SeedPath(name, version))).RootElement;
        var resp = await CreateClient().PostAsJsonAsync("/contracts", new
        {
            name, version, schemaType = "json-schema", schemaVersion = "2020-12", schema,
        });
        resp.EnsureSuccessStatusCode();
    }

    /// <summary>Registers a schema given inline (idempotent): for contracts that exist only for a test.</summary>
    public async Task SeedSchemaAsync(string name, string version, string schemaJson)
    {
        var resp = await CreateClient().PostAsJsonAsync("/contracts", new
        {
            name, version, schemaType = "json-schema", schemaVersion = "2020-12", schema = JsonDocument.Parse(schemaJson).RootElement,
        });
        resp.EnsureSuccessStatusCode();
    }

    public Task SeedOrderSubmittedAsync() => SeedAsync("orders.order-submitted", "1.0");
}
