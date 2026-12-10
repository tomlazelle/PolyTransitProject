using System.Net.Http.Json;
using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Runtime;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Contracts;
using Sample.Contracts;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.IntegrationTests;

[MessageContract("orders.never-registered", Version = "1.0")]
public sealed record NeverRegistered(Guid OrderId);

/// <summary>Real runtime + real HTTP client + real registry API (in-process, in-memory store).</summary>
public class RegistryStartupTests : IClassFixture<TestRegistry>
{
    private readonly TestRegistry _registry;
    public RegistryStartupTests(TestRegistry registry) => _registry = registry;

    private MessagingRuntime NewRuntime(Action<MessagingOptions> configure)
    {
        var options = new MessagingOptions { ApplicationName = "it" };
        options.UseContractRegistry("http://registry");
        configure(options);
        return new MessagingRuntime(options, new HttpContractRegistryClient(_registry.CreateClient()),
            NullLogger<MessagingRuntime>.Instance);
    }

    [Fact]
    public async Task Runtime_loads_seeded_contract_from_registry_and_validates_locally()
    {
        await _registry.SeedOrderSubmittedAsync();
        var rt = NewRuntime(o => o.AddPublisher<OrderSubmitted>());

        await rt.StartAsync(default);

        Assert.Equal(MessagingRuntimeState.Ready, rt.State);
        var d = rt.Contracts.Get(new ContractIdentity("orders.order-submitted", "1.0"));
        Assert.StartsWith("sha256:", d.Hash);
        Assert.True(d.Validator.Validate("""{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":1,"submittedAt":"2026-10-02T20:30:00Z"}"""u8.ToArray()).IsValid);
        Assert.False(d.Validator.Validate("""{"orderId":"nope","total":1}"""u8.ToArray()).IsValid);
    }

    [Fact]
    public async Task Missing_contract_in_registry_fails_startup()
    {
        var rt = NewRuntime(o => o.AddPublisher<NeverRegistered>());
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        Assert.Contains("orders.never-registered:1.0", ex.Message);
        Assert.Contains("polytransit-contracts publish", ex.Message);   // actionable: says what to do, not only what is missing
        Assert.Contains(typeof(NeverRegistered).FullName!, ex.Message);
    }

    [Fact]
    public async Task Unreachable_registry_fails_startup()
    {
        var options = new MessagingOptions { ApplicationName = "it" };
        options.UseContractRegistry("http://127.0.0.1:1").AddPublisher<OrderSubmitted>();
        var http = new HttpClient { BaseAddress = new Uri("http://127.0.0.1:1/"), Timeout = TimeSpan.FromSeconds(5) };
        var rt = new MessagingRuntime(options, new HttpContractRegistryClient(http), NullLogger<MessagingRuntime>.Instance);

        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        Assert.Contains("Contract Registry is unavailable.", ex.Message);
        Assert.Equal(MessagingRuntimeState.Faulted, rt.State);
    }
}
