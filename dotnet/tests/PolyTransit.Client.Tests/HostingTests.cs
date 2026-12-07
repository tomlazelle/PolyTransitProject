using PolyTransit.Client.Hosting;
using PolyTransit.Client.Runtime;
using PolyTransit.ContractRegistry.Client.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Polly;

namespace PolyTransit.Client.Tests;

public class HostingTests
{
    private static IHostBuilder Builder(FakeRegistryClient registry, Action<PolyTransit.Client.Configuration.MessagingOptions> configure) =>
        Host.CreateDefaultBuilder().ConfigureServices(s =>
        {
            s.AddMessaging(configure);
            s.AddSingleton<IContractRegistryClient>(registry);
        });

    [Fact]
    public async Task Host_start_makes_runtime_ready_and_it_is_a_singleton()
    {
        using var host = Builder(
            new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted),
            o => { o.UseContractRegistry("http://registry"); o.AddPublisher<OrderSubmitted>(); }).Build();

        await host.StartAsync();
        var rt = host.Services.GetRequiredService<MessagingRuntime>();
        Assert.Same(rt, host.Services.GetRequiredService<MessagingRuntime>());
        Assert.Equal(MessagingRuntimeState.Ready, rt.State);
        Assert.False(string.IsNullOrWhiteSpace(host.Services.GetRequiredService<PolyTransit.Client.Configuration.MessagingOptions>().ApplicationName));

        await host.StopAsync();
        Assert.Equal(MessagingRuntimeState.Stopped, rt.State);
    }

    [Fact]
    public async Task Host_start_fails_when_contract_missing()
    {
        using var host = Builder(new FakeRegistryClient(),
            o => { o.UseContractRegistry("http://registry"); o.AddPublisher<OrderSubmitted>(); }).Build();
        await Assert.ThrowsAsync<MessagingInitializationException>(() => host.StartAsync());
    }

    [Fact]
    public async Task A_pipeline_registered_in_the_app_is_picked_up_through_DI()
    {
        var registry = new FakeRegistryClient { UnavailableFirst = 2 }.Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
        using var host = Host.CreateDefaultBuilder().ConfigureServices(s =>
        {
            s.AddMessaging(o => { o.UseContractRegistry("http://registry"); o.AddPublisher<OrderSubmitted>(); });
            s.AddSingleton<PolyTransit.ContractRegistry.Client.Http.IContractRegistryClient>(registry);
            // The app's own policy, registered under the documented key (StartupRetryTimeout stays at its fail-fast default).
            s.AddResiliencePipeline(MessagingResilience.StartupPipelineKey, b => b.AddRetry(new Polly.Retry.RetryStrategyOptions
            {
                ShouldHandle = new Polly.PredicateBuilder().Handle<Exception>(MessagingResilience.IsTransientStartupFailure),
                MaxRetryAttempts = 3,
                Delay = TimeSpan.FromMilliseconds(10),
            }));
        }).Build();

        await host.StartAsync();

        Assert.Equal(MessagingRuntimeState.Ready, host.Services.GetRequiredService<MessagingRuntime>().State);
        Assert.Equal(3, registry.Calls);
    }

    [Fact]
    public void Configuration_section_supplies_name_and_registry_url()
    {
        var cfg = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["ApplicationName"] = "sample-producer",
            ["ContractRegistry:BaseUrl"] = "http://contract-registry:8080",
        }).Build();
        var s = new ServiceCollection();
        s.AddMessaging(cfg, o => o.AddPublisher<OrderSubmitted>());
        using var sp = s.BuildServiceProvider();
        var opts = sp.GetRequiredService<PolyTransit.Client.Configuration.MessagingOptions>();
        Assert.Equal("sample-producer", opts.ApplicationName);
        Assert.Equal("http://contract-registry:8080", opts.ContractRegistryBaseUrl);
    }
}
