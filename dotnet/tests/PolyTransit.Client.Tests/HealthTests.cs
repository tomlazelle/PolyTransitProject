using PolyTransit.Client.Configuration;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Runtime;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.Client.Tests;

public class HealthTests
{
    private static MessagingRuntime Runtime(FakeRegistryClient registry, FakeTransport? transport = null)
    {
        var o = new MessagingOptions { ApplicationName = "app" };
        o.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();
        return new MessagingRuntime(o, registry, NullLogger<MessagingRuntime>.Instance, transport);
    }

    private static Task<HealthCheckResult> Check(MessagingRuntime rt) =>
        new MessagingHealthCheck(rt).CheckHealthAsync(new HealthCheckContext());

    [Fact]
    public async Task Not_started_is_not_ready()
    {
        var r = await Check(Runtime(new FakeRegistryClient()));
        Assert.Equal(HealthStatus.Unhealthy, r.Status);
        Assert.Equal("NotStarted", r.Data["state"]);
    }

    [Fact]
    public async Task Ready_is_healthy_and_reports_contract_count()
    {
        var rt = Runtime(new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted));
        await rt.StartAsync(default);
        var r = await Check(rt);
        Assert.Equal(HealthStatus.Healthy, r.Status);
        Assert.Equal(1, r.Data["contracts"]);
    }

    [Fact]
    public async Task Ready_but_broker_connection_down_is_unhealthy_then_recovers()
    {
        var transport = new FakeTransport();
        var rt = Runtime(new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted), transport);
        await rt.StartAsync(default);
        var check = new MessagingHealthCheck(rt, transport);

        Assert.Equal(HealthStatus.Healthy, (await check.CheckHealthAsync(new HealthCheckContext())).Status);

        transport.Connected = false;
        var down = await check.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Unhealthy, down.Status);
        Assert.Contains("connection is down", down.Description);

        transport.Connected = true;
        Assert.Equal(HealthStatus.Healthy, (await check.CheckHealthAsync(new HealthCheckContext())).Status);
    }

    [Fact]
    public async Task Faulted_is_unhealthy_and_explains_why()
    {
        var rt = Runtime(new FakeRegistryClient());
        await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        var r = await Check(rt);
        Assert.Equal(HealthStatus.Unhealthy, r.Status);
        Assert.Contains("orders.order-submitted:1.0", r.Description);
    }

    [Fact]
    public async Task Stopped_is_not_ready()
    {
        var rt = Runtime(new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted));
        await rt.StartAsync(default);
        await rt.StopAsync(default);
        Assert.Equal(HealthStatus.Unhealthy, (await Check(rt)).Status);
    }

    [Fact]
    public void AddMessaging_registers_a_ready_tagged_check()
    {
        var services = new ServiceCollection();
        services.AddHealthChecks().AddMessaging();
        var opts = services.BuildServiceProvider()
            .GetRequiredService<Microsoft.Extensions.Options.IOptions<HealthCheckServiceOptions>>().Value;
        var reg = Assert.Single(opts.Registrations);
        Assert.Equal("messaging", reg.Name);
        Assert.Contains("ready", reg.Tags);
    }
}
