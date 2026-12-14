using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Outbox;
using PolyTransit.Client.Runtime;
using PolyTransit.Messages;
using PolyTransit.Outbox;
using PolyTransit.Transport;

namespace PolyTransit.Client.Tests;

public class OutboxModeTests
{
    private static ServiceCollection Register(OutboxMode mode)
    {
        var provider = new FakeOutbox();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMessaging(o => { o.ApplicationName = "orders"; o.AddPublisher<OrderSubmitted>(); o.UseOutbox(b => b.UseProvider(_ => provider, _ => provider), x => x.Mode = mode); });
        return services;
    }

    private static bool Has<T>(IServiceCollection s) => s.Any(d => d.ServiceType == typeof(T) || d.ImplementationType == typeof(T));

    [Fact]
    public void Combined_is_the_default_and_registers_both_halves()
    {
        var services = Register(OutboxMode.Combined);
        Assert.True(Has<IMessageOutbox>(services));
        Assert.True(Has<OutboxDispatcher>(services));
        Assert.True(Has<OutboxBatchPublisher>(services));
        Assert.Equal(OutboxMode.Combined, new OutboxOptions().Mode);
    }

    [Fact]
    public void Writer_only_has_no_dispatcher()
    {
        var services = Register(OutboxMode.WriterOnly);
        Assert.True(Has<IMessageOutbox>(services));
        Assert.False(Has<OutboxDispatcher>(services));
        Assert.False(Has<OutboxBatchPublisher>(services));
    }

    [Fact]
    public void Dispatcher_only_offers_no_writer_api_and_needs_no_message_types()
    {
        var services = Register(OutboxMode.DispatcherOnly);
        Assert.False(Has<IMessageOutbox>(services));
        Assert.True(Has<OutboxDispatcher>(services));
        Assert.True(Has<OutboxBatchPublisher>(services));
    }

    [Fact]
    public void An_unknown_mode_is_rejected_at_registration()
    {
        var provider = new FakeOutbox();
        Assert.Throws<ArgumentException>(() => new MessagingOptions().UseOutbox(b => b.UseProvider(_ => provider, _ => provider), x => x.Mode = (OutboxMode)99));
    }

    private sealed class RouteTransport : IMessageTransport, IEventRouteTransport, ICommandTransport
    {
        public List<string> Log { get; } = [];
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
        public Task EnsureEventRouteAsync(string contractName, CancellationToken ct) { Log.Add("route:" + contractName); return Task.CompletedTask; }
        public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) { Log.Add((m.Endpoint is null ? "event:" : "command:") + m.ContractName); return Task.CompletedTask; }
    }

    private static async Task SeedAsync(FakeOutbox provider, params NewOutboxEntry[] entries)
    {
        var tx = provider.Begin();
        foreach (var e in entries) await provider.WriteAsync(tx, e, default);
        tx.Commit();
    }

    private static NewOutboxEntry Row(string? endpoint = null)
    {
        var id = Guid.NewGuid();
        return new NewOutboxEntry(id, "orders.order-submitted", endpoint, null, new Dictionary<string, string> { ["x-message-id"] = id.ToString() }, "{}");
    }

    [Fact]
    public async Task A_dispatcher_creates_the_event_route_before_publishing_an_event_but_not_a_command()
    {
        var provider = new FakeOutbox();
        await SeedAsync(provider, Row(), Row(endpoint: "billing"));
        var transport = new RouteTransport();
        await new OutboxBatchPublisher(provider, transport, new OutboxOptions(), NullLogger<OutboxBatchPublisher>.Instance).DispatchOnceAsync(default);

        Assert.Equal(["route:orders.order-submitted", "event:orders.order-submitted", "command:orders.order-submitted"], transport.Log);
    }

    private static async Task<MessagingRuntime> ReadyRuntimeAsync()
    {
        var registry = new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
        var options = new MessagingOptions { ApplicationName = "worker" };
        options.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();
        var runtime = new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, new FakeTransport());
        await runtime.StartAsync(default);
        return runtime;
    }

    [Fact]
    public async Task The_health_check_is_healthy_at_start_unhealthy_after_a_failed_round_and_healthy_again_after_a_good_one()
    {
        var clock = new FakeTimeProvider();
        var status = new OutboxDispatcherStatus(clock);
        var check = new OutboxDispatcherHealthCheck(status, await ReadyRuntimeAsync(), new OutboxOptions());

        Assert.Equal(HealthStatus.Healthy, (await check.CheckHealthAsync(new HealthCheckContext())).Status);   // no round yet: starting
        status.RoundFailed(new InvalidOperationException("db down"));
        var failed = await check.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Unhealthy, failed.Status);
        Assert.Contains("db down", failed.Description);
        status.RoundSucceeded();
        Assert.Equal(HealthStatus.Healthy, (await check.CheckHealthAsync(new HealthCheckContext())).Status);
    }

    [Fact]
    public async Task The_health_check_is_unhealthy_when_no_round_has_finished_for_a_long_time()
    {
        var clock = new FakeTimeProvider();
        var status = new OutboxDispatcherStatus(clock);
        var check = new OutboxDispatcherHealthCheck(status, await ReadyRuntimeAsync(), new OutboxOptions());
        status.RoundSucceeded();
        clock.Advance(TimeSpan.FromSeconds(20));
        Assert.Equal(HealthStatus.Healthy, (await check.CheckHealthAsync(new HealthCheckContext())).Status);
        clock.Advance(TimeSpan.FromMinutes(10));
        Assert.Equal(HealthStatus.Unhealthy, (await check.CheckHealthAsync(new HealthCheckContext())).Status);
    }

    [Fact]
    public async Task Dispatch_metrics_count_publishes_retries_and_poison_by_scope()
    {
        var scope = "metrics-" + Guid.NewGuid().ToString("N")[..8];
        var provider = new FakeOutbox(scope);
        var counts = new Dictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == OutboxTelemetry.MeterName) l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((i, v, tags, _) =>
        {
            foreach (var t in tags) if (t.Key == "scope" && t.Value as string == scope) lock (counts) counts[i.Name] = counts.GetValueOrDefault(i.Name) + v;
        });
        listener.Start();

        await SeedAsync(provider, Row(), Row());
        var calls = 0;
        var transport = new FailingFirstTransport(() => ++calls == 1);
        var options = new OutboxOptions { MaxAttempts = 1 };
        await new OutboxBatchPublisher(provider, transport, options, NullLogger<OutboxBatchPublisher>.Instance).DispatchOnceAsync(default);

        Assert.Equal(1, counts["polytransit.outbox.published"]);
        Assert.Equal(1, counts["polytransit.outbox.poisoned"]);    // MaxAttempts 1: the first failure is final
        Assert.False(counts.ContainsKey("polytransit.outbox.retried"));
    }

    [Theory]
    [InlineData(true, "retried", "poisoned")]     // a store that implements the not-sent rule: an outage is not charged, so MaxAttempts 1 is not final
    [InlineData(false, "poisoned", "retried")]    // a store on the default: every failure counts, as before
    public async Task A_broker_outage_is_not_charged_only_by_a_store_that_refunds_it(bool refunds, string expected, string absent)
    {
        var scope = "notsent-" + Guid.NewGuid().ToString("N")[..8];
        var provider = new FakeOutbox(scope) { RefundsNotSent = refunds };
        var counts = new Dictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == OutboxTelemetry.MeterName) l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((i, v, tags, _) =>
        {
            foreach (var t in tags) if (t.Key == "scope" && t.Value as string == scope) lock (counts) counts[i.Name] = counts.GetValueOrDefault(i.Name) + v;
        });
        listener.Start();

        await SeedAsync(provider, Row());
        var options = new OutboxOptions { MaxAttempts = 1 };
        var unavailable = new ThrowingTransport(new TransportUnavailableException("broker down"));
        await new OutboxBatchPublisher(provider, unavailable, options, NullLogger<OutboxBatchPublisher>.Instance).DispatchOnceAsync(default);
        Assert.Equal(1, counts["polytransit.outbox." + expected]);
        Assert.False(counts.ContainsKey("polytransit.outbox." + absent));
    }

    [Fact]
    public async Task A_missing_destination_is_never_refunded_even_by_a_store_that_refunds_outages()
    {
        var scope = "missing-" + Guid.NewGuid().ToString("N")[..8];
        var provider = new FakeOutbox(scope) { RefundsNotSent = true };
        var counts = new Dictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == OutboxTelemetry.MeterName) l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((i, v, tags, _) =>
        {
            foreach (var t in tags) if (t.Key == "scope" && t.Value as string == scope) lock (counts) counts[i.Name] = counts.GetValueOrDefault(i.Name) + v;
        });
        listener.Start();

        await SeedAsync(provider, Row());
        var transport = new ThrowingTransport(new TransportResourceMissingException("topic", "the topic does not exist"));
        await new OutboxBatchPublisher(provider, transport, new OutboxOptions { MaxAttempts = 1 }, NullLogger<OutboxBatchPublisher>.Instance).DispatchOnceAsync(default);
        Assert.Equal(1, counts["polytransit.outbox.poisoned"]);                   // a permanent cause keeps counting toward poison
        Assert.False(counts.ContainsKey("polytransit.outbox.retried"));
    }

    private sealed class ThrowingTransport(Exception failure) : IMessageTransport
    {
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
        public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) => throw failure;
    }

    private sealed class FailingFirstTransport(Func<bool> fail) : IMessageTransport
    {
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
        public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) => fail() ? throw new PublishRejectedException("nack") : Task.CompletedTask;
    }
}
