using System.Diagnostics;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Runtime;
using PolyTransit.Transport;
using PolyTransit.ContractRegistry.Client.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Polly;
using Polly.Registry;
using Polly.Retry;

namespace PolyTransit.Client.Tests;

public class StartupRetryTests
{
    private static MessagingOptions Options(TimeSpan retry)
    {
        var o = new MessagingOptions { ApplicationName = "app", StartupRetryTimeout = retry };
        o.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();
        return o;
    }

    private static FakeRegistryClient Registry(int unavailableFirst = 0) =>
        new FakeRegistryClient { UnavailableFirst = unavailableFirst }.Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);

    private static MessagingRuntime Runtime(MessagingOptions o, FakeRegistryClient r, FakeTransport? t = null) =>
        new(o, r, NullLogger<MessagingRuntime>.Instance, t);

    [Fact]
    public async Task Registry_that_is_still_booting_is_waited_for()
    {
        var registry = Registry(unavailableFirst: 3);
        var rt = Runtime(Options(TimeSpan.FromSeconds(10)), registry);
        await rt.StartAsync(default);
        Assert.Equal(MessagingRuntimeState.Ready, rt.State);
        Assert.Equal(4, registry.Calls);
    }

    [Fact]
    public async Task Broker_that_is_still_booting_is_waited_for()
    {
        var transport = new FakeTransport { UnavailableFirst = 2 };
        var rt = Runtime(Options(TimeSpan.FromSeconds(10)), Registry(), transport);
        await rt.StartAsync(default);
        Assert.Equal(MessagingRuntimeState.Ready, rt.State);
        Assert.Equal(3, transport.StartAttempts);
    }

    [Fact]
    public async Task Default_is_fail_fast_with_no_retry()
    {
        var registry = Registry(unavailableFirst: 1);
        var rt = Runtime(Options(TimeSpan.Zero), registry);
        await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        Assert.Equal(1, registry.Calls);
    }

    [Fact]
    public async Task A_dependency_that_never_comes_up_fails_once_the_window_closes()
    {
        var registry = Registry(unavailableFirst: int.MaxValue);
        var rt = Runtime(Options(TimeSpan.FromSeconds(1.5)), registry);
        var clock = Stopwatch.StartNew();

        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));

        Assert.Contains("Contract Registry is unavailable.", ex.Message);
        Assert.InRange(clock.Elapsed.TotalSeconds, 1.0, 5.0);   // waited, but did not hang
        Assert.True(registry.Calls > 2);
        Assert.Equal(MessagingRuntimeState.Faulted, rt.State);
    }

    [Fact]
    public async Task Permanent_failures_are_never_retried()
    {
        var registry = new FakeRegistryClient();              // contract simply does not exist
        var rt = Runtime(Options(TimeSpan.FromSeconds(30)), registry);
        var clock = Stopwatch.StartNew();

        await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));

        Assert.Equal(1, registry.Calls);
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task Non_connection_transport_errors_are_not_retried()
    {
        var transport = new FakeTransport { FailOnStart = new InvalidOperationException("bad configuration") };
        var rt = Runtime(Options(TimeSpan.FromSeconds(30)), Registry(), transport);
        await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        Assert.Equal(1, transport.StartAttempts);
    }

    [Fact]
    public async Task Cancellation_interrupts_the_wait()
    {
        var rt = Runtime(Options(TimeSpan.FromSeconds(60)), Registry(unavailableFirst: int.MaxValue));
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(400));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => rt.StartAsync(cts.Token));
        Assert.Equal(MessagingRuntimeState.Faulted, rt.State);
    }

    // ---- the pipeline is replaceable through the standard Polly / Microsoft.Extensions.Resilience DI model ----

    private static MessagingRuntime RuntimeWith(
        MessagingOptions o, FakeRegistryClient r, Action<ResiliencePipelineBuilder> configure, FakeTransport? t = null)
    {
        var services = new ServiceCollection();
        services.AddResiliencePipeline(MessagingResilience.StartupPipelineKey, configure);
        var provider = services.BuildServiceProvider().GetRequiredService<ResiliencePipelineProvider<string>>();
        return new MessagingRuntime(o, r, NullLogger<MessagingRuntime>.Instance, t, null, provider);
    }

    [Fact]
    public async Task An_application_registered_pipeline_replaces_the_default()
    {
        // StartupRetryTimeout is zero, so the default pipeline would fail fast; the custom one retries twice instead.
        var registry = Registry(unavailableFirst: 2);
        var rt = RuntimeWith(Options(TimeSpan.Zero), registry, b => b.AddRetry(new RetryStrategyOptions
        {
            ShouldHandle = new PredicateBuilder().Handle<Exception>(MessagingResilience.IsTransientStartupFailure),
            MaxRetryAttempts = 2,
            Delay = TimeSpan.FromMilliseconds(10),
        }));

        await rt.StartAsync(default);

        Assert.Equal(MessagingRuntimeState.Ready, rt.State);
        Assert.Equal(3, registry.Calls);
    }

    [Fact]
    public async Task A_custom_pipeline_also_governs_the_transport_connection()
    {
        var transport = new FakeTransport { UnavailableFirst = 1 };
        var rt = RuntimeWith(Options(TimeSpan.Zero), Registry(), b => b.AddRetry(new RetryStrategyOptions
        {
            ShouldHandle = new PredicateBuilder().Handle<Exception>(MessagingResilience.IsTransientStartupFailure),
            MaxRetryAttempts = 1,
            Delay = TimeSpan.FromMilliseconds(10),
        }), transport);

        await rt.StartAsync(default);

        Assert.Equal(2, transport.StartAttempts);
    }

    [Fact]
    public async Task A_custom_pipeline_that_gives_up_still_fails_startup_with_the_real_reason()
    {
        var rt = RuntimeWith(Options(TimeSpan.Zero), Registry(unavailableFirst: int.MaxValue), b => b.AddRetry(new RetryStrategyOptions
        {
            ShouldHandle = new PredicateBuilder().Handle<Exception>(MessagingResilience.IsTransientStartupFailure),
            MaxRetryAttempts = 1,
            Delay = TimeSpan.FromMilliseconds(10),
        }));

        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        Assert.Contains("Contract Registry is unavailable.", ex.Message);
    }

    [Fact]
    public void Only_not_reachable_yet_failures_are_classified_as_transient()
    {
        Assert.True(MessagingResilience.IsTransientStartupFailure(new ContractRegistryUnavailableException("x")));
        Assert.True(MessagingResilience.IsTransientStartupFailure(new TransportUnavailableException("x")));
        Assert.False(MessagingResilience.IsTransientStartupFailure(new MalformedContractException("x")));
        Assert.False(MessagingResilience.IsTransientStartupFailure(new InvalidOperationException("x")));
        Assert.False(MessagingResilience.IsTransientStartupFailure(new OperationCanceledException()));
    }

    [Fact]
    public async Task Without_a_registered_pipeline_the_options_based_default_applies()
    {
        // Provider exists (the app uses Polly) but has no polytransit-startup pipeline: fall back to the default.
        var services = new ServiceCollection();
        services.AddResiliencePipeline("something-else", b => b.AddTimeout(TimeSpan.FromSeconds(1)));
        var provider = services.BuildServiceProvider().GetRequiredService<ResiliencePipelineProvider<string>>();
        var registry = Registry(unavailableFirst: 2);
        var rt = new MessagingRuntime(Options(TimeSpan.FromSeconds(10)), registry,
            NullLogger<MessagingRuntime>.Instance, null, null, provider);

        await rt.StartAsync(default);

        Assert.Equal(3, registry.Calls);
    }
}
