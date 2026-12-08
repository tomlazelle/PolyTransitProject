using System.Diagnostics;
using System.Text;
using PolyTransit.Client.Configuration;
using PolyTransit.Publishing;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// Failure behaviour against a real broker: connection loss, outage, slow start, shutdown, retries, concurrency.
/// Tests that disturb the broker always restore it, because the container is shared.
/// </summary>
[Collection("rabbit")]
public class RabbitMqResilienceTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>, IAsyncLifetime
{
    private const string Contract = "orders.order-submitted";
    private static readonly TimeSpan Fast = TimeSpan.FromMilliseconds(300);
    private readonly List<IAsyncDisposable> _cleanup = [];
    private IConnection _raw = null!;

    public async Task InitializeAsync() => _raw = await rabbit.OpenRawConnectionAsync();

    public async Task DisposeAsync()
    {
        foreach (var c in _cleanup) await c.DisposeAsync();
        try { await _raw.CloseAsync(); } catch { /* the broker may have been restarted under it */ }
    }

    private async Task<TestApp> ConsumerAsync(
        Received? received = null, string? name = null, Action<MessagingOptions>? options = null,
        Action<PolyTransit.RabbitMQ.Configuration.RabbitMqOptions>? tune = null)
    {
        var app = await TestApp.StartAsync(registry, rabbit, "consumer", o =>
        {
            o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>();
            options?.Invoke(o);
        }, received, name, r => { r.NetworkRecoveryInterval = Fast; tune?.Invoke(r); });
        _cleanup.Add(app);
        return app;
    }

    private async Task<TestApp> ProducerAsync()
    {
        var app = await TestApp.StartAsync(registry, rabbit, "producer", o => o.AddPublisher<OrderSubmitted>(),
            tune: r => r.NetworkRecoveryInterval = Fast);
        _cleanup.Add(app);
        return app;
    }

    private static Task PublishAsync(TestApp producer, Guid? orderId = null) =>
        producer.Services.GetRequiredService<IMessagePublisher>()
            .PublishAsync(new OrderSubmitted(orderId ?? Guid.NewGuid(), 1m, DateTimeOffset.UtcNow));

    private static bool Connected(TestApp app) => ((ITransportStatus)app.Services.GetRequiredService<IMessageTransport>()).IsConnected;

    private async Task<uint> CountAsync(string queue)
    {
        await using var ch = await _raw.CreateChannelAsync();
        return (await ch.QueueDeclarePassiveAsync(queue)).MessageCount;
    }

    /// <summary>Stops the broker application (connections drop, port stays), runs <paramref name="during"/>, always restarts it.</summary>
    private async Task WithBrokerDownAsync(Func<Task> during)
    {
        await rabbit.CtlAsync("stop_app");
        try { await during(); }
        finally { await rabbit.CtlAsync("start_app"); }
    }

    // ---- connection loss ---------------------------------------------------------------------------------------

    [Fact]
    public async Task Producer_and_consumer_survive_every_connection_being_killed()
    {
        var consumer = await ConsumerAsync();
        var producer = await ProducerAsync();
        await PublishAsync(producer);
        Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Count == 1, TimeSpan.FromSeconds(10)));

        await rabbit.CtlAsync("close_all_connections", "simulated network failure");

        Assert.True(await Raw.UntilAsync(() => Connected(producer) && Connected(consumer), TimeSpan.FromSeconds(30)),
            "connections did not recover");
        var second = Guid.NewGuid();
        await PublishAsync(producer, second);
        Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Count == 2, TimeSpan.FromSeconds(15)));
        Assert.Equal(second, consumer.Received.Messages.Last().Message.OrderId);
    }

    [Fact]
    public async Task During_a_broker_outage_publishing_fails_fast_health_reports_it_and_everything_recovers()
    {
        var consumer = await ConsumerAsync();
        var producer = await ProducerAsync();
        var health = new PolyTransit.Client.Hosting.MessagingHealthCheck(
            producer.Services.GetRequiredService<PolyTransit.Client.Runtime.MessagingRuntime>(),
            producer.Services.GetRequiredService<IMessageTransport>());

        await WithBrokerDownAsync(async () =>
        {
            Assert.True(await Raw.UntilAsync(() => !Connected(producer), TimeSpan.FromSeconds(15)), "outage was not detected");

            var clock = Stopwatch.StartNew();
            await Assert.ThrowsAnyAsync<Exception>(() => PublishAsync(producer));
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(10), $"publish hung for {clock.Elapsed}");

            var report = await health.CheckHealthAsync(new Microsoft.Extensions.Diagnostics.HealthChecks.HealthCheckContext());
            Assert.Equal(Microsoft.Extensions.Diagnostics.HealthChecks.HealthStatus.Unhealthy, report.Status);
        });

        Assert.True(await Raw.UntilAsync(() => Connected(producer) && Connected(consumer), TimeSpan.FromSeconds(60)),
            "did not recover after the broker came back");
        Assert.Equal(Microsoft.Extensions.Diagnostics.HealthChecks.HealthStatus.Healthy,
            (await health.CheckHealthAsync(new Microsoft.Extensions.Diagnostics.HealthChecks.HealthCheckContext())).Status);

        var orderId = Guid.NewGuid();
        await PublishAsync(producer, orderId);
        Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == orderId),
            TimeSpan.FromSeconds(15)));
    }

    [Fact]
    public async Task Publishes_in_flight_when_the_connection_dies_settle_promptly_instead_of_waiting_for_the_confirm_timeout()
    {
        var producer = await ProducerAsync();
        var worst = TimeSpan.Zero;
        var failures = 0;
        var successes = 0;
        var unclassified = new System.Collections.Concurrent.ConcurrentBag<string>();
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(4));

        async Task Worker()
        {
            while (!stop.IsCancellationRequested)
            {
                var clock = Stopwatch.StartNew();
                try { await PublishAsync(producer); Interlocked.Increment(ref successes); }
                catch (Exception ex)
                {
                    Interlocked.Increment(ref failures);
                    // Every failure must be classified: "not sent" or "outcome unknown", never a bare transport exception.
                    if (ex is not PolyTransit.Transport.TransportUnavailableException) unclassified.Add(ex.GetType().Name);
                    await Task.Delay(50);
                }
                lock (this) worst = clock.Elapsed > worst ? clock.Elapsed : worst;
            }
        }

        var workers = Enumerable.Range(0, 8).Select(_ => Task.Run(Worker)).ToArray();
        await Task.Delay(500);
        await rabbit.CtlAsync("close_all_connections", "kill mid-stream");
        await Task.WhenAll(workers).WaitAsync(TimeSpan.FromSeconds(60));

        Assert.True(unclassified.IsEmpty, $"publish failures must be TransportUnavailable/OutcomeUnknown, got: {string.Join(", ", unclassified.Distinct())}");
        // The confirm timeout is 30s: an in-flight publish that waited for it would show up here.
        Assert.True(worst < TimeSpan.FromSeconds(10), $"a publish took {worst} to settle after the connection died");
        Assert.True(successes > 0);

        Assert.True(await Raw.UntilAsync(() => Connected(producer), TimeSpan.FromSeconds(30)));
        await PublishAsync(producer);   // and it is usable again
    }

    [Fact]
    public async Task Startup_waits_for_a_broker_that_is_still_booting()
    {
        TestApp? app = null;
        await WithBrokerDownAsync(async () =>
        {
            var starting = TestApp.StartAsync(registry, rabbit, "late", o =>
            {
                o.StartupRetryTimeout = TimeSpan.FromSeconds(60);
                o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>();
            }, tune: r => { r.ConnectionTimeout = TimeSpan.FromSeconds(3); r.NetworkRecoveryInterval = Fast; });

            await Task.Delay(TimeSpan.FromSeconds(3));
            Assert.False(starting.IsCompleted, "startup should still be waiting for the broker");

            await rabbit.CtlAsync("start_app");       // the broker "finishes booting"
            app = await starting.WaitAsync(TimeSpan.FromSeconds(60));
        });
        _cleanup.Add(app!);

        Assert.True(Connected(app!));
    }

    [Fact]
    public async Task Startup_without_a_retry_window_still_fails_fast_when_the_broker_is_down()
    {
        await WithBrokerDownAsync(async () =>
        {
            var clock = Stopwatch.StartNew();
            await Assert.ThrowsAnyAsync<Exception>(() => TestApp.StartAsync(registry, rabbit, "fail", o =>
                o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>(), tune: r => r.ConnectionTimeout = TimeSpan.FromSeconds(3)));
            Assert.True(clock.Elapsed < TimeSpan.FromSeconds(15));
            await Task.CompletedTask;
        });
    }

    // ---- shutdown ----------------------------------------------------------------------------------------------

    [Fact]
    public async Task Shutdown_lets_an_in_flight_message_finish_and_acknowledges_it()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new Received { Gate = gate };
        var consumer = await ConsumerAsync(received);
        await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(), Raw.Headers());
        Assert.True(await Raw.UntilAsync(() => received.Entered == 1, TimeSpan.FromSeconds(10)));

        var stopping = consumer.StopAsync();
        await Task.Delay(700);
        Assert.False(stopping.IsCompleted, "shutdown must wait for the in-flight message");

        gate.SetResult();
        await stopping.WaitAsync(TimeSpan.FromSeconds(15));

        Assert.Single(received.Messages);                                   // it completed
        Assert.Equal(0u, await CountAsync($"{consumer.Name}.{Contract}"));   // acked, not left for redelivery
        Assert.Equal(1, received.Attempts);
    }

    [Fact]
    public async Task Shutdown_past_the_timeout_cancels_the_handler_and_the_message_is_redelivered()
    {
        var received = new Received { Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
        var first = await ConsumerAsync(received, tune: r => r.ShutdownTimeout = TimeSpan.FromMilliseconds(500));
        await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(), Raw.Headers());
        Assert.True(await Raw.UntilAsync(() => received.Entered == 1, TimeSpan.FromSeconds(10)));

        var clock = Stopwatch.StartNew();
        await first.StopAsync().WaitAsync(TimeSpan.FromSeconds(15));
        Assert.True(clock.Elapsed < TimeSpan.FromSeconds(10), "shutdown must not hang on a stuck handler");
        Assert.Empty(received.Messages);

        // The same application comes back (e.g. a rolling restart) and gets the message again.
        var second = await ConsumerAsync(name: first.Name);
        Assert.True(await Raw.UntilAsync(() => !second.Received.Messages.IsEmpty, TimeSpan.FromSeconds(15)),
            "the unacknowledged message was lost");
    }

    // ---- bounded retries ---------------------------------------------------------------------------------------

    [Fact]
    public async Task A_consumer_that_always_throws_is_retried_a_bounded_number_of_times_then_moved_to_the_error_queue()
    {
        var received = new Received { FailFirst = int.MaxValue };
        var consumer = await ConsumerAsync(received, options: o => o.MaxConsumerAttempts = 3);
        var body = Raw.ValidEnvelope();

        await Raw.PublishAsync(_raw, Contract, body, Raw.Headers());

        var errorQueue = $"{consumer.Name}.{Contract}._error";
        var channel = await _raw.CreateChannelAsync();
        _cleanup.Add(new Closer(channel));
        var failed = await Raw.WaitForAsync(channel, errorQueue, TimeSpan.FromSeconds(15));

        Assert.NotNull(failed);
        Assert.Equal(body, Encoding.UTF8.GetString(failed.Body.Span));                       // original body preserved
        string H(string k) => Encoding.UTF8.GetString((byte[])failed.BasicProperties.Headers![k]!);
        Assert.Equal("2", H("x-retry-count"));                                                // 2 retries after the 1st attempt
        Assert.Contains("attempt 3", H("x-error-reason"));
        Assert.Equal(consumer.Name, H("x-error-consumer"));
        Assert.True(DateTimeOffset.TryParse(H("x-error-timestamp"), out _));
        Assert.Equal("1", H("x-messaging-protocol-version"));                                 // original headers kept

        await Task.Delay(500);
        Assert.Equal(3, received.Attempts);                                                   // exactly the bound, no loop
        Assert.Equal(0u, await CountAsync($"{consumer.Name}.{Contract}"));
        Assert.Equal(0u, await CountAsync($"{consumer.Name}.{Contract}._invalid"));           // not a contract problem
    }

    [Fact]
    public async Task Retries_wait_in_the_broker_for_the_configured_delay_and_the_message_comes_back_unchanged()
    {
        var received = new Received { FailFirst = 1 };
        var consumer = await ConsumerAsync(received, options: o =>
        {
            o.RetryInitialDelay = TimeSpan.FromSeconds(2);
            o.RetryMaxDelay = TimeSpan.FromSeconds(2);
            o.RetryJitter = false;
        });
        var started = DateTimeOffset.UtcNow;

        await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(), Raw.Headers());

        Assert.True(await Raw.UntilAsync(() => received.Messages.Count == 1, TimeSpan.FromSeconds(15)));
        Assert.True(DateTimeOffset.UtcNow - started >= TimeSpan.FromSeconds(1.8), "the retry must not arrive before the delay");
        Assert.Equal(2, received.Attempts);
        Assert.Equal(0u, await CountAsync($"{consumer.Name}.{Contract}._retry.2000"));
    }

    [Fact]
    public async Task A_message_that_fails_twice_then_succeeds_is_delivered_once_with_no_error_queue_entry()
    {
        var received = new Received { FailFirst = 2 };
        var consumer = await ConsumerAsync(received, options: o => o.MaxConsumerAttempts = 5);

        await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(), Raw.Headers());

        Assert.True(await Raw.UntilAsync(() => received.Messages.Count == 1, TimeSpan.FromSeconds(15)));
        Assert.Equal(3, received.Attempts);
        Assert.Equal(0u, await CountAsync($"{consumer.Name}.{Contract}._error"));
    }

    // ---- throughput --------------------------------------------------------------------------------------------

    [Fact]
    public async Task Consumer_concurrency_is_configurable_and_defaults_to_one_at_a_time()
    {
        var sequential = new Received { HandlerDelay = TimeSpan.FromMilliseconds(200) };
        var one = await ConsumerAsync(sequential);
        var parallel = new Received { HandlerDelay = TimeSpan.FromMilliseconds(200) };
        var four = await ConsumerAsync(parallel, tune: r => r.ConsumerConcurrency = 4);

        for (var i = 0; i < 8; i++) await Raw.PublishAsync(_raw, Contract, Raw.ValidEnvelope(), Raw.Headers());

        Assert.True(await Raw.UntilAsync(() => sequential.Messages.Count == 8 && parallel.Messages.Count == 8, TimeSpan.FromSeconds(30)));
        Assert.Equal(1, sequential.MaxConcurrent);
        Assert.InRange(parallel.MaxConcurrent, 2, 4);
        _ = one; _ = four;
    }

    [Fact]
    public async Task Many_concurrent_publishes_are_confirmed_and_all_arrive()
    {
        var producer = await ProducerAsync();
        var channel = await _raw.CreateChannelAsync();
        _cleanup.Add(new Closer(channel));
        var queue = (await channel.QueueDeclareAsync(exclusive: true)).QueueName;
        await channel.QueueBindAsync(queue, $"message.{Contract}", string.Empty);

        const int count = 500;
        var clock = Stopwatch.StartNew();
        await Task.WhenAll(Enumerable.Range(0, count).Select(_ => PublishAsync(producer)));
        var published = clock.Elapsed;

        var received = 0;
        while (received < count && await Raw.WaitForAsync(channel, queue, TimeSpan.FromSeconds(5)) is not null) received++;
        Assert.Equal(count, received);
        Assert.True(published < TimeSpan.FromSeconds(30), $"{count} confirmed publishes took {published}");
        Console.WriteLine($"{count} confirmed publishes in {published.TotalMilliseconds:0} ms ({count / published.TotalSeconds:0} msg/s)");
    }

    private sealed class Closer(IChannel channel) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            try { await channel.CloseAsync(); } catch { /* best-effort */ }
        }
    }
}
