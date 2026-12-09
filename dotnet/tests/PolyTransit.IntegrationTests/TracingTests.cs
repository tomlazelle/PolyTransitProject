using System.Collections.Concurrent;
using System.Diagnostics;
using PolyTransit.Client.Configuration;
using PolyTransit.Consumers;
using PolyTransit.Publishing;
using Microsoft.Extensions.DependencyInjection;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>Records what each delivery attempt saw: the ambient trace, the correlation ids.</summary>
public sealed class TraceRecordingConsumer : IMessageConsumer<OrderSubmitted>
{
    public static readonly ConcurrentQueue<(string? TraceId, string? ParentSpanId, string? Correlation, string? Causation, int Attempt)> Seen = new();
    public static int Calls;

    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken cancellationToken)
    {
        var attempt = Interlocked.Increment(ref Calls);
        var activity = Activity.Current;
        Seen.Enqueue((activity?.TraceId.ToHexString(), activity?.ParentSpanId.ToHexString(), context.CorrelationId, context.CausationId, attempt));
        if (attempt == 1) throw new InvalidOperationException("first attempt fails so the message is retried through the broker");
        return Task.CompletedTask;
    }
}

/// <summary>Trace context and correlation across a real broker, including a retry (docs/observability.md).</summary>
[Collection("rabbit")]
public class TracingTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>
{
    [Fact]
    public async Task A_trace_and_the_correlation_id_survive_the_broker_and_a_retry()
    {
        while (TraceRecordingConsumer.Seen.TryDequeue(out _)) { }
        Interlocked.Exchange(ref TraceRecordingConsumer.Calls, 0);
        var started = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name is "PolyTransit.Client" or "tests.caller",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStarted = started.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);
        using var caller = new ActivitySource("tests.caller");

        await using var consumer = await TestApp.StartAsync(registry, rabbit, "trace-c", o =>
        {
            o.RetryInitialDelay = TimeSpan.Zero;   // straight back onto the queue: the test is about the headers, not the delay
            o.AddConsumer<OrderSubmitted, TraceRecordingConsumer>();
        });
        await using var producer = await TestApp.StartAsync(registry, rabbit, "trace-p", o => o.AddPublisher<OrderSubmitted>());

        string traceId;
        using (var root = caller.StartActivity("request")!)
        {
            traceId = root.TraceId.ToHexString();
            await producer.Services.GetRequiredService<IMessagePublisher>().PublishAsync(
                new OrderSubmitted(Guid.NewGuid(), 10m, DateTimeOffset.UtcNow), new PublishOptions { CorrelationId = "order-42" });
        }

        Assert.True(await Raw.UntilAsync(() => TraceRecordingConsumer.Seen.Count >= 2, TimeSpan.FromSeconds(15)));
        Assert.All(TraceRecordingConsumer.Seen.Take(2), seen =>
        {
            Assert.Equal(traceId, seen.TraceId);          // the same trace on the first attempt and on the retry
            Assert.Equal("order-42", seen.Correlation);
        });
        // Both attempts' receive spans are children of the one publish span: the original headers are kept on retry.
        var publish = Assert.Single(started, a => a.Kind == ActivityKind.Producer);
        Assert.Equal(2, started.Count(a => a.Kind == ActivityKind.Consumer && a.ParentSpanId == publish.SpanId));
    }
}
