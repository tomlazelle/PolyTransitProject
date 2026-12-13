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

        // A producer span from another trace in the same process, standing in for a parallel test's publish: the trace filter below must ignore it.
        using (var foreignSource = new ActivitySource("PolyTransit.Client"))
        using (foreignSource.StartActivity("foreign publish", ActivityKind.Producer, parentContext: default)) { }

        Assert.True(await Raw.UntilAsync(() => TraceRecordingConsumer.Seen.Count >= 2, TimeSpan.FromSeconds(15)));
        Assert.All(TraceRecordingConsumer.Seen.Take(2), seen =>
        {
            Assert.Equal(traceId, seen.TraceId);          // the same trace on the first attempt and on the retry
            Assert.Equal("order-42", seen.Correlation);
        });
        // Both attempts' receive spans are children of the one publish span: the original headers are kept on retry.
        // The listener is process-wide and other test collections run in parallel (PT-902: another test's publish span made this
        // Single() fail on main), so only this test's own trace is examined.
        Assert.True(await Raw.UntilAsync(() => started.Count(a => a.TraceId.ToHexString() == traceId && a.Kind == ActivityKind.Consumer) >= 2, TimeSpan.FromSeconds(15)));
        var mine = started.Where(a => a.TraceId.ToHexString() == traceId).ToArray();
        var publish = Assert.Single(mine, a => a.Kind == ActivityKind.Producer && a.Source.Name == "PolyTransit.Client");
        Assert.Equal(2, mine.Count(a => a.Kind == ActivityKind.Consumer && a.ParentSpanId == publish.SpanId));
    }
}
