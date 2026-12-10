using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Bench.Cli;

/// <summary>C# implementation of bench.event:1.0 (bench/workloads.json).</summary>
[MessageContract("bench.event", Version = "1.0")]
public sealed record BenchEvent(Guid Id, int Seq, string Body);

/// <summary>The SDK consumer: runs whatever the scenario installed in <see cref="Hook"/>.</summary>
public sealed class BenchConsumer : IMessageConsumer<BenchEvent>
{
    public static Func<Task> Hook { get; set; } = () => Task.CompletedTask;
    public Task ConsumeAsync(MessageContext<BenchEvent> context, CancellationToken cancellationToken) => Hook();
}

public static class Scenarios
{
    private const string Exchange = "message.bench.event";   // protocol section 4: message.<contract-name>, durable fanout

    // ------------------------------------------------------------------------------------------------------- measuring

    /// <summary>Nearest-rank percentiles of per-message latencies in milliseconds.</summary>
    public static object? PercentilesOf(IReadOnlyCollection<double> ms) => Percentiles(ms);

    private static object? Percentiles(IReadOnlyCollection<double> ms)
    {
        if (ms.Count == 0) return null;
        var s = ms.OrderBy(x => x).ToArray();
        double Rank(double p) => Math.Round(s[Math.Min(s.Length - 1, Math.Max(0, (int)Math.Ceiling(p * s.Length / 100) - 1))], 3);
        return new { p50 = Rank(50), p95 = Rank(95), p99 = Rank(99), max = Math.Round(s[^1], 3) };
    }

    private static double Cpu() => Environment.CpuUsage.TotalTime.TotalSeconds;
    private static double PeakRssMb() { using var p = Process.GetCurrentProcess(); return Math.Round(p.PeakWorkingSet64 / 1048576.0, 1); }

    private static object Result(JsonElement parameters, int messages, long failures, double seconds, double cpu, IReadOnlyCollection<double> latencies) => new
    {
        @params = parameters, messages, failures, durationSec = Math.Round(seconds, 4),
        throughput = seconds > 0 ? Math.Round(messages / seconds, 1) : 0.0, latencyMs = Percentiles(latencies),
        cpuSec = Math.Round(cpu, 3), peakRssMb = PeakRssMb(),
    };

    private static double Ms(long ticks) => ticks * 1000.0 / Stopwatch.Frequency;

    private static string Payload(int seq, int size) => JsonSerializer.Serialize(new { id = Guid.NewGuid(), seq, body = new string('x', size) });

    private static Dictionary<string, object?>? QueueArgs(string queueType) =>
        queueType == "quorum" ? new() { ["x-queue-type"] = "quorum" } : null;   // classic = no argument, exactly like the SDK

    private static int[] Split(int total, int parts) => Enumerable.Range(0, parts).Select(i => total / parts + (i < total % parts ? 1 : 0)).ToArray();

    private static async Task<IConnection> ConnectAsync(Uri amqp) => await new ConnectionFactory { Uri = amqp }.CreateConnectionAsync();

    private static IHost Host(string app, Uri amqp, string registry, Action<MessagingOptions> configure, Action<RabbitMqOptions>? rabbit = null)
    {
        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder([]);
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddMessaging(options =>
        {
            options.ApplicationName = app;
            options.UseContractRegistry(registry);
            options.UseRabbitMq(r =>
            {
                r.Host = amqp.Host;
                r.Port = amqp.Port > 0 ? amqp.Port : 5672;
                r.VirtualHost = amqp.AbsolutePath.Length > 1 ? Uri.UnescapeDataString(amqp.AbsolutePath[1..]) : "/";
                var user = amqp.UserInfo.Split(':', 2);
                if (user[0].Length > 0) r.UserName = Uri.UnescapeDataString(user[0]);
                if (user.Length > 1) r.Password = Uri.UnescapeDataString(user[1]);
                rabbit?.Invoke(r);
            });
            configure(options);
        });
        return builder.Build();
    }

    private static async Task<uint> DepthAsync(IConnection conn, string queue)
    {
        await using var ch = await conn.CreateChannelAsync();   // a passive declare of a missing queue closes its channel
        return (await ch.QueueDeclarePassiveAsync(queue)).MessageCount;
    }

    private static async Task WaitDepthAsync(IConnection conn, string queue, int expected)
    {
        var deadline = DateTime.UtcNow.AddSeconds(120);
        uint depth = 0;
        while (DateTime.UtcNow < deadline)
        {
            depth = await DepthAsync(conn, queue);
            if (depth >= expected) return;
            await Task.Delay(100);
        }
        throw new InvalidOperationException($"{queue} holds {depth} of the {expected} messages it should have been filled with");
    }

    /// <summary>Drop a case's queue so it stops receiving the shared exchange's later traffic. Best effort: run.py also deletes by prefix.</summary>
    private static async Task DeleteQueueAsync(IConnection conn, string queue)
    {
        try { await using var ch = await conn.CreateChannelAsync(); await ch.QueueDeleteAsync(queue); }
        catch { /* ignored */ }
    }

    private static BasicProperties Props() => new() { ContentType = "application/json", DeliveryMode = DeliveryModes.Persistent, MessageId = Guid.NewGuid().ToString() };

    // ---------------------------------------------------------------------------------------------------- publish-confirm

    public static async Task<object> PublishConfirmAsync(string variant, JsonElement spec, JsonElement c, string name, Uri amqp, string registry)
    {
        var size = c.GetProperty("payloadBytes").GetInt32();
        var inFlight = c.GetProperty("inFlight").GetInt32();
        var queueType = c.GetProperty("queueType").GetString()!;
        var messages = spec.GetProperty("messages").GetInt32();
        var warmup = spec.GetProperty("warmup").GetInt32();
        var sink = $"{name}-sink";
        await using var conn = await ConnectAsync(amqp);
        IHost? host = null;
        try
        {
            await using var ch = await conn.CreateChannelAsync();
            await ch.QueueDeclareAsync(sink, durable: true, exclusive: false, autoDelete: false, arguments: QueueArgs(queueType));
            Func<int, Task> send;
            if (variant == "sdk")
            {
                await ch.ExchangeDeclareAsync(Exchange, ExchangeType.Fanout, durable: true);
                await ch.QueueBindAsync(sink, Exchange, "");
                host = Host(name, amqp, registry, o => o.AddPublisher<BenchEvent>());
                await host.StartAsync();
                var publisher = host.Services.GetRequiredService<IMessagePublisher>();
                send = seq => publisher.PublishAsync(new BenchEvent(Guid.NewGuid(), seq, new string('x', size)));
            }
            else
            {
                await ch.ExchangeDeclareAsync($"{name}-x", ExchangeType.Fanout, durable: true);
                await ch.QueueBindAsync(sink, $"{name}-x", "");
                var pub = await conn.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));
                send = async seq => await pub.BasicPublishAsync($"{name}-x", "", mandatory: false, Props(), Encoding.UTF8.GetBytes(Payload(seq, size)));
            }

            for (var i = 0; i < warmup; i++) await send(i);
            long failures = 0;
            var latencies = new ConcurrentBag<double>();
            var counts = Split(messages, inFlight);
            var offsets = counts.Select((_, i) => counts.Take(i).Sum()).ToArray();
            var cpu0 = Cpu();
            var t0 = Stopwatch.GetTimestamp();
            await Task.WhenAll(counts.Select((count, w) => Task.Run(async () =>
            {
                for (var i = 0; i < count; i++)
                {
                    var t = Stopwatch.GetTimestamp();
                    try { await send(offsets[w] + i); latencies.Add(Ms(Stopwatch.GetTimestamp() - t)); }
                    catch { Interlocked.Increment(ref failures); }
                }
            })));
            var seconds = (Stopwatch.GetTimestamp() - t0) / (double)Stopwatch.Frequency;
            return Result(c, messages, failures, seconds, Cpu() - cpu0, latencies);
        }
        finally
        {
            if (host is not null) { await host.StopAsync(); host.Dispose(); }
            await DeleteQueueAsync(conn, sink);
        }
    }

    // ------------------------------------------------------------------------------------------------ consume, concurrency

    public static async Task<object> ConsumeAsync(string variant, JsonElement spec, JsonElement c, string name, Uri amqp, string registry)
    {
        var size = c.GetProperty("payloadBytes").GetInt32();
        var prefetch = (ushort)c.GetProperty("prefetch").GetInt32();
        var handlerMs = c.GetProperty("handlerMs").GetInt32();
        var queueType = c.GetProperty("queueType").GetString()!;
        var messages = spec.GetProperty("messages").GetInt32();
        var queue = variant == "sdk" ? $"{name}.bench.event" : $"{name}-q";
        var exchange = variant == "sdk" ? Exchange : $"{name}-x";

        long done = 0, first = 0, last = 0, failures = 0;
        double cpu0 = 0, cpu1 = 0;
        var finished = new TaskCompletionSource();
        async Task Work()
        {
            var t = Stopwatch.GetTimestamp();
            if (Interlocked.CompareExchange(ref first, t, 0) == 0) cpu0 = Cpu();
            if (handlerMs > 0) await Task.Delay(handlerMs);
            var end = Stopwatch.GetTimestamp();
            long seen;
            while ((seen = Interlocked.Read(ref last)) < end && Interlocked.CompareExchange(ref last, end, seen) != seen) { }   // the latest end, whichever handler finishes last
            if (Interlocked.Increment(ref done) >= messages) { cpu1 = Cpu(); finished.TrySetResult(); }
        }
        async Task WaitDone()
        {
            if (await Task.WhenAny(finished.Task, Task.Delay(TimeSpan.FromSeconds(120))) != finished.Task)
                throw new TimeoutException($"only {Interlocked.Read(ref done)} of {messages} messages were handled in 120 s");
        }

        await using var conn = await ConnectAsync(amqp);
        try
        {
            await using (var ch = await conn.CreateChannelAsync())
            {
                await ch.ExchangeDeclareAsync(exchange, ExchangeType.Fanout, durable: true);
                await ch.QueueDeclareAsync(queue, durable: true, exclusive: false, autoDelete: false, arguments: QueueArgs(queueType));
                await ch.QueueBindAsync(queue, exchange, "");
            }

            // Fill the queue first, so the measured window contains only consuming.
            if (variant == "sdk")
            {
                using var pub = Host($"{name}-pub", amqp, registry, o => o.AddPublisher<BenchEvent>());
                await pub.StartAsync();
                var publisher = pub.Services.GetRequiredService<IMessagePublisher>();
                for (var i = 0; i < messages; i++) await publisher.PublishAsync(new BenchEvent(Guid.NewGuid(), i, new string('x', size)));
                await pub.StopAsync();
            }
            else
            {
                await using var pub = await conn.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));
                for (var i = 0; i < messages; i++) await pub.BasicPublishAsync(exchange, "", mandatory: false, Props(), Encoding.UTF8.GetBytes(Payload(i, size)));
            }
            await WaitDepthAsync(conn, queue, messages);

            if (variant == "sdk")
            {
                BenchConsumer.Hook = Work;
                using var host = Host(name, amqp, registry, o => o.AddConsumer<BenchEvent, BenchConsumer>(),
                    r => { r.PrefetchCount = prefetch; r.ConsumerConcurrency = prefetch; r.QueueType = queueType; });
                await host.StartAsync();
                try { await WaitDone(); } finally { await host.StopAsync(); }
            }
            else
            {
                await using var rch = await conn.CreateChannelAsync(new CreateChannelOptions(
                    publisherConfirmationsEnabled: false, publisherConfirmationTrackingEnabled: false, consumerDispatchConcurrency: prefetch));
                await rch.BasicQosAsync(0, prefetch, global: false);
                var consumer = new AsyncEventingBasicConsumer(rch);
                consumer.ReceivedAsync += async (_, ea) =>
                {
                    try { await Work(); await rch.BasicAckAsync(ea.DeliveryTag, multiple: false); }
                    catch { Interlocked.Increment(ref failures); await rch.BasicNackAsync(ea.DeliveryTag, false, false); }
                };
                var tag = await rch.BasicConsumeAsync(queue, autoAck: false, consumer);
                try { await WaitDone(); } finally { await rch.BasicCancelAsync(tag); }
            }

            // The window runs from the first handler's start to the last handler's end. Per-message latency is not reported: the queue is filled
            // beforehand, so a message's wait is the backlog, and the handler's own time is the configured handlerMs (docs/benchmarks.md).
            var window = Interlocked.Read(ref done) > 0 ? (Interlocked.Read(ref last) - first) / (double)Stopwatch.Frequency : 0.0;
            return Result(c, messages, failures + Math.Max(0, messages - Interlocked.Read(ref done)), window, cpu1 - cpu0, []);
        }
        finally
        {
            await DeleteQueueAsync(conn, queue);
        }
    }

    // ------------------------------------------------------------------------------------------------------- validation

    public static object Validation(string variant, JsonElement spec, JsonElement c, JsonElement schema)
    {
        var validator = JsonSchemaMessageValidator.Create(schema);
        var bytes = Encoding.UTF8.GetBytes(Payload(0, c.GetProperty("payloadBytes").GetInt32()));
        var validate = variant == "validate";
        bool Once()
        {
            if (validate) return validator.Validate(bytes).IsValid;   // parses and validates what arrived ...
            using var doc = JsonDocument.Parse(bytes);                 // ... the other variant only parses it
            return true;
        }
        var warmup = spec.GetProperty("warmup").GetInt32();
        var messages = spec.GetProperty("messages").GetInt32();
        for (var i = 0; i < warmup; i++) Once();
        long failures = 0;
        var latencies = new List<double>(messages);
        var cpu0 = Cpu();
        var t0 = Stopwatch.GetTimestamp();
        for (var i = 0; i < messages; i++)
        {
            var t = Stopwatch.GetTimestamp();
            if (!Once()) failures++;
            latencies.Add(Ms(Stopwatch.GetTimestamp() - t));
        }
        var seconds = (Stopwatch.GetTimestamp() - t0) / (double)Stopwatch.Frequency;
        return Result(c, messages, failures, seconds, Cpu() - cpu0, latencies);
    }
}
