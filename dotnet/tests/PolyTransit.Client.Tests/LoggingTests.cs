using System.Text;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Consuming;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.Contracts;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Client.Tests;

public sealed class CapturingLoggerFactory : ILoggerFactory, ILoggerProvider
{
    public List<string> Lines { get; } = [];
    public ILogger CreateLogger(string categoryName) => new Capture(Lines);
    public void AddProvider(ILoggerProvider provider) { }
    public void Dispose() { }

    private sealed class Capture(List<string> lines) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel level, EventId id, TState state, Exception? ex, Func<TState, Exception?, string> fmt)
        {
            lock (lines)
            {
                lines.Add(fmt(state, ex));
                if (ex is not null) lines.Add(ex.ToString());
                if (state is IEnumerable<KeyValuePair<string, object?>> kvs)
                    lines.AddRange(kvs.Select(kv => $"{kv.Key}={kv.Value}"));
            }
        }
    }
}

/// <summary>Spec section 41: never log entire payloads by default; use message ids and contract identities.</summary>
public class LoggingTests
{
    private const string Marker = "987654.321";
    private static readonly Guid OrderId = Guid.Parse("f779d3b7-7792-4e25-b93f-90eac0658ef4");

    [Fact]
    public async Task Publish_and_every_consume_outcome_log_ids_and_contracts_but_never_payload_values()
    {
        var logs = new CapturingLoggerFactory();
        var registry = new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
        var options = new MessagingOptions { ApplicationName = "app" };
        options.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();
        var transport = new FakeTransport();
        var runtime = new MessagingRuntime(options, registry, new LoggerAdapter<MessagingRuntime>(logs), transport);
        await runtime.StartAsync(default);

        // publish
        var publisher = new MessagePublisher(runtime, options, new SystemTextJsonMessageSerializer(), transport,
            new LoggerAdapter<MessagePublisher>(logs));
        await publisher.PublishAsync(new OrderSubmitted(OrderId, decimal.Parse(Marker, System.Globalization.CultureInfo.InvariantCulture), DateTimeOffset.UtcNow));

        // consume: ok / invalid payload / undeserializable / consumer throws
        var recorder = new Recorder();
        var services = new ServiceCollection().AddSingleton(recorder).AddScoped<RecordingConsumer>().BuildServiceProvider();
        var descriptor = new ContractDescriptor(new ContractIdentity("orders.order-submitted", "1.0"), "json-schema", "2020-12", "h",
            JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted)));
        var handler = new ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer>(
            descriptor, ConsumerFailureBehavior.Retry, 5, new SystemTextJsonMessageSerializer(),
            services.GetRequiredService<IServiceScopeFactory>(), logs.CreateLogger("c"));

        string Env(string payload) => $$"""
            {"messageId":"a55d10e8-c722-41e8-970a-4e693640ce3d","messageType":"orders.order-submitted","contractVersion":"1.0",
             "timestamp":"2026-10-02T20:30:00Z","source":"p","payload":{{payload}}}
            """;
        var headers = new Dictionary<string, string> { ["x-messaging-protocol-version"] = "1" };
        InboundTransportMessage Msg(string body) => new(Encoding.UTF8.GetBytes(body), headers);

        await handler.HandleAsync(Msg(Env($$"""{"orderId":"{{OrderId}}","total":{{Marker}},"submittedAt":"2026-10-02T20:30:00Z"}""")), default);
        await handler.HandleAsync(Msg(Env($$"""{"orderId":"nope","total":{{Marker}},"submittedAt":"2026-10-02T20:30:00Z"}""")), default);
        await handler.HandleAsync(Msg(Env($$"""{"orderId":"{{OrderId}}","total":{{Marker}},"submittedAt":"2026-10-02T20:30:00Z","extra":"{{Marker}}"}""")), default);
        recorder.Throw = new InvalidOperationException("consumer blew up");
        await handler.HandleAsync(Msg(Env($$"""{"orderId":"{{OrderId}}","total":{{Marker}},"submittedAt":"2026-10-02T20:30:00Z"}""")), default);

        var all = string.Join("\n", logs.Lines);
        Assert.NotEmpty(logs.Lines);
        Assert.DoesNotContain(Marker, all);                                  // no payload values
        Assert.DoesNotContain(OrderId.ToString(), all);                      // not even payload ids
        Assert.DoesNotContain("submittedAt", all);                           // no payload structure
        Assert.Contains("orders.order-submitted:1.0", all);                  // contract identity is logged
        Assert.Contains("a55d10e8-c722-41e8-970a-4e693640ce3d", all);        // message id is logged
    }

    private sealed class LoggerAdapter<T>(CapturingLoggerFactory f) : ILogger<T>
    {
        private readonly ILogger _inner = f.CreateLogger(typeof(T).Name);
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel l, EventId e, TState s, Exception? x, Func<TState, Exception?, string> fmt) =>
            _inner.Log(l, e, s, x, fmt);
    }
}
