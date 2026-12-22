using System.Diagnostics;
using System.Text;
using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Consuming;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.Client.Tests;

/// <summary>Spans are process-wide, so these tests never run beside others that publish or consume.</summary>
[CollectionDefinition("tracing", DisableParallelization = true)]
public sealed class TracingCollection;

/// <summary>Correlation, causation and trace propagation (docs/observability.md).</summary>
[Collection("tracing")]
public class TracingTests
{
    private const string Secret = "S3CR3T-card-4111111111111111";
    private static readonly string Root = FindRoot();

    private static string FindRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, "conformance"))) return Path.Combine(dir.FullName, "conformance", "tracing");
        throw new DirectoryNotFoundException("conformance directory not found");
    }

    /// <summary>Records every span of the SDK's source (and a test source used to start a "caller" trace).</summary>
    private sealed class Spans : IDisposable
    {
        public const string CallerName = "PolyTransit.Tests.Caller";
        public static readonly ActivitySource Caller = new(CallerName);
        private readonly ActivityListener _listener;
        public List<Activity> Stopped { get; } = [];

        public Spans(bool sdk = true)
        {
            _listener = new ActivityListener
            {
                ShouldListenTo = s => s.Name == CallerName || (sdk && s.Name == MessagingRuntime.ActivitySourceName),
                Sample = (ref ActivityCreationOptions<ActivityContext> o) =>   // honours the parent's sampled flag, like the default OpenTelemetry sampler
                    o.Parent != default && !o.Parent.TraceFlags.HasFlag(ActivityTraceFlags.Recorded)
                        ? ActivitySamplingResult.PropagationData : ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = a => { lock (Stopped) Stopped.Add(a); },
            };
            ActivitySource.AddActivityListener(_listener);
        }

        public Activity[] Sdk => [.. Stopped.Where(a => a.Source.Name == MessagingRuntime.ActivitySourceName)];
        public Activity One(ActivityKind kind) => Assert.Single(Sdk, a => a.Kind == kind);
        public void Dispose() => _listener.Dispose();
    }

    // ---- conformance: traceparent -------------------------------------------------------------------------------------------

    public static TheoryData<string> TraceparentCases()
    {
        var data = new TheoryData<string>();
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "traceparent.json")));
        foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray()) data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    [Theory]
    [MemberData(nameof(TraceparentCases))]
    public async Task Traceparent_vector(string name)
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "traceparent.json")));
        var c = doc.RootElement.GetProperty("cases").EnumerateArray().Single(x => x.GetProperty("name").GetString() == name);
        var header = c.GetProperty("header").GetString();

        using var spans = new Spans();
        var harness = new Harness();
        var headers = new Dictionary<string, string> { ["x-messaging-protocol-version"] = "1" };
        if (header is not null) headers["traceparent"] = header;
        var result = await harness.Handler().HandleAsync(Harness.Delivery(headers: headers), default);

        // Whatever the header says, the message is processed normally.
        Assert.Equal(InboundDisposition.Ack, result.Disposition);
        var process = spans.One(ActivityKind.Consumer);
        if (c.GetProperty("valid").GetBoolean())
        {
            Assert.Equal(c.GetProperty("traceId").GetString(), process.TraceId.ToHexString());
            Assert.Equal(c.GetProperty("parentId").GetString(), process.ParentSpanId.ToHexString());
            Assert.Equal(c.GetProperty("sampled").GetBoolean(), process.ActivityTraceFlags.HasFlag(ActivityTraceFlags.Recorded));
        }
        else
        {
            Assert.Equal(default, process.ParentSpanId);   // a new trace, not a child of anything
        }
    }

    // ---- conformance: correlation ------------------------------------------------------------------------------------------

    public static TheoryData<string> CorrelationCases()
    {
        var data = new TheoryData<string>();
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "correlation.json")));
        foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray()) data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    private static string? Str(JsonElement e, string name) =>
        e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    [Theory]
    [MemberData(nameof(CorrelationCases))]
    public void Correlation_vector(string name)
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "correlation.json")));
        var c = doc.RootElement.GetProperty("cases").EnumerateArray().Single(x => x.GetProperty("name").GetString() == name);
        CurrentMessage? inbound = c.GetProperty("inbound") is { ValueKind: JsonValueKind.Object } i
            ? new CurrentMessage(Guid.Parse(i.GetProperty("messageId").GetString()!), Str(i, "correlationId"), null) : null;
        var explicitValues = c.GetProperty("explicit");

        var (correlation, causation) = CorrelationRules.Resolve(inbound, Str(explicitValues, "correlationId"), Str(explicitValues, "causationId"));

        var expect = c.GetProperty("expect");
        Assert.Equal(Str(expect, "correlationId"), correlation);
        Assert.Equal(Str(expect, "causationId"), causation);
    }

    // ---- publishing --------------------------------------------------------------------------------------------------------

    private sealed class Named(string provider) : ITransportCapabilities
    {
        public string Provider { get; } = provider;
        public TransportCapabilities Capabilities => TransportCapabilities.None;
    }

    [Theory]
    [InlineData("rabbitmq", "rabbitmq", "rabbitmq")]
    [InlineData("azure-service-bus", "servicebus", "servicebus")]
    [InlineData("aws-sns-sqs", "aws_sqs", "aws_sns")]
    [InlineData("my-broker", "my-broker", "my-broker")]
    [InlineData("unknown", "_OTHER", "_OTHER")]
    public void Messaging_system_comes_from_the_transport(string provider, string process, string publishEvent)
    {
        var system = Diagnostics.MessagingTelemetry.SystemFor(new Named(provider));
        Assert.Equal(process, system);
        Assert.Equal(publishEvent, Diagnostics.MessagingTelemetry.PublishSystem(system, command: false));
        Assert.Equal(process, Diagnostics.MessagingTelemetry.PublishSystem(system, command: true));
    }

    private sealed class Entities : ITransportDestinations
    {
        public string EventDestination(string contractName) => $"pt-{contractName}";
        public string CommandDestination(string endpoint, string contractName) => $"pt-{endpoint}__{contractName}__cmd";
    }

    private sealed class Refusing : ITransportDestinations
    {
        public string EventDestination(string contractName) => throw new InvalidOperationException("bad name");
        public string CommandDestination(string endpoint, string contractName) => throw new InvalidOperationException("bad name");
    }

    [Fact]
    public void Destination_is_the_entity_the_transport_names()
    {
        Assert.Equal("pt-orders", Diagnostics.MessagingTelemetry.DestinationFor(new Entities(), "orders", null));
        Assert.Equal("pt-shop__orders__cmd", Diagnostics.MessagingTelemetry.DestinationFor(new Entities(), "orders", "shop"));
    }

    [Fact]
    public void Destination_falls_back_to_the_rabbitmq_names()
    {
        Assert.Equal("message.orders", Diagnostics.MessagingTelemetry.DestinationFor(new object(), "orders", null));
        Assert.Equal("shop.orders._command", Diagnostics.MessagingTelemetry.DestinationFor(new object(), "orders", "shop"));
        Assert.Equal("message.orders", Diagnostics.MessagingTelemetry.DestinationFor(new Refusing(), "orders", null));
    }

    [Fact]
    public void A_transport_that_does_not_name_itself_is_other()
    {
        Assert.Equal("_OTHER", Diagnostics.MessagingTelemetry.SystemFor(new object()));
        Assert.Equal("_OTHER", Diagnostics.MessagingTelemetry.SystemFor(null));
    }

    [Fact]
    public async Task Process_span_carries_the_system_it_was_given()
    {
        using var spans = new Spans();
        var handler = new Harness().Handler(messagingSystem: "servicebus");
        await handler.HandleAsync(Harness.Delivery(), default);
        Assert.Equal("servicebus", spans.One(ActivityKind.Consumer).GetTagItem("messaging.system"));
    }

    [Fact]
    public async Task Publish_inside_a_trace_writes_traceparent_of_the_publish_span_and_describes_it()
    {
        using var spans = new Spans();
        var f = await Harness.PublisherAsync();
        using (var root = Spans.Caller.StartActivity("request"))
            await f.Publisher.PublishAsync(Harness.Order, new PublishOptions { CorrelationId = "order-42" });

        var publish = spans.One(ActivityKind.Producer);
        var sent = Assert.Single(f.Transport.Sent);
        Assert.Equal(publish.Id, sent.Headers["traceparent"]);
        Assert.Equal(Assert.Single(spans.Stopped, a => a.Source == Spans.Caller).TraceId, publish.TraceId);
        Assert.Equal("orders.order-submitted publish", publish.DisplayName);
        Assert.Equal("_OTHER", publish.GetTagItem("messaging.system"));   // the fake transport does not name itself
        Assert.Equal("send", publish.GetTagItem("messaging.operation.type"));
        Assert.Equal("message.orders.order-submitted", publish.GetTagItem("messaging.destination.name"));
        Assert.Equal("order-42", publish.GetTagItem("messaging.message.conversation_id"));
        Assert.Equal("orders.order-submitted", publish.GetTagItem("polytransit.contract.name"));
        Assert.Equal("1.0", publish.GetTagItem("polytransit.contract.version"));
        Assert.Equal(sent.Headers["x-message-id"], publish.GetTagItem("messaging.message.id"));
        Assert.Equal("order-42", sent.Headers["x-correlation-id"]);
    }

    [Fact]
    public async Task Trace_id_is_never_used_as_correlation_id()
    {
        using var spans = new Spans();
        var f = await Harness.PublisherAsync();
        using (var root = Spans.Caller.StartActivity("request"))
            await f.Publisher.PublishAsync(Harness.Order);

        var sent = Assert.Single(f.Transport.Sent);
        Assert.Contains("traceparent", sent.Headers.Keys);
        using var envelope = JsonDocument.Parse(sent.Body);
        Assert.Equal(JsonValueKind.Null, envelope.RootElement.GetProperty("correlationId").ValueKind);
        Assert.DoesNotContain("x-correlation-id", sent.Headers.Keys);
    }

    [Fact]
    public async Task Tracing_not_configured_adds_no_header_and_changes_nothing()
    {
        Assert.Null(Activity.Current);
        var f = await Harness.PublisherAsync();
        await f.Publisher.PublishAsync(Harness.Order);

        var sent = Assert.Single(f.Transport.Sent);
        Assert.DoesNotContain("traceparent", sent.Headers.Keys);
        Assert.DoesNotContain("tracestate", sent.Headers.Keys);
        Assert.Equal(5, sent.Headers.Count);   // exactly the protocol's header set
    }

    [Fact]
    public async Task Tracing_switched_off_creates_no_span_and_writes_no_header_but_publishes_normally()
    {
        using var spans = new Spans();
        var f = await Harness.PublisherAsync(tracing: false);
        using (var root = Spans.Caller.StartActivity("request"))
            await f.Publisher.PublishAsync(Harness.Order, new PublishOptions { CorrelationId = "order-42" });

        Assert.Empty(spans.Sdk);
        var sent = Assert.Single(f.Transport.Sent);
        Assert.DoesNotContain("traceparent", sent.Headers.Keys);
        Assert.Equal("order-42", sent.Headers["x-correlation-id"]);   // business correlation is not telemetry
    }

    [Fact]
    public async Task The_current_span_is_propagated_when_nothing_listens_to_the_sdk_source()
    {
        using var spans = new Spans(sdk: false);
        var f = await Harness.PublisherAsync();
        using var root = Spans.Caller.StartActivity("request");
        await f.Publisher.PublishAsync(Harness.Order);

        Assert.Empty(spans.Sdk);
        Assert.Equal(root!.Id, Assert.Single(f.Transport.Sent).Headers["traceparent"]);
    }

    [Fact]
    public async Task Tracestate_is_passed_through()
    {
        using var spans = new Spans();
        var f = await Harness.PublisherAsync();
        using (var root = Spans.Caller.StartActivity("request"))
        {
            root!.TraceStateString = "vendor=abc";
            await f.Publisher.PublishAsync(Harness.Order);
        }
        Assert.Equal("vendor=abc", Assert.Single(f.Transport.Sent).Headers["tracestate"]);
    }

    [Fact]
    public async Task A_failed_publish_marks_its_span_with_the_exception_type_only()
    {
        using var spans = new Spans();
        var f = await Harness.PublisherAsync();
        var bad = new OrderSubmitted(Guid.NewGuid(), 1m, DateTimeOffset.UtcNow);
        f.Transport.Sent.Clear();
        // An unregistered type fails before a span exists; a transport failure happens inside it.
        var failing = await Harness.PublisherAsync(failWith: new InvalidOperationException($"broker said {Secret}"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => failing.Publisher.PublishAsync(bad));

        var publish = spans.One(ActivityKind.Producer);
        Assert.Equal(ActivityStatusCode.Error, publish.Status);
        Assert.Equal(typeof(InvalidOperationException).FullName, publish.GetTagItem("error.type"));
        AssertNoSecret(spans.Stopped);
    }

    // ---- consuming ---------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task Receive_and_handler_spans_continue_the_producers_trace_and_describe_the_delivery()
    {
        using var spans = new Spans();
        var published = await Harness.PublisherAsync();
        using (var root = Spans.Caller.StartActivity("request"))
            await published.Publisher.PublishAsync(Harness.Order, new PublishOptions { CorrelationId = "order-42", CausationId = "c-0" });
        var sent = published.Transport.Sent.Single();
        var publish = spans.One(ActivityKind.Producer);

        var harness = new Harness();
        var headers = new Dictionary<string, string>(sent.Headers) { ["x-retry-count"] = "2" };
        var result = await harness.Handler(queue: "app.orders.order-submitted").HandleAsync(new InboundTransportMessage(sent.Body, headers), default);
        Assert.Equal(InboundDisposition.Ack, result.Disposition);

        var process = spans.One(ActivityKind.Consumer);
        var handle = spans.One(ActivityKind.Internal);
        Assert.Equal(publish.TraceId, process.TraceId);
        Assert.Equal(publish.SpanId, process.ParentSpanId);
        Assert.Equal(process.SpanId, handle.ParentSpanId);
        Assert.Equal("orders.order-submitted process", process.DisplayName);
        Assert.Equal("orders.order-submitted handle", handle.DisplayName);
        Assert.Equal("process", process.GetTagItem("messaging.operation.type"));
        Assert.Equal("app.orders.order-submitted", process.GetTagItem("messaging.destination.name"));
        Assert.Equal("order-42", process.GetTagItem("messaging.message.conversation_id"));
        Assert.Equal("c-0", process.GetTagItem("polytransit.message.causation_id"));
        Assert.Equal(3, process.GetTagItem("polytransit.delivery.attempt"));
        Assert.Equal("ack", process.GetTagItem("polytransit.outcome"));
        Assert.Equal(ActivityStatusCode.Unset, process.Status);
        Assert.Equal(publish.TraceId.ToHexString(), harness.SeenTraceId.Single());
    }

    [Fact]
    public async Task Publishing_from_a_handler_inherits_correlation_and_causation_and_the_trace()
    {
        using var spans = new Spans();
        var downstream = await Harness.PublisherAsync();
        var harness = new Harness { Relay = downstream.Publisher };
        var inboundId = Guid.NewGuid();
        var headers = new Dictionary<string, string>
        {
            ["x-messaging-protocol-version"] = "1",
            ["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        };
        var result = await harness.Handler().HandleAsync(Harness.Delivery(inboundId, headers: headers), default);
        Assert.Equal(InboundDisposition.Ack, result.Disposition);

        var sent = Assert.Single(downstream.Transport.Sent);
        using var envelope = JsonDocument.Parse(sent.Body);
        Assert.Equal(inboundId.ToString(), envelope.RootElement.GetProperty("correlationId").GetString());   // the workflow starts here
        Assert.Equal(inboundId.ToString(), envelope.RootElement.GetProperty("causationId").GetString());
        Assert.StartsWith("00-4bf92f3577b34da6a3ce929d0e0e4736-", sent.Headers["traceparent"]);
        var publish = spans.One(ActivityKind.Producer);
        Assert.Equal(spans.One(ActivityKind.Internal).SpanId, publish.ParentSpanId);   // the handler span is the parent

        // Outside the handler nothing is ambient any more.
        Assert.Null(MessageScope.Current);
    }

    [Fact]
    public async Task Handler_failure_is_recorded_without_the_exception_message_or_the_payload()
    {
        using var spans = new Spans();
        var harness = new Harness { Throw = new InvalidOperationException($"could not charge {Secret}") };
        var result = await harness.Handler().HandleAsync(Harness.Delivery(), default);
        Assert.Equal(InboundDisposition.Retry, result.Disposition);

        var process = spans.One(ActivityKind.Consumer);
        var handle = spans.One(ActivityKind.Internal);
        Assert.Equal(ActivityStatusCode.Error, handle.Status);
        Assert.Equal(typeof(InvalidOperationException).FullName, handle.GetTagItem("error.type"));
        Assert.Equal(ActivityStatusCode.Error, process.Status);
        Assert.Equal("retry", process.GetTagItem("polytransit.outcome"));
        AssertNoSecret(spans.Stopped);
    }

    [Fact]
    public async Task Invalid_messages_still_get_a_receive_span_with_no_payload_in_it()
    {
        using var spans = new Spans();
        var harness = new Harness();
        var body = JsonSerializer.Serialize(new
        {
            messageId = Guid.NewGuid(), messageType = "orders.order-submitted", contractVersion = "1.0",
            timestamp = "2026-10-02T20:30:00Z", source = "x", payload = new { orderId = Secret, total = "nope" },
        });
        var result = await harness.Handler().HandleAsync(
            new InboundTransportMessage(Encoding.UTF8.GetBytes(body), new Dictionary<string, string> { ["x-messaging-protocol-version"] = "1" }), default);
        Assert.Equal(InboundDisposition.Invalid, result.Disposition);

        var process = spans.One(ActivityKind.Consumer);
        Assert.Equal("invalid", process.GetTagItem("polytransit.outcome"));
        Assert.Equal(ActivityStatusCode.Error, process.Status);
        Assert.DoesNotContain(spans.Stopped, a => a.Kind == ActivityKind.Internal);   // the handler never ran
        AssertNoSecret(spans.Stopped);
    }

    [Fact]
    public async Task A_message_that_cannot_be_read_at_all_still_gets_a_receive_span()
    {
        using var spans = new Spans();
        var result = await new Harness().Handler().HandleAsync(
            new InboundTransportMessage("not json"u8.ToArray(), new Dictionary<string, string> { ["x-messaging-protocol-version"] = "1" }), default);
        Assert.Equal(InboundDisposition.Invalid, result.Disposition);
        Assert.Equal("process", spans.One(ActivityKind.Consumer).DisplayName);
    }

    [Fact]
    public async Task Consuming_with_tracing_switched_off_makes_no_span_and_ignores_the_header()
    {
        using var spans = new Spans();
        var harness = new Harness();
        var headers = new Dictionary<string, string>
        {
            ["x-messaging-protocol-version"] = "1",
            ["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        };
        var result = await harness.Handler(tracing: false).HandleAsync(Harness.Delivery(headers: headers), default);

        Assert.Equal(InboundDisposition.Ack, result.Disposition);
        Assert.Empty(spans.Sdk);
        Assert.Single(harness.Recorder.Received);
    }

    [Fact]
    public async Task Consuming_with_no_listener_works_exactly_as_before()
    {
        var harness = new Harness();
        var result = await harness.Handler().HandleAsync(Harness.Delivery(), default);
        Assert.Equal(InboundDisposition.Ack, result.Disposition);
        Assert.Single(harness.Recorder.Received);
    }

    [Fact]
    public async Task A_broken_listener_cannot_break_messaging()
    {
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == MessagingRuntime.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStarted = _ => throw new InvalidOperationException("tracing bug"),
        };
        ActivitySource.AddActivityListener(listener);

        var f = await Harness.PublisherAsync();
        await f.Publisher.PublishAsync(Harness.Order);
        Assert.Single(f.Transport.Sent);
        Assert.Equal(InboundDisposition.Ack, (await new Harness().Handler().HandleAsync(Harness.Delivery(), default)).Disposition);
    }

    [Fact]
    public void Ambient_message_scope_nests_and_restores()
    {
        var a = new CurrentMessage(Guid.NewGuid(), "x", null);
        var b = new CurrentMessage(Guid.NewGuid(), "y", null);
        Assert.Null(MessageScope.Current);
        using (MessageScope.Enter(a))
        {
            using (MessageScope.Enter(b)) Assert.Same(b, MessageScope.Current);
            Assert.Same(a, MessageScope.Current);
        }
        Assert.Null(MessageScope.Current);
    }

    private static void AssertNoSecret(IEnumerable<Activity> activities)
    {
        foreach (var a in activities)
        {
            var everything = new List<string?> { a.DisplayName, a.OperationName, a.StatusDescription, a.Id, a.TraceStateString };
            everything.AddRange(a.TagObjects.Select(t => t.Value?.ToString()));
            everything.AddRange(a.Baggage.Select(b => b.Value));
            foreach (var e in a.Events)
            {
                everything.Add(e.Name);
                everything.AddRange(e.Tags.Select(t => t.Value?.ToString()));
            }
            // The whole card number: the bare "4111" also matches random hex trace and span ids, which made this test flaky.
            Assert.DoesNotContain(everything, v => v is not null && v.Contains("S3CR3T") || v is not null && v.Contains("4111111111111111"));
        }
    }

    // ---- fixtures ----------------------------------------------------------------------------------------------------------

    private sealed class RelayConsumer(Harness harness) : IMessageConsumer<OrderSubmitted>
    {
        public async Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct)
        {
            harness.SeenTraceId.Add(Activity.Current?.TraceId.ToHexString() ?? "none");
            if (harness.Throw is not null) throw harness.Throw;
            harness.Recorder.Received.Add(context);
            if (harness.Relay is not null) await harness.Relay.PublishAsync(Harness.Order, ct);
        }
    }

    private sealed class Harness
    {
        public static readonly OrderSubmitted Order = new(Guid.Parse("f779d3b7-7792-4e25-b93f-90eac0658ef4"), 125.50m,
            new DateTimeOffset(2026, 10, 2, 20, 30, 0, TimeSpan.Zero));

        public Recorder Recorder { get; } = new();
        public List<string> SeenTraceId { get; } = [];
        public Exception? Throw { get; init; }
        public IMessagePublisher? Relay { get; init; }

        public ConsumerEndpointHandler<OrderSubmitted, RelayConsumer> Handler(bool tracing = true, string queue = "", string messagingSystem = "rabbitmq")
        {
            var services = new ServiceCollection();
            services.AddSingleton(this);
            services.AddScoped<RelayConsumer>();
            var sp = services.BuildServiceProvider();
            var descriptor = new ContractDescriptor(new ContractIdentity("orders.order-submitted", "1.0"), "json-schema", "2020-12", "sha256:x",
                JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted)));
            return new ConsumerEndpointHandler<OrderSubmitted, RelayConsumer>(
                descriptor, ConsumerFailureBehavior.Retry, 5, new SystemTextJsonMessageSerializer(),
                sp.GetRequiredService<IServiceScopeFactory>(), NullLogger.Instance, consumerKey: queue, tracing: tracing, messagingSystem: messagingSystem);
        }

        public static InboundTransportMessage Delivery(Guid? messageId = null, Dictionary<string, string>? headers = null)
        {
            var body = JsonSerializer.Serialize(new
            {
                messageId = messageId ?? Guid.NewGuid(), messageType = "orders.order-submitted", contractVersion = "1.0",
                timestamp = "2026-10-02T20:30:00Z", source = "sample-producer", correlationId = (string?)null, causationId = (string?)null,
                payload = new { orderId = Guid.NewGuid(), total = 1.5, submittedAt = "2026-10-02T20:30:00Z" },
            });
            return new InboundTransportMessage(Encoding.UTF8.GetBytes(body),
                headers ?? new Dictionary<string, string> { ["x-messaging-protocol-version"] = "1" });
        }

        public sealed record PublisherFixture(MessagePublisher Publisher, FakeTransport Transport);

        public static async Task<PublisherFixture> PublisherAsync(bool tracing = true, Exception? failWith = null)
        {
            var registry = new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
            var options = new MessagingOptions { ApplicationName = "sample-producer", Tracing = tracing };
            options.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();
            var transport = new FakeTransport { PublishFailure = failWith };
            var runtime = new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, transport);
            await runtime.StartAsync(default);
            return new PublisherFixture(new MessagePublisher(runtime, options, new SystemTextJsonMessageSerializer(), transport,
                NullLogger<MessagePublisher>.Instance), transport);
        }
    }
}
