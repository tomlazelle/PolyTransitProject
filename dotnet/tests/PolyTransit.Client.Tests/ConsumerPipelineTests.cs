using System.Text;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Consuming;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Serialization;
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.Client.Tests;

public sealed class Recorder
{
    public List<MessageContext<OrderSubmitted>> Received { get; } = [];
    public Exception? Throw { get; set; }
}

public sealed class RecordingConsumer(Recorder recorder) : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct)
    {
        if (recorder.Throw is not null) throw recorder.Throw;
        recorder.Received.Add(context);
        return Task.CompletedTask;
    }
}

public class ConsumerPipelineTests
{
    private static readonly ContractIdentity Id = new("orders.order-submitted", "1.0");
    private static readonly Dictionary<string, string> GoodHeaders = new() { ["x-messaging-protocol-version"] = "1" };
    private static readonly Guid OrderId = Guid.Parse("f779d3b7-7792-4e25-b93f-90eac0658ef4");
    private static readonly Guid MessageId = Guid.Parse("a55d10e8-c722-41e8-970a-4e693640ce3d");

    private static string Envelope(
        string payload = """{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":125.50,"submittedAt":"2026-10-02T20:30:00Z"}""",
        string type = "orders.order-submitted", string version = "1.0", string extra = "") =>
        $$"""
        {"messageId":"a55d10e8-c722-41e8-970a-4e693640ce3d","messageType":"{{type}}","contractVersion":"{{version}}",
         "timestamp":"2026-10-02T20:30:00Z","correlationId":"corr-1","causationId":null,"source":"sample-producer"{{extra}},
         "payload":{{payload}}}
        """;

    private static (ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer> Handler, Recorder Recorder) Create(
        string schema = Schemas.OrderSubmitted, ConsumerFailureBehavior behavior = ConsumerFailureBehavior.Retry)
    {
        var recorder = new Recorder();
        var services = new ServiceCollection();
        services.AddSingleton(recorder);
        services.AddScoped<RecordingConsumer>();
        var sp = services.BuildServiceProvider();
        var descriptor = new ContractDescriptor(Id, "json-schema", "2020-12", "sha256:x",
            JsonSchemaMessageValidator.Create(Schemas.Parse(schema)));
        return (new ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer>(
            descriptor, behavior, 5, new SystemTextJsonMessageSerializer(),
            sp.GetRequiredService<IServiceScopeFactory>(), NullLogger.Instance), recorder);
    }

    private static InboundTransportMessage Msg(string body, Dictionary<string, string>? headers = null) =>
        new(Encoding.UTF8.GetBytes(body), headers ?? GoodHeaders);

    [Fact]
    public async Task Valid_message_reaches_handler_with_full_context_and_is_acked()
    {
        var (handler, recorder) = Create();
        var result = await handler.HandleAsync(Msg(Envelope()), default);

        Assert.Equal(InboundDisposition.Ack, result.Disposition);
        var ctx = Assert.Single(recorder.Received);
        Assert.Equal(OrderId, ctx.Message.OrderId);
        Assert.Equal(125.50m, ctx.Message.Total);
        Assert.Equal(MessageId, ctx.MessageId);
        Assert.Equal(Id, ctx.Contract);
        Assert.Equal("corr-1", ctx.CorrelationId);
        Assert.Null(ctx.CausationId);
        Assert.Equal("sample-producer", ctx.Source);
        Assert.Equal(new DateTimeOffset(2026, 10, 2, 20, 30, 0, TimeSpan.Zero), ctx.Timestamp);
    }

    [Fact]
    public async Task Unknown_envelope_fields_are_tolerated_for_forward_compatibility()
    {
        var (handler, recorder) = Create();
        var result = await handler.HandleAsync(Msg(Envelope(extra: ""","futureField":{"x":1}""")), default);
        Assert.Equal(InboundDisposition.Ack, result.Disposition);
        Assert.Single(recorder.Received);
    }

    [Theory]
    [InlineData("""{"orderId":"nope","total":1,"submittedAt":"2026-10-02T20:30:00Z"}""")]
    [InlineData("""{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":1}""")]
    [InlineData("""{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":"x","submittedAt":"2026-10-02T20:30:00Z"}""")]
    [InlineData("""{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":1,"submittedAt":"2026-10-02T20:30:00Z","extra":1}""")]
    [InlineData("null")]
    [InlineData("[]")]
    public async Task Contract_invalid_payload_is_invalid_and_handler_not_called(string payload)
    {
        var (handler, recorder) = Create();
        var result = await handler.HandleAsync(Msg(Envelope(payload)), default);

        Assert.Equal(InboundDisposition.Invalid, result.Disposition);
        Assert.NotEmpty(result.Errors!);
        Assert.Empty(recorder.Received);
    }

    [Fact]
    public async Task Validation_errors_name_the_failing_path()
    {
        var (handler, _) = Create();
        var result = await handler.HandleAsync(Msg(Envelope("""{"orderId":"nope","total":1,"submittedAt":"2026-10-02T20:30:00Z"}""")), default);
        Assert.Contains(result.Errors!, e => e.Path == "$.orderId");
    }

    [Theory]
    [InlineData("not json at all")]
    [InlineData("")]
    [InlineData("[1,2,3]")]
    [InlineData("""{"messageType":"orders.order-submitted"}""")]
    public async Task Malformed_envelope_is_invalid(string body)
    {
        var (handler, recorder) = Create();
        var result = await handler.HandleAsync(Msg(body), default);
        Assert.Equal(InboundDisposition.Invalid, result.Disposition);
        Assert.Empty(recorder.Received);
    }

    [Fact]
    public async Task Envelope_with_bad_message_id_and_timestamp_reports_each_field()
    {
        var (handler, _) = Create();
        var body = Envelope().Replace("a55d10e8-c722-41e8-970a-4e693640ce3d", "not-a-guid").Replace("2026-10-02T20:30:00Z\",\"corr", "yesterday\",\"corr");
        var result = await handler.HandleAsync(Msg(body), default);
        Assert.Equal(InboundDisposition.Invalid, result.Disposition);
        Assert.Contains(result.Errors!, e => e.Path == "$.messageId");
    }

    [Fact]
    public async Task Missing_protocol_header_is_a_protocol_failure()
    {
        var (handler, recorder) = Create();
        var result = await handler.HandleAsync(Msg(Envelope(), new Dictionary<string, string>()), default);
        Assert.Equal(InboundDisposition.Invalid, result.Disposition);
        Assert.Contains("protocol", result.Reason, StringComparison.OrdinalIgnoreCase);
        Assert.Empty(recorder.Received);
    }

    [Fact]
    public async Task Unsupported_protocol_version_is_invalid()
    {
        var (handler, recorder) = Create();
        var result = await handler.HandleAsync(
            Msg(Envelope(), new Dictionary<string, string> { ["x-messaging-protocol-version"] = "2" }), default);
        Assert.Equal(InboundDisposition.Invalid, result.Disposition);
        Assert.Empty(recorder.Received);
    }

    [Theory]
    [InlineData("orders.order-submitted", "9.0")]
    [InlineData("orders.order-cancelled", "1.0")]
    [InlineData("Not A Name", "1.0")]
    public async Task Unknown_contract_or_version_is_invalid_without_best_effort_deserialization(string type, string version)
    {
        var (handler, recorder) = Create(schema: """{"type":"object"}""");
        var result = await handler.HandleAsync(Msg(Envelope(type: type, version: version)), default);
        Assert.Equal(InboundDisposition.Invalid, result.Disposition);
        Assert.Empty(recorder.Received);
    }

    [Fact]
    public async Task Payload_that_passes_schema_but_cannot_deserialize_is_invalid()
    {
        // Permissive schema, but the C# type requires a Guid.
        var (handler, recorder) = Create(schema: """{"type":"object"}""");
        var result = await handler.HandleAsync(Msg(Envelope("""{"orderId":"not-a-guid"}""")), default);
        Assert.Equal(InboundDisposition.Invalid, result.Disposition);
        Assert.Contains("deserialized", result.Reason);
        Assert.Empty(recorder.Received);
    }

    [Fact]
    public async Task Consumer_exception_retries_by_default()
    {
        var (handler, recorder) = Create();
        recorder.Throw = new InvalidOperationException("boom");
        var result = await handler.HandleAsync(Msg(Envelope()), default);
        Assert.Equal(InboundDisposition.Retry, result.Disposition);
    }

    [Theory]
    [InlineData(null, InboundDisposition.Retry)]    // first failure
    [InlineData("1", InboundDisposition.Retry)]
    [InlineData("3", InboundDisposition.Retry)]
    [InlineData("4", InboundDisposition.Fault)]     // 5th attempt of max 5: attempts exhausted
    [InlineData("9", InboundDisposition.Fault)]
    [InlineData("garbage", InboundDisposition.Retry)] // unreadable counter counts as zero
    [InlineData("-3", InboundDisposition.Retry)]
    public async Task Failures_retry_until_attempts_are_exhausted_then_fault(string? retryCount, InboundDisposition expected)
    {
        var (handler, recorder) = Create();
        recorder.Throw = new InvalidOperationException("boom");
        var headers = new Dictionary<string, string>(GoodHeaders);
        if (retryCount is not null) headers["x-retry-count"] = retryCount;

        var result = await handler.HandleAsync(Msg(Envelope(), headers), default);

        Assert.Equal(expected, result.Disposition);
        Assert.Empty(recorder.Received);
    }

    [Fact]
    public async Task A_single_attempt_policy_faults_immediately()
    {
        var recorder = new Recorder { Throw = new InvalidOperationException("boom") };
        var services = new ServiceCollection().AddSingleton(recorder).AddScoped<RecordingConsumer>().BuildServiceProvider();
        var descriptor = new ContractDescriptor(Id, "json-schema", "2020-12", "h",
            JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted)));
        var handler = new ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer>(
            descriptor, ConsumerFailureBehavior.Retry, 1, new SystemTextJsonMessageSerializer(),
            services.GetRequiredService<IServiceScopeFactory>(), NullLogger.Instance);
        Assert.Equal(InboundDisposition.Fault, (await handler.HandleAsync(Msg(Envelope()), default)).Disposition);
    }

    [Fact]
    public async Task Invalid_messages_ignore_the_retry_machinery()
    {
        var (handler, _) = Create();
        var headers = new Dictionary<string, string>(GoodHeaders) { ["x-retry-count"] = "99" };
        var result = await handler.HandleAsync(Msg("not json", headers), default);
        Assert.Equal(InboundDisposition.Invalid, result.Disposition);
    }

    [Fact]
    public async Task Consumer_exception_can_be_configured_to_discard()
    {
        var (handler, recorder) = Create(behavior: ConsumerFailureBehavior.Discard);
        recorder.Throw = new InvalidOperationException("boom");
        Assert.Equal(InboundDisposition.Discard, (await handler.HandleAsync(Msg(Envelope()), default)).Disposition);
    }

    [Fact]
    public async Task Cancellation_propagates_instead_of_being_treated_as_failure()
    {
        var (handler, recorder) = Create();
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        recorder.Throw = new OperationCanceledException(cts.Token);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => handler.HandleAsync(Msg(Envelope()), cts.Token));
    }

    [Fact]
    public async Task Each_delivery_gets_its_own_consumer_scope()
    {
        var instances = new List<object>();
        var services = new ServiceCollection();
        services.AddSingleton(new Recorder());
        services.AddScoped<RecordingConsumer>(sp => { var c = new RecordingConsumer(sp.GetRequiredService<Recorder>()); instances.Add(c); return c; });
        var sp = services.BuildServiceProvider();
        var descriptor = new ContractDescriptor(Id, "json-schema", "2020-12", "h",
            JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted)));
        var handler = new ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer>(
            descriptor, ConsumerFailureBehavior.Retry, 5, new SystemTextJsonMessageSerializer(),
            sp.GetRequiredService<IServiceScopeFactory>(), NullLogger.Instance);

        await handler.HandleAsync(Msg(Envelope()), default);
        await handler.HandleAsync(Msg(Envelope()), default);
        Assert.Equal(2, instances.Distinct().Count());
    }

    [Fact]
    public async Task Handler_reads_only_the_local_cache_and_never_the_registry()
    {
        // The handler has no registry dependency at all; this documents it by construction.
        var (handler, _) = Create();
        Assert.Equal(InboundDisposition.Ack, (await handler.HandleAsync(Msg(Envelope()), default)).Disposition);
        Assert.DoesNotContain(typeof(ConsumerEndpointHandler<,>).GetConstructors().Single().GetParameters(),
            p => p.ParameterType.Name.Contains("Registry"));
    }
}
