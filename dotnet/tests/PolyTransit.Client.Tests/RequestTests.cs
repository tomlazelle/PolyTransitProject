using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Consuming;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.Transport;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.Client.Tests;

[MessageContract("tests.double-request", Version = "1.0")]
public sealed record DoubleRequest(int N);

[MessageContract("tests.double-response", Version = "1.0")]
public sealed record DoubleResponse(int Doubled);

public sealed class DoubleHandler : IRequestHandler<DoubleRequest, DoubleResponse>
{
    public Task<DoubleResponse> HandleAsync(MessageContext<DoubleRequest> context, CancellationToken ct) => Task.FromResult(new DoubleResponse(context.Message.N * 2));
}

/// <summary>Request/response: addressing vectors, the caller's pending state, and the responder adapter (docs/request-response.md).</summary>
public class RequestTests
{
    private const string RequestSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["n"],"properties":{"n":{"type":"integer"}}}""";
    private const string ResponseSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["doubled"],"properties":{"doubled":{"type":"integer"}}}""";
    private const string ReplyTo = "test-app._reply.0123456789abcdef0123456789abcdef";

    private static string Root()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, "conformance"))) return Path.Combine(dir.FullName, "conformance", "requests");
        throw new DirectoryNotFoundException("conformance directory not found");
    }

    public static TheoryData<string> AcceptCases()
    {
        var data = new TheoryData<string>();
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root(), "reply-address.json")));
        foreach (var c in doc.RootElement.GetProperty("accept").EnumerateArray()) data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    [Theory]
    [MemberData(nameof(AcceptCases))]
    public void Reply_address_vector(string name)
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root(), "reply-address.json")));
        var c = doc.RootElement.GetProperty("accept").EnumerateArray().Single(x => x.GetProperty("name").GetString() == name);
        Assert.Equal(c.GetProperty("accept").GetBoolean(), ReplyAddresses.IsValid(c.GetProperty("address").GetString()));
    }

    public static TheoryData<string> FailureTextCases()
    {
        var data = new TheoryData<string>();
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root(), "failure-message.json")));
        foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray()) data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    [Theory]
    [MemberData(nameof(FailureTextCases))]
    public void Failure_message_length_vector(string name)
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root(), "failure-message.json")));
        var c = doc.RootElement.GetProperty("cases").EnumerateArray().Single(x => x.GetProperty("name").GetString() == name);
        var text = string.Concat(Enumerable.Repeat(c.GetProperty("unit").GetString()!, c.GetProperty("length").GetInt32()));
        Assert.Equal(c.GetProperty("valid").GetBoolean(), ReplyAddresses.IsValidFailureText(text));
    }

    [Fact]
    public void Reply_queue_vector()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root(), "reply-address.json")));
        foreach (var c in doc.RootElement.GetProperty("reply_queue").EnumerateArray())
            Assert.Equal(c.GetProperty("queue").GetString(), ReplyAddresses.QueueName(c.GetProperty("application").GetString()!, c.GetProperty("id").GetString()!));
    }

    [Theory]
    [InlineData("handler-failed")]
    [InlineData("invalid-request")]
    [InlineData("Bad")]
    [InlineData("1x")]
    [InlineData("")]
    [InlineData("has space")]
    public void Unusable_failure_codes(string code) => Assert.Throws<ArgumentException>(() => new RequestFailureException(code));

    [Fact]
    public void A_failure_carries_code_and_reason()
    {
        var f = new RequestFailureException("order-not-found", "no such order");
        Assert.Equal(("order-not-found", "no such order"), (f.Code, f.Reason));
        Assert.Equal("nope", new RequestFailureException("nope").Reason);
        Assert.Throws<ArgumentException>(() => new RequestFailureException("a", new string('x', 1025)));
    }

    private sealed record Fixture(RequestSender Sender, FakeTransport Transport, RequestCorrelator Correlator, MessagingRuntime Runtime, MessagingOptions Options);

    private static async Task<Fixture> CreateAsync(Action<MessagingOptions>? configure = null, FakeTransport? transport = null)
    {
        var registry = new FakeRegistryClient().Add("tests.double-request", "1.0", RequestSchema).Add("tests.double-response", "1.0", ResponseSchema);
        var options = new MessagingOptions { ApplicationName = "test-app" };
        options.UseContractRegistry("http://registry").AddRequestSender<DoubleRequest, DoubleResponse>();
        configure?.Invoke(options);
        transport ??= new FakeTransport();
        var correlator = new RequestCorrelator(NullLogger<RequestCorrelator>.Instance);
        var runtime = new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, transport, requests: correlator);
        await runtime.StartAsync(default);
        var serializer = new SystemTextJsonMessageSerializer();
        var publisher = new MessagePublisher(runtime, options, serializer, transport, NullLogger<MessagePublisher>.Instance);
        return new Fixture(new RequestSender(runtime, options, publisher, correlator, serializer, transport), transport, correlator, runtime, options);
    }

    private static async Task<OutboundTransportMessage> SentAsync(FakeTransport t, int count = 1)
    {
        for (var i = 0; i < 200 && t.Sent.Count < count; i++) await Task.Delay(10);
        return t.Sent[count - 1];
    }

    private static InboundTransportMessage Reply(OutboundTransportMessage request, string status, string type, string payload)
    {
        var id = request.Headers[MessageHeaders.MessageId];
        var body = $$"""{"messageId":"{{Guid.NewGuid()}}","messageType":"{{type}}","contractVersion":"1.0","timestamp":"2026-10-02T20:30:00Z","source":"srv","payload":{{payload}}}""";
        return new InboundTransportMessage(System.Text.Encoding.UTF8.GetBytes(body), new Dictionary<string, string>
        {
            [MessageHeaders.InReplyTo] = id, [MessageHeaders.ReplyStatus] = status, [MessageHeaders.MessageKind] = "response",
        });
    }

    [Fact]
    public async Task A_request_is_a_command_with_a_reply_address_an_expiry_and_a_ttl()
    {
        var f = await CreateAsync();
        var task = f.Sender.RequestAsync<DoubleRequest, DoubleResponse>("billing", new DoubleRequest(21), new RequestOptions { CorrelationId = "order-42", Timeout = TimeSpan.FromSeconds(5) });
        var sent = await SentAsync(f.Transport);
        Assert.Equal("billing", sent.Endpoint);
        Assert.Equal("request", sent.Headers[MessageHeaders.MessageKind]);
        Assert.Equal(ReplyTo, sent.Headers[MessageHeaders.ReplyTo]);
        Assert.EndsWith("Z", sent.Headers[MessageHeaders.ExpiresAt]);
        Assert.Equal("order-42", sent.Headers[MessageHeaders.CorrelationId]);
        Assert.Equal(TimeSpan.FromSeconds(5), sent.Expiration);
        Assert.Equal(1, f.Correlator.PendingCount);

        await f.Transport.OnReply!(Reply(sent, "ok", "tests.double-response", """{"doubled":42}"""));
        Assert.Equal(new DoubleResponse(42), await task);
        Assert.Equal(0, f.Correlator.PendingCount);
    }

    [Fact]
    public async Task An_error_response_is_a_request_failed_exception_with_its_code()
    {
        var f = await CreateAsync();
        var task = f.Sender.RequestAsync<DoubleRequest, DoubleResponse>("billing", new DoubleRequest(1));
        await f.Transport.OnReply!(Reply(await SentAsync(f.Transport), "error", "polytransit.error-response", """{"code":"order-not-found","message":"no order"}"""));
        var ex = await Assert.ThrowsAsync<RequestFailedException>(() => task);
        Assert.Equal(("order-not-found", "no order"), (ex.Code, ex.Reason));
        Assert.Equal(0, f.Correlator.PendingCount);
    }

    [Theory]
    [InlineData("ok", "tests.double-response", """{"doubled":"x"}""")]            // fails the response schema
    [InlineData("ok", "tests.other", """{"doubled":1}""")]                         // wrong contract
    [InlineData("error", "tests.double-response", """{"doubled":1}""")]            // an error reply must be polytransit.error-response
    [InlineData("error", "polytransit.error-response", """{"code":"Bad Code","message":"x"}""")]
    [InlineData("maybe", "tests.double-response", """{"doubled":1}""")]
    public async Task A_reply_that_is_not_a_valid_response_is_an_invalid_response(string status, string type, string payload)
    {
        var f = await CreateAsync();
        var task = f.Sender.RequestAsync<DoubleRequest, DoubleResponse>("billing", new DoubleRequest(1));
        await f.Transport.OnReply!(Reply(await SentAsync(f.Transport), status, type, payload));
        await Assert.ThrowsAsync<InvalidResponseException>(() => task);
        Assert.Equal(0, f.Correlator.PendingCount);
    }

    [Fact]
    public async Task A_timeout_releases_the_pending_entry_and_a_late_reply_is_dropped()
    {
        var f = await CreateAsync();
        var task = f.Sender.RequestAsync<DoubleRequest, DoubleResponse>("billing", new DoubleRequest(1), new RequestOptions { Timeout = TimeSpan.FromMilliseconds(200) });
        var sent = await SentAsync(f.Transport);
        await Assert.ThrowsAsync<RequestTimeoutException>(() => task);
        Assert.Equal(0, f.Correlator.PendingCount);
        await f.Transport.OnReply!(Reply(sent, "ok", "tests.double-response", """{"doubled":2}"""));   // late: nothing happens
        Assert.Equal(0, f.Correlator.PendingCount);
    }

    [Fact]
    public async Task Cancelling_releases_the_pending_entry()
    {
        var f = await CreateAsync();
        using var cts = new CancellationTokenSource();
        var task = f.Sender.RequestAsync<DoubleRequest, DoubleResponse>("billing", new DoubleRequest(1), cancellationToken: cts.Token);
        await SentAsync(f.Transport);
        Assert.Equal(1, f.Correlator.PendingCount);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task);
        Assert.Equal(0, f.Correlator.PendingCount);
    }

    [Fact]
    public async Task A_failed_send_releases_the_pending_entry()
    {
        var f = await CreateAsync();
        f.Transport.PublishFailure = new EndpointNotFoundException("nobody", "no such endpoint");
        await Assert.ThrowsAsync<EndpointNotFoundException>(() => f.Sender.RequestAsync<DoubleRequest, DoubleResponse>("nobody", new DoubleRequest(1)));
        Assert.Equal(0, f.Correlator.PendingCount);
    }

    [Fact]
    public async Task Orphan_duplicate_and_malformed_replies_are_dropped()
    {
        var f = await CreateAsync();
        var task = f.Sender.RequestAsync<DoubleRequest, DoubleResponse>("billing", new DoubleRequest(3));
        var sent = await SentAsync(f.Transport);
        var good = Reply(sent, "ok", "tests.double-response", """{"doubled":6}""");
        await f.Transport.OnReply!(new InboundTransportMessage(System.Text.Encoding.UTF8.GetBytes("{}"), new Dictionary<string, string>()));                          // no in-reply-to
        await f.Transport.OnReply!(new InboundTransportMessage(System.Text.Encoding.UTF8.GetBytes("{}"), new Dictionary<string, string> { [MessageHeaders.InReplyTo] = Guid.NewGuid().ToString() }));
        await f.Transport.OnReply!(good);
        await f.Transport.OnReply!(good);                                                                                                                              // duplicate
        Assert.Equal(new DoubleResponse(6), await task);
        Assert.Equal(0, f.Correlator.PendingCount);
    }

    [Fact]
    public async Task Stopping_fails_waiting_callers()
    {
        var f = await CreateAsync();
        var task = f.Sender.RequestAsync<DoubleRequest, DoubleResponse>("billing", new DoubleRequest(1));
        await SentAsync(f.Transport);
        await f.Runtime.StopAsync(default);
        await Assert.ThrowsAsync<TransportUnavailableException>(() => task);
        Assert.Equal(0, f.Correlator.PendingCount);
    }

    [Theory]
    [InlineData("bad endpoint", 5)]
    [InlineData("billing", 0)]
    [InlineData("billing", 4000)]
    public async Task Bad_input_is_refused_before_anything_is_sent(string endpoint, int seconds)
    {
        var f = await CreateAsync();
        await Assert.ThrowsAnyAsync<ArgumentException>(() => f.Sender.RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(1), new RequestOptions { Timeout = TimeSpan.FromSeconds(seconds) }));
        Assert.Empty(f.Transport.Sent);
        Assert.Equal(0, f.Correlator.PendingCount);
    }

    [Fact]
    public async Task An_invalid_request_payload_never_leaves_and_unregistered_pairs_are_refused()
    {
        var f = await CreateAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => f.Sender.RequestAsync<DoubleResponse, DoubleRequest>("billing", new DoubleResponse(1)));
        Assert.Empty(f.Transport.Sent);
    }

    [Fact]
    public async Task Request_response_needs_a_transport_that_supports_it_and_distinct_contracts()
    {
        var registry = new FakeRegistryClient().Add("tests.double-request", "1.0", RequestSchema).Add("tests.double-response", "1.0", ResponseSchema);
        var options = new MessagingOptions { ApplicationName = "test-app" };
        options.UseContractRegistry("http://registry").AddRequestSender<DoubleRequest, DoubleResponse>();
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, new PublishOnlyTransport()).StartAsync(default));
        Assert.Contains(ex.Failures, f => f.Reason.Contains("IRequestTransport"));

        var bad = new MessagingOptions { ApplicationName = "not valid" };
        bad.UseContractRegistry("http://registry").AddRequestSender<DoubleRequest, DoubleResponse>();
        var ex2 = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            new MessagingRuntime(bad, registry, NullLogger<MessagingRuntime>.Instance, new FakeTransport()).StartAsync(default));
        Assert.Contains(ex2.Failures, f => f.Reason.Contains("reply queue"));
    }

    [Fact]
    public async Task A_request_handler_and_an_event_consumer_of_one_contract_conflict()
    {
        var registry = new FakeRegistryClient().Add("tests.double-request", "1.0", RequestSchema).Add("tests.double-response", "1.0", ResponseSchema);
        var options = new MessagingOptions { ApplicationName = "billing" };
        options.UseContractRegistry("http://registry").AddRequestHandler<DoubleRequest, DoubleResponse, DoubleHandler>().AddConsumer<DoubleRequest, DoubleConsumer>();
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, new FakeTransport()).StartAsync(default));
        Assert.Contains(ex.Failures, f => f.Reason.Contains("both as an event consumer and as a command handler"));
    }

    public sealed class DoubleConsumer : IMessageConsumer<DoubleRequest>
    {
        public Task ConsumeAsync(MessageContext<DoubleRequest> context, CancellationToken ct) => Task.CompletedTask;
    }

    // -- the responder adapter ---------------------------------------------------------------------------------------------------------

    private sealed class Responder
    {
        public FakeTransport Transport { get; } = new();
        public RequestHandlerAdapter<DoubleRequest, DoubleResponse, THandler> Adapter<THandler>(THandler handler, PolyTransit.Serialization.IMessageSerializer? serializer = null)
            where THandler : class, IRequestHandler<DoubleRequest, DoubleResponse> =>
            new(handler, Runtime!, Replier!, serializer ?? new SystemTextJsonMessageSerializer(), TimeProvider.System,
                NullLogger<RequestHandlerAdapter<DoubleRequest, DoubleResponse, THandler>>.Instance);
        public MessagingRuntime? Runtime;
        public RequestReplier? Replier;

        public static async Task<Responder> CreateAsync()
        {
            var registry = new FakeRegistryClient().Add("tests.double-request", "1.0", RequestSchema).Add("tests.double-response", "1.0", ResponseSchema);
            var options = new MessagingOptions { ApplicationName = "billing" };
            options.UseContractRegistry("http://registry").AddRequestHandler<DoubleRequest, DoubleResponse, DoubleHandler>();
            var r = new Responder();
            r.Runtime = new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, r.Transport, new FakeEndpointFactory());
            await r.Runtime.StartAsync(default);
            r.Replier = new RequestReplier(options, new SystemTextJsonMessageSerializer(), r.Transport, NullLogger<RequestReplier>.Instance);
            return r;
        }
    }

    private static MessageContext<DoubleRequest> Context(int n, string? replyTo = ReplyTo, string kind = "request", string? expiresAt = null)
    {
        var headers = new Dictionary<string, string> { [MessageHeaders.MessageKind] = kind };
        if (replyTo is not null) headers[MessageHeaders.ReplyTo] = replyTo;
        if (expiresAt is not null) headers[MessageHeaders.ExpiresAt] = expiresAt;
        return new MessageContext<DoubleRequest>
        {
            Message = new DoubleRequest(n), MessageId = Guid.NewGuid(), Contract = new ContractIdentity("tests.double-request", "1.0"),
            CorrelationId = null, Timestamp = DateTimeOffset.UtcNow, Source = "caller", Headers = headers,
        };
    }

    private sealed class Lambda(Func<MessageContext<DoubleRequest>, Task<DoubleResponse>> f) : IRequestHandler<DoubleRequest, DoubleResponse>
    {
        public Task<DoubleResponse> HandleAsync(MessageContext<DoubleRequest> c, CancellationToken ct) => f(c);
    }

    [Fact]
    public async Task The_adapter_replies_with_the_validated_response_correlated_to_the_request()
    {
        var r = await Responder.CreateAsync();
        var ctx = Context(21);
        await r.Adapter(new DoubleHandler()).ConsumeAsync(ctx, default);

        var reply = Assert.Single(r.Transport.Replies);
        Assert.Equal(ReplyTo, reply.ReplyTo);
        Assert.Equal("response", reply.Headers[MessageHeaders.MessageKind]);
        Assert.Equal("ok", reply.Headers[MessageHeaders.ReplyStatus]);
        Assert.Equal(ctx.MessageId.ToString().ToLowerInvariant(), reply.Headers[MessageHeaders.InReplyTo]);
        using var env = JsonDocument.Parse(reply.Body);
        Assert.Equal("tests.double-response", env.RootElement.GetProperty("messageType").GetString());
        Assert.Equal(ctx.MessageId.ToString().ToLowerInvariant(), env.RootElement.GetProperty("causationId").GetString());
        Assert.Equal(ctx.MessageId.ToString().ToLowerInvariant(), env.RootElement.GetProperty("correlationId").GetString());
        Assert.Equal(42, env.RootElement.GetProperty("payload").GetProperty("doubled").GetInt32());
    }

    [Fact]
    public async Task A_deliberate_rejection_is_an_error_reply_not_an_exception()
    {
        var r = await Responder.CreateAsync();
        await r.Adapter(new Lambda(_ => throw new RequestFailureException("order-not-found", "no order 7"))).ConsumeAsync(Context(7), default);
        var reply = Assert.Single(r.Transport.Replies);
        Assert.Equal("error", reply.Headers[MessageHeaders.ReplyStatus]);
        using var env = JsonDocument.Parse(reply.Body);
        Assert.Equal("polytransit.error-response", env.RootElement.GetProperty("messageType").GetString());
        Assert.Equal("order-not-found", env.RootElement.GetProperty("payload").GetProperty("code").GetString());
    }

    [Fact]
    public async Task A_handler_that_throws_or_answers_outside_its_contract_has_failed_and_sends_nothing()
    {
        var r = await Responder.CreateAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => r.Adapter(new Lambda(_ => throw new InvalidOperationException("secret"))).ConsumeAsync(Context(1), default));
        await Assert.ThrowsAsync<ContractValidationException>(() =>
            r.Adapter(new Lambda(_ => Task.FromResult(new DoubleResponse(1))), new BadSerializer()).ConsumeAsync(Context(1), default));
        Assert.Empty(r.Transport.Replies);
    }

    /// <summary>Serializes every response as <c>{"doubled":"x"}</c>: what a handler returning an invalid response would produce.</summary>
    private sealed class BadSerializer : PolyTransit.Serialization.IMessageSerializer
    {
        public ReadOnlyMemory<byte> Serialize<T>(T value) => System.Text.Encoding.UTF8.GetBytes("""{"doubled":"x"}""");
        public T Deserialize<T>(ReadOnlyMemory<byte> data) => throw new NotSupportedException();
    }

    [Theory]
    [InlineData(null, "request")]
    [InlineData("billing.orders.cancel-order._command", "request")]   // another contract's queue: never a reply target
    [InlineData(ReplyTo, "command")]                                   // sent with SendAsync, not RequestAsync
    public async Task The_adapter_refuses_requests_without_a_valid_reply_address(string? replyTo, string kind)
    {
        var r = await Responder.CreateAsync();
        var called = false;
        await Assert.ThrowsAsync<PolyTransit.Client.Consuming.InvalidMessageException>(() =>
            r.Adapter(new Lambda(_ => { called = true; return Task.FromResult(new DoubleResponse(1)); })).ConsumeAsync(Context(1, replyTo, kind), default));
        Assert.False(called);
        Assert.Empty(r.Transport.Replies);
    }

    [Fact]
    public async Task A_request_nobody_waits_for_any_more_is_skipped_without_a_reply()
    {
        var r = await Responder.CreateAsync();
        var called = false;
        await r.Adapter(new Lambda(_ => { called = true; return Task.FromResult(new DoubleResponse(1)); }))
            .ConsumeAsync(Context(1, expiresAt: DateTime.UtcNow.AddSeconds(-5).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'")), default);
        Assert.False(called);
        Assert.Empty(r.Transport.Replies);
    }

    [Fact]
    public async Task The_failure_notifier_tells_the_caller_only_when_it_has_a_valid_reply_address()
    {
        var r = await Responder.CreateAsync();
        var notifier = new RequestFailureNotifier(new NoopHandlerForTests(), r.Replier!);
        var id = Guid.NewGuid().ToString();
        var headers = new Dictionary<string, string>
            { [MessageHeaders.MessageKind] = "request", [MessageHeaders.ReplyTo] = ReplyTo, [MessageHeaders.MessageId] = id };

        await notifier.NotifyFailureAsync(new InboundTransportMessage(Array.Empty<byte>(), headers), InboundDisposition.Fault, default);
        await notifier.NotifyFailureAsync(new InboundTransportMessage(Array.Empty<byte>(), headers), InboundDisposition.Invalid, default);
        await notifier.NotifyFailureAsync(new InboundTransportMessage(Array.Empty<byte>(), new Dictionary<string, string>(headers) { [MessageHeaders.ReplyTo] = "victim-queue" }), InboundDisposition.Fault, default);
        await notifier.NotifyFailureAsync(new InboundTransportMessage(Array.Empty<byte>(), new Dictionary<string, string>(headers) { [MessageHeaders.MessageKind] = "command" }), InboundDisposition.Fault, default);

        Assert.Equal(2, r.Transport.Replies.Count);
        string Code(int i) { using var d = JsonDocument.Parse(r.Transport.Replies[i].Body); return d.RootElement.GetProperty("payload").GetProperty("code").GetString()!; }
        Assert.Equal("handler-failed", Code(0));
        Assert.Equal("invalid-request", Code(1));
        Assert.DoesNotContain("secret", System.Text.Encoding.UTF8.GetString(r.Transport.Replies[0].Body.Span));
    }

    private sealed class NoopHandlerForTests : IInboundMessageHandler
    {
        public Task<InboundResult> HandleAsync(InboundTransportMessage message, CancellationToken ct) => Task.FromResult(InboundResult.Ack);
    }
}
