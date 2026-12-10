using System.Collections.Concurrent;
using System.Text;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Publishing;
using PolyTransit.Contracts;
using PolyTransit.Consumers;
using PolyTransit.Publishing;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;

namespace PolyTransit.IntegrationTests;

[MessageContract("tests.double-request", Version = "1.0")]
public sealed record DoubleRequest(int N);

[MessageContract("tests.double-response", Version = "1.0")]
public sealed record DoubleResponse(int Doubled);

/// <summary>What the test's request handler does; shared through DI.</summary>
public sealed class DoubleBehavior
{
    public ConcurrentBag<IReadOnlyDictionary<string, string>> Headers { get; } = [];
    public int Calls;
    public Func<MessageContext<DoubleRequest>, Task<DoubleResponse>> Run { get; set; } = c => Task.FromResult(new DoubleResponse(c.Message.N * 2));
}

public sealed class DoubleRequestHandler(DoubleBehavior behavior) : IRequestHandler<DoubleRequest, DoubleResponse>
{
    public Task<DoubleResponse> HandleAsync(MessageContext<DoubleRequest> context, CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref behavior.Calls);
        behavior.Headers.Add(context.Headers);
        return behavior.Run(context);
    }
}

/// <summary>Request/response over a real broker (docs/request-response.md).</summary>
[Collection("rabbit")]
public class RequestResponseTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>
{
    private const string RequestSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["n"],"properties":{"n":{"type":"integer"}}}""";
    private const string ResponseSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["doubled"],"properties":{"doubled":{"type":"integer","minimum":0}}}""";

    private async Task SeedAsync()
    {
        await registry.SeedSchemaAsync("tests.double-request", "1.0", RequestSchema);
        await registry.SeedSchemaAsync("tests.double-response", "1.0", ResponseSchema);
    }

    private async Task<TestApp> ServerAsync(string endpoint, DoubleBehavior behavior, Action<MessagingOptions>? more = null)
    {
        await SeedAsync();
        return await TestApp.StartAsync(registry, rabbit, "server", o =>
        {
            o.AddRequestHandler<DoubleRequest, DoubleResponse, DoubleRequestHandler>();
            o.ConfigureServices(s => s.AddSingleton(behavior));
            more?.Invoke(o);
        }, name: endpoint);
    }

    private async Task<TestApp> CallerAsync()
    {
        await SeedAsync();
        return await TestApp.StartAsync(registry, rabbit, "caller", o => o.AddRequestSender<DoubleRequest, DoubleResponse>());
    }

    private static string Endpoint() => $"srv-{Guid.NewGuid():N}"[..20];
    private static IRequestSender Sender(TestApp app) => app.Services.GetRequiredService<IRequestSender>();
    private static int Pending(TestApp app) => app.Services.GetRequiredService<RequestCorrelator>().PendingCount;

    [Fact]
    public async Task A_request_gets_its_typed_response_with_its_correlation()
    {
        var behavior = new DoubleBehavior();
        var endpoint = Endpoint();
        await using var server = await ServerAsync(endpoint, behavior);
        await using var caller = await CallerAsync();

        var response = await Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(21), new RequestOptions { CorrelationId = "order-42" });

        Assert.Equal(new DoubleResponse(42), response);
        var headers = Assert.Single(behavior.Headers);
        Assert.Equal("request", headers["x-message-kind"]);
        Assert.Equal(endpoint, headers["x-endpoint"]);
        Assert.True(ReplyAddresses.IsValid(headers["x-reply-to"]));
        Assert.EndsWith("Z", headers["x-expires-at"]);
        Assert.Equal(0, Pending(caller));
    }

    [Fact]
    public async Task A_deliberate_rejection_is_a_failed_response_and_is_not_retried()
    {
        var behavior = new DoubleBehavior { Run = _ => throw new RequestFailureException("order-not-found", "no order 7") };
        var endpoint = Endpoint();
        await using var server = await ServerAsync(endpoint, behavior);
        await using var caller = await CallerAsync();

        var ex = await Assert.ThrowsAsync<RequestFailedException>(() => Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(7)));
        await Task.Delay(1000);

        Assert.Equal(("order-not-found", "no order 7"), (ex.Code, ex.Reason));
        Assert.Equal(1, behavior.Calls);
        Assert.Equal(0, Pending(caller));
    }

    [Fact]
    public async Task A_handler_that_always_fails_ends_in_handler_failed_without_leaking_the_exception()
    {
        var behavior = new DoubleBehavior { Run = _ => throw new InvalidOperationException("secret internal detail") };
        var endpoint = Endpoint();
        await using var server = await ServerAsync(endpoint, behavior, o => { o.MaxConsumerAttempts = 2; o.RetryInitialDelay = TimeSpan.Zero; });
        await using var caller = await CallerAsync();

        var ex = await Assert.ThrowsAsync<RequestFailedException>(() =>
            Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(1), new RequestOptions { Timeout = TimeSpan.FromSeconds(20) }));

        Assert.Equal("handler-failed", ex.Code);
        Assert.DoesNotContain("secret", ex.Message);
        Assert.Equal(2, behavior.Calls);
    }

    [Fact]
    public async Task A_handler_answering_outside_the_response_contract_has_failed()
    {
        var behavior = new DoubleBehavior { Run = _ => Task.FromResult(new DoubleResponse(-1)) };   // the response schema says minimum 0
        var endpoint = Endpoint();
        await using var server = await ServerAsync(endpoint, behavior, o => { o.MaxConsumerAttempts = 1; o.RetryInitialDelay = TimeSpan.Zero; });
        await using var caller = await CallerAsync();

        var ex = await Assert.ThrowsAsync<RequestFailedException>(() =>
            Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(1), new RequestOptions { Timeout = TimeSpan.FromSeconds(20) }));
        Assert.Equal("handler-failed", ex.Code);
    }

    [Fact]
    public async Task A_timeout_releases_the_pending_entry_and_a_late_response_is_dropped()
    {
        var gate = new TaskCompletionSource();
        var behavior = new DoubleBehavior { Run = async c => { await gate.Task; return new DoubleResponse(c.Message.N * 2); } };
        var endpoint = Endpoint();
        await using var server = await ServerAsync(endpoint, behavior);
        await using var caller = await CallerAsync();

        await Assert.ThrowsAsync<RequestTimeoutException>(() =>
            Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(1), new RequestOptions { Timeout = TimeSpan.FromSeconds(1) }));
        Assert.Equal(0, Pending(caller));

        gate.SetResult();                                  // the handler finishes and answers; nobody is waiting
        await Task.Delay(1500);
        Assert.Equal(0, Pending(caller));
        Assert.Equal(new DoubleResponse(10), await Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(5)));   // still usable
    }

    [Fact]
    public async Task Cancelling_a_request_releases_the_pending_entry()
    {
        var gate = new TaskCompletionSource();
        var behavior = new DoubleBehavior { Run = async c => { await gate.Task; return new DoubleResponse(1); } };
        var endpoint = Endpoint();
        await using var server = await ServerAsync(endpoint, behavior);
        await using var caller = await CallerAsync();
        using var cts = new CancellationTokenSource();

        var task = Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(1), new RequestOptions { Timeout = TimeSpan.FromSeconds(60) }, cts.Token);
        Assert.True(await Raw.UntilAsync(() => Pending(caller) == 1, TimeSpan.FromSeconds(5)));
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task);
        Assert.Equal(0, Pending(caller));
        gate.SetResult();
    }

    [Fact]
    public async Task A_missing_endpoint_is_endpoint_not_found_and_leaves_nothing_pending()
    {
        await using var caller = await CallerAsync();
        await Assert.ThrowsAsync<EndpointNotFoundException>(() =>
            Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(Endpoint(), new DoubleRequest(1)));
        Assert.Equal(0, Pending(caller));
    }

    [Fact]
    public async Task Many_outstanding_requests_each_get_their_own_answer_from_two_competing_workers()
    {
        var endpoint = Endpoint();
        var behavior = new DoubleBehavior { Run = async c => { await Task.Delay(50 * (c.Message.N % 5)); return new DoubleResponse(c.Message.N * 2); } };
        await using var s1 = await ServerAsync(endpoint, behavior);
        await using var s2 = await ServerAsync(endpoint, behavior);
        await using var caller = await CallerAsync();

        var results = await Task.WhenAll(Enumerable.Range(0, 40).Select(n =>
            Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(n))));

        Assert.Equal(Enumerable.Range(0, 40).Select(n => n * 2), results.Select(r => r.Doubled));
        Assert.Equal(0, Pending(caller));
    }

    [Fact]
    public async Task Orphan_and_duplicate_replies_are_dropped_without_effect()
    {
        var endpoint = Endpoint();
        await using var server = await ServerAsync(endpoint, new DoubleBehavior());
        await using var caller = await CallerAsync();
        var replyQueue = caller.Services.GetRequiredService<RequestCorrelator>().ReplyAddress!;

        await using var connection = await rabbit.OpenRawConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        var body = Encoding.UTF8.GetBytes("""{"messageId":"a","messageType":"tests.double-response","payload":{"doubled":1}}""");
        foreach (var headers in new Dictionary<string, object?>[]
                 {
                     new() { ["x-in-reply-to"] = Guid.NewGuid().ToString(), ["x-reply-status"] = "ok" },
                     new() { ["x-reply-status"] = "ok" },
                     new(),
                 })
            await channel.BasicPublishAsync(string.Empty, replyQueue, mandatory: true, new BasicProperties { Headers = headers }, body);

        await Task.Delay(500);
        Assert.Equal(0, Pending(caller));
        Assert.Equal(new DoubleResponse(4), await Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, new DoubleRequest(2)));
    }

    [Fact]
    public async Task A_responder_refuses_to_reply_anywhere_but_a_reply_queue()
    {
        var endpoint = Endpoint();
        var behavior = new DoubleBehavior();
        await using var server = await ServerAsync(endpoint, behavior, o => { o.MaxConsumerAttempts = 1; o.RetryInitialDelay = TimeSpan.Zero; });
        await using var connection = await rabbit.OpenRawConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        var victim = $"victim-{Guid.NewGuid():N}";
        await channel.QueueDeclareAsync(victim, durable: false, exclusive: true, autoDelete: true);

        var id = Guid.NewGuid();
        var envelope = $$$"""{"messageId":"{{{id}}}","messageType":"tests.double-request","contractVersion":"1.0","timestamp":"2026-10-02T20:30:00Z","correlationId":null,"causationId":null,"source":"raw","payload":{"n":1}}""";
        await channel.BasicPublishAsync(string.Empty, $"{endpoint}.tests.double-request._command", mandatory: true, new BasicProperties
        {
            Headers = new Dictionary<string, object?>
            {
                ["x-messaging-protocol-version"] = "1", ["x-message-type"] = "tests.double-request", ["x-message-id"] = id.ToString(),
                ["x-contract-version"] = "1.0", ["x-source"] = "raw", ["x-message-kind"] = "request", ["x-reply-to"] = victim,
            },
        }, Encoding.UTF8.GetBytes(envelope));

        await Task.Delay(1500);
        Assert.Equal(0, behavior.Calls);                                                   // refused before the handler ran
        Assert.Null(await channel.BasicGetAsync(victim, autoAck: true));                    // and nothing was published to the victim queue
    }
}
