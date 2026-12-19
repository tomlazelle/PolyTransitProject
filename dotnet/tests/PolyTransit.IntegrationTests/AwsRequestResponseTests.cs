using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.AwsSnsSqs;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Client.Publishing;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.Transport;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// Request/response through the whole stack on AWS SNS/SQS (docs/request-response-cloud-design.md): a short-lived reply queue per process, created by its first request and
/// deleted at a graceful stop. Against LocalStack, the applications get unique names (the queues are created on demand).
/// </summary>
[Collection("localstack")]
public sealed class AwsRequestResponseTests(LocalStackFixture localStack, TestRegistry registry) : IClassFixture<TestRegistry>
{
    private const string RequestSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["n"],"properties":{"n":{"type":"integer"}}}""";
    private const string ResponseSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["doubled"],"properties":{"doubled":{"type":"integer","minimum":0}}}""";
    private readonly string _responder = "rsp" + Guid.NewGuid().ToString("N")[..10];
    private readonly string _caller = "cal" + Guid.NewGuid().ToString("N")[..10];

    private async Task<IHost> StartAsync(string app, Action<MessagingOptions> configure, DoubleBehavior? behavior = null)
    {
        await registry.SeedSchemaAsync("tests.double-request", "1.0", RequestSchema);
        await registry.SeedSchemaAsync("tests.double-response", "1.0", ResponseSchema);
        var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l => l.SetMinimumLevel(LogLevel.Warning))
            .ConfigureServices(s =>
            {
                if (behavior is not null) s.AddSingleton(behavior);
                s.AddMessaging(o =>
                {
                    o.ApplicationName = app;
                    o.UseContractRegistry("http://registry");
                    o.UseAwsSnsSqs(a =>
                    {
                        var shared = localStack.Options();
                        (a.ServiceUrl, a.Region, a.Credentials, a.ProvisioningMode, a.WaitTimeSeconds, a.VisibilityTimeout) =
                            (shared.ServiceUrl, shared.Region, shared.Credentials, shared.ProvisioningMode, shared.WaitTimeSeconds, shared.VisibilityTimeout);
                    });
                    configure(o);
                });
                s.AddSingleton<IContractRegistryClient>(new HttpContractRegistryClient(registry.CreateClient()));
            })
            .Build();
        await host.StartAsync();
        return host;
    }

    private Task<IHost> ServerAsync(DoubleBehavior behavior) =>
        StartAsync(_responder, o => o.AddRequestHandler<DoubleRequest, DoubleResponse, DoubleRequestHandler>(), behavior);

    private Task<IHost> CallerAsync() => StartAsync(_caller, o => o.AddRequestSender<DoubleRequest, DoubleResponse>());

    private static IRequestSender Sender(IHost app) => app.Services.GetRequiredService<IRequestSender>();

    private static int Pending(IHost app) => app.Services.GetRequiredService<RequestCorrelator>().PendingCount;

    [Fact]
    public async Task A_request_gets_its_typed_response_and_a_deliberate_rejection_is_a_failed_response()
    {
        var behavior = new DoubleBehavior();
        using var server = await ServerAsync(behavior);
        using var caller = await CallerAsync();

        var response = await Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(21), new RequestOptions { CorrelationId = "order-42" });
        Assert.Equal(new DoubleResponse(42), response);
        var headers = Assert.Single(behavior.Headers);
        Assert.Equal("request", headers["x-message-kind"]);
        Assert.True(ReplyAddresses.IsValid(headers["x-reply-to"]));
        Assert.Equal(0, Pending(caller));

        behavior.Run = _ => throw new RequestFailureException("order-not-found", "no order 7");
        var ex = await Assert.ThrowsAsync<RequestFailedException>(() => Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(7)));
        Assert.Equal(("order-not-found", "no order 7"), (ex.Code, ex.Reason));
        Assert.Equal(0, Pending(caller));
        await caller.StopAsync();
        await server.StopAsync();
    }

    [Fact]
    public async Task A_timeout_releases_the_pending_entry_and_a_late_reply_is_dropped()
    {
        var gate = new TaskCompletionSource();
        var behavior = new DoubleBehavior { Run = async c => { await gate.Task; return new DoubleResponse(c.Message.N * 2); } };
        using var server = await ServerAsync(behavior);
        using var caller = await CallerAsync();

        await Assert.ThrowsAsync<RequestTimeoutException>(() =>
            Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(1), new RequestOptions { Timeout = TimeSpan.FromSeconds(1) }));
        Assert.Equal(0, Pending(caller));

        gate.SetResult();                                  // the handler finishes and answers; nobody is waiting
        await Task.Delay(1500);
        Assert.Equal(0, Pending(caller));
        behavior.Run = c => Task.FromResult(new DoubleResponse(c.Message.N * 2));
        Assert.Equal(new DoubleResponse(10), await Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(5)));   // still usable
        await caller.StopAsync();
        await server.StopAsync();
    }

    [Fact]
    public async Task Many_outstanding_requests_each_get_their_own_answer()
    {
        var behavior = new DoubleBehavior { Run = async c => { await Task.Delay(30 * (c.Message.N % 5)); return new DoubleResponse(c.Message.N * 2); } };
        using var server = await ServerAsync(behavior);
        using var caller = await CallerAsync();

        var results = await Task.WhenAll(Enumerable.Range(0, 30).Select(n => Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(n))));

        Assert.Equal(Enumerable.Range(0, 30).Select(n => n * 2), results.Select(r => r.Doubled));
        Assert.Equal(0, Pending(caller));
        await caller.StopAsync();
        await server.StopAsync();
    }

    [Fact]
    public async Task A_request_to_a_missing_endpoint_is_endpoint_not_found_and_leaves_nothing_pending()
    {
        using var caller = await CallerAsync();
        await Assert.ThrowsAsync<EndpointNotFoundException>(() =>
            Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>("nobody-home", new DoubleRequest(1)));
        Assert.Equal(0, Pending(caller));
        await caller.StopAsync();
    }

    [Fact]
    public async Task The_reply_queue_exists_only_while_the_process_runs_and_is_created_by_its_first_request()
    {
        using var server = await ServerAsync(new DoubleBehavior());
        using var caller = await CallerAsync();
        using var sqs = localStack.Sqs();
        var prefix = AwsSnsSqsNames.ReplyQueuePrefixFor("pt-", _caller);
        Assert.Empty((await sqs.ListQueuesAsync(prefix)).QueueUrls ?? []);   // nothing yet: no request, no queue, no polling

        Assert.Equal(new DoubleResponse(4), await Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(2)));
        var queues = (await sqs.ListQueuesAsync(prefix)).QueueUrls ?? [];
        var url = Assert.Single(queues);
        var attributes = await sqs.GetQueueAttributesAsync(url, ["MessageRetentionPeriod"]);
        Assert.Equal(60, attributes.MessageRetentionPeriod);
        Assert.Equal(_caller, (await sqs.ListQueueTagsAsync(new Amazon.SQS.Model.ListQueueTagsRequest { QueueUrl = url })).Tags["polytransit:owner"]);

        await caller.StopAsync();
        Assert.Empty((await sqs.ListQueuesAsync(prefix)).QueueUrls ?? []);   // deleted at a graceful stop
        await server.StopAsync();
    }

    [Fact]
    public async Task A_second_instance_starting_never_takes_the_queue_of_a_live_sibling_and_a_deleted_queue_is_created_again()
    {
        using var server = await ServerAsync(new DoubleBehavior());
        using var first = await CallerAsync();
        using var sqs = localStack.Sqs();
        var prefix = AwsSnsSqsNames.ReplyQueuePrefixFor("pt-", _caller);
        Assert.Equal(new DoubleResponse(2), await Sender(first).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(1)));

        using var second = await CallerAsync();   // same application: its start sweeps abandoned queues, but the first one's is fresh
        Assert.Equal(new DoubleResponse(6), await Sender(second).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(3)));
        Assert.Equal(2, ((await sqs.ListQueuesAsync(prefix)).QueueUrls ?? []).Count);
        Assert.Equal(new DoubleResponse(8), await Sender(first).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(4)));

        foreach (var url in (await sqs.ListQueuesAsync(prefix)).QueueUrls ?? []) await sqs.DeleteQueueAsync(url);   // taken from under both
        var answered = false;
        for (var attempt = 0; attempt < 3 && !answered; attempt++)
        {
            try
            {
                Assert.Equal(new DoubleResponse(10), await Sender(first).RequestAsync<DoubleRequest, DoubleResponse>(_responder, new DoubleRequest(5), new RequestOptions { Timeout = TimeSpan.FromSeconds(5) }));
                answered = true;
            }
            catch (RequestTimeoutException) { /* a reply sent while the queue was missing is lost; the next request finds it created again */ }
        }
        Assert.True(answered);
        await first.StopAsync(); await second.StopAsync(); await server.StopAsync();
    }

    [Fact]
    public async Task A_request_that_never_left_does_not_keep_the_process_polling()
    {
        using var caller = await CallerAsync();
        await Assert.ThrowsAsync<EndpointNotFoundException>(() =>
            Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>("nobody-home", new DoubleRequest(1), new RequestOptions { Timeout = TimeSpan.FromMinutes(5) }));
        var transport = (AwsSnsSqsTransport)caller.Services.GetRequiredService<IMessageTransport>();
        var pending = typeof(AwsSnsSqsTransport).GetField("_pendingReplies", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(transport)!;
        Assert.Equal(0, (int)pending.GetType().GetProperty("Count")!.GetValue(pending)!);
        await caller.StopAsync();
    }
}
