using Amazon.Runtime;
using Amazon.SQS;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.AwsSnsSqs;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Client.Publishing;
using PolyTransit.Publishing;
using PolyTransit.Transport;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// Request/response through the whole stack on a real Service Bus namespace and a real AWS account (#402, #295, docs/live-cloud.md, docs/request-response-cloud-design.md).
/// Azure: the requesting application creates its session-enabled <c>&lt;app&gt;._reply</c> queue (create-if-missing). AWS: the requesting process creates its own short-lived reply queue and deletes it at a graceful stop.
/// Gated by <c>POLYTRANSIT_ASB_CONNECTION_STRING</c> and <c>POLYTRANSIT_AWS_SMOKE=1</c>; applications are <c>smoke-*</c> / prefix <c>ptsmoke-</c>, removed in <c>finally</c>.
/// </summary>
public sealed class RequestResponseLiveTests(TestRegistry registry) : IClassFixture<TestRegistry>
{
    private const string RequestSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["n"],"properties":{"n":{"type":"integer"}}}""";
    private const string ResponseSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["doubled"],"properties":{"doubled":{"type":"integer","minimum":0}}}""";
    private const string Contract = "tests.double-request";

    private async Task<IHost> StartAsync(string app, Action<MessagingOptions> transport, Action<MessagingOptions> configure, DoubleBehavior? behavior = null)
    {
        await registry.SeedSchemaAsync("tests.double-request", "1.0", RequestSchema);
        await registry.SeedSchemaAsync("tests.double-response", "1.0", ResponseSchema);
        var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l => l.SetMinimumLevel(LogLevel.Warning))
            .ConfigureServices(s =>
            {
                if (behavior is not null) s.AddSingleton(behavior);
                s.AddMessaging(o => { o.ApplicationName = app; o.UseContractRegistry("http://registry"); transport(o); configure(o); });
                s.AddSingleton<IContractRegistryClient>(new HttpContractRegistryClient(registry.CreateClient()));
            })
            .Build();
        await host.StartAsync();
        return host;
    }

    private static IRequestSender Sender(IHost app) => app.Services.GetRequiredService<IRequestSender>();

    /// <summary>A just-created command queue is not immediately found by a sender on a real service: retry the first request until it is.</summary>
    private static async Task<DoubleResponse> FirstRequestAsync(IHost caller, string endpoint, DoubleRequest request)
    {
        var started = DateTime.UtcNow;
        while (true)
        {
            try { return await Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(endpoint, request, new RequestOptions { CorrelationId = "order-42", Timeout = TimeSpan.FromSeconds(30) }); }
            catch (EndpointNotFoundException) when (DateTime.UtcNow - started < TimeSpan.FromSeconds(90)) { await Task.Delay(1000); }
        }
    }

    [RealServiceBusFact]
    public async Task Azure_a_request_gets_its_typed_response_through_the_callers_reply_session()
    {
        var cs = Environment.GetEnvironmentVariable(RealServiceBusFactAttribute.Variable)!;
        var run = Guid.NewGuid().ToString("N")[..8];
        string responder = "smoke-req-srv-" + run, caller = "smoke-req-cal-" + run;
        void Transport(MessagingOptions o) => o.UseAzureServiceBus(b => { b.ConnectionString = cs; b.ProvisioningMode = TransportProvisioningMode.CreateIfMissing; });
        var management = new ServiceBusAdministrationClient(cs);
        IHost? server = null, asker = null;
        try
        {
            server = await StartAsync(responder, Transport, o => o.AddRequestHandler<DoubleRequest, DoubleResponse, DoubleRequestHandler>(), new DoubleBehavior());
            asker = await StartAsync(caller, Transport, o => o.AddRequestSender<DoubleRequest, DoubleResponse>());
            Assert.Equal(new DoubleResponse(42), await FirstRequestAsync(asker, responder, new DoubleRequest(21)));
            server.Services.GetRequiredService<DoubleBehavior>().Run = _ => throw new RequestFailureException("order-not-found", "no order 7");
            var ex = await Assert.ThrowsAsync<RequestFailedException>(() => Sender(asker).RequestAsync<DoubleRequest, DoubleResponse>(responder, new DoubleRequest(7), new RequestOptions { Timeout = TimeSpan.FromSeconds(30) }));
            Assert.Equal(("order-not-found", "no order 7"), (ex.Code, ex.Reason));
            server.Services.GetRequiredService<DoubleBehavior>().Run = c => Task.FromResult(new DoubleResponse(c.Message.N * 2));
            var results = await Task.WhenAll(Enumerable.Range(1, 5).Select(n => Sender(asker).RequestAsync<DoubleRequest, DoubleResponse>(responder, new DoubleRequest(n), new RequestOptions { Timeout = TimeSpan.FromSeconds(60) })));
            Assert.Equal(Enumerable.Range(1, 5).Select(n => n * 2), results.Select(r => r.Doubled));
        }
        finally
        {
            foreach (var host in new[] { asker, server }) { try { if (host is not null) await host.StopAsync(); } catch (Exception) { /* keep going */ } host?.Dispose(); }
            foreach (var queue in new[] { caller + "._reply", AzureServiceBusNames.CommandQueueFor(responder, Contract) }) { try { await management.DeleteQueueAsync(queue); } catch (Azure.RequestFailedException) { /* already gone */ } }
        }
    }

    [RealAwsFact]
    public async Task Aws_a_request_gets_its_typed_response_and_the_reply_queue_lives_only_while_the_process_runs()
    {
        const string prefix = "ptsmoke-";
        var run = Guid.NewGuid().ToString("N")[..8];
        string responder = "smokersp" + run, caller = "smokecal" + run;
        void Transport(MessagingOptions o) => o.UseAwsSnsSqs(a => { a.ProvisioningMode = TransportProvisioningMode.CreateIfMissing; a.NamePrefix = prefix; });
        using var sqs = new AmazonSQSClient();
        var replyPrefix = AwsSnsSqsNames.ReplyQueuePrefixFor(prefix, caller);
        // No listing before the first request: a ListQueues by a prefix that matches nothing yet keeps answering empty for over a minute on a real account.
        async Task<int> ReplyQueuesAsync() => ((await sqs.ListQueuesAsync(prefix + caller)).QueueUrls ?? []).Count(u => u[(u.LastIndexOf('/') + 1)..].StartsWith(replyPrefix, StringComparison.Ordinal));
        var commandQueue = AwsSnsSqsNames.CommandQueueFor(prefix, responder, Contract);
        IHost? server = null, asker = null;
        var left = -1;
        try
        {
            server = await StartAsync(responder, Transport, o => o.AddRequestHandler<DoubleRequest, DoubleResponse, DoubleRequestHandler>(), new DoubleBehavior());
            asker = await StartAsync(caller, Transport, o => o.AddRequestSender<DoubleRequest, DoubleResponse>());
            Assert.Equal(new DoubleResponse(42), await FirstRequestAsync(asker, responder, new DoubleRequest(21)));
            var seen = 0;
            for (var i = 0; i < 40 && seen != 1; i++) { seen = await ReplyQueuesAsync(); if (seen != 1) await Task.Delay(1000); }   // listings are eventually consistent
            Assert.Equal(1, seen);
            server.Services.GetRequiredService<DoubleBehavior>().Run = _ => throw new RequestFailureException("order-not-found", "no order 7");
            var ex = await Assert.ThrowsAsync<RequestFailedException>(() => Sender(asker).RequestAsync<DoubleRequest, DoubleResponse>(responder, new DoubleRequest(7), new RequestOptions { Timeout = TimeSpan.FromSeconds(30) }));
            Assert.Equal("order-not-found", ex.Code);
            server.Services.GetRequiredService<DoubleBehavior>().Run = c => Task.FromResult(new DoubleResponse(c.Message.N * 2));
            var results = await Task.WhenAll(Enumerable.Range(1, 5).Select(n => Sender(asker).RequestAsync<DoubleRequest, DoubleResponse>(responder, new DoubleRequest(n), new RequestOptions { Timeout = TimeSpan.FromSeconds(60) })));
            Assert.Equal(Enumerable.Range(1, 5).Select(n => n * 2), results.Select(r => r.Doubled));
            await Assert.ThrowsAsync<EndpointNotFoundException>(() => Sender(asker).RequestAsync<DoubleRequest, DoubleResponse>("nobodyhome", new DoubleRequest(1)));   // reported, never created
        }
        finally
        {
            foreach (var host in new[] { asker, server }) { try { if (host is not null) await host.StopAsync(); } catch (Exception) { /* keep going */ } host?.Dispose(); }
            for (var i = 0; i < 40; i++)   // SQS keeps listing a deleted queue for up to a minute
            {
                left = await ReplyQueuesAsync();
                if (left == 0) break;
                await Task.Delay(3000);
            }
            foreach (var name in new[] { commandQueue, AwsSnsSqsNames.ParkingQueueFor(commandQueue) })
                try { await sqs.DeleteQueueAsync((await sqs.GetQueueUrlAsync(name)).QueueUrl); } catch (AmazonServiceException) { /* already gone */ }
        }
        Assert.Equal(0, left);   // deleted at a graceful stop
    }
}
