using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.AzureServiceBus;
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
/// Request/response through the whole stack on Azure Service Bus (docs/request-response-cloud-design.md): a session-enabled reply queue per application, one session per process.
/// The emulator entities come from the fixture's configuration: the request queue of <c>azapp1</c> and the reply queues of the first applications.
/// </summary>
[Collection("servicebus")]
public sealed class AzureRequestResponseTests(ServiceBusEmulatorFixture emulator, TestRegistry registry) : IClassFixture<TestRegistry>
{
    private const string RequestSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["n"],"properties":{"n":{"type":"integer"}}}""";
    private const string ResponseSchema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["doubled"],"properties":{"doubled":{"type":"integer","minimum":0}}}""";
    private static string Responder => ServiceBusEmulatorFixture.Apps[0];
    private static string Caller => ServiceBusEmulatorFixture.Apps[1];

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
                    o.UseAzureServiceBus(b =>
                    {
                        b.ConnectionString = emulator.ConnectionString;
                        b.ProvisioningMode = TransportProvisioningMode.VerifyExisting;
                        b.UseManagementApi = false;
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
        StartAsync(Responder, o => o.AddRequestHandler<DoubleRequest, DoubleResponse, DoubleRequestHandler>(), behavior);

    private Task<IHost> CallerAsync() => StartAsync(Caller, o => o.AddRequestSender<DoubleRequest, DoubleResponse>());

    private static IRequestSender Sender(IHost app) => app.Services.GetRequiredService<IRequestSender>();

    private static int Pending(IHost app) => app.Services.GetRequiredService<RequestCorrelator>().PendingCount;

    [Fact]
    public async Task A_request_gets_its_typed_response_and_a_deliberate_rejection_is_a_failed_response()
    {
        var behavior = new DoubleBehavior();
        using var server = await ServerAsync(behavior);
        using var caller = await CallerAsync();

        var response = await Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(Responder, new DoubleRequest(21), new RequestOptions { CorrelationId = "order-42" });
        Assert.Equal(new DoubleResponse(42), response);
        var headers = Assert.Single(behavior.Headers);
        Assert.Equal("request", headers["x-message-kind"]);
        Assert.True(ReplyAddresses.IsValid(headers["x-reply-to"]));
        Assert.Equal(0, Pending(caller));

        behavior.Run = _ => throw new RequestFailureException("order-not-found", "no order 7");
        var ex = await Assert.ThrowsAsync<RequestFailedException>(() => Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(Responder, new DoubleRequest(7)));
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
            Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(Responder, new DoubleRequest(1), new RequestOptions { Timeout = TimeSpan.FromSeconds(1) }));
        Assert.Equal(0, Pending(caller));

        gate.SetResult();                                  // the handler finishes and answers; nobody is waiting
        await Task.Delay(1500);
        Assert.Equal(0, Pending(caller));
        behavior.Run = c => Task.FromResult(new DoubleResponse(c.Message.N * 2));
        Assert.Equal(new DoubleResponse(10), await Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(Responder, new DoubleRequest(5)));   // still usable
        await caller.StopAsync();
        await server.StopAsync();
    }

    [Fact]
    public async Task Many_outstanding_requests_each_get_their_own_answer()
    {
        var behavior = new DoubleBehavior { Run = async c => { await Task.Delay(30 * (c.Message.N % 5)); return new DoubleResponse(c.Message.N * 2); } };
        using var server = await ServerAsync(behavior);
        using var caller = await CallerAsync();

        var results = await Task.WhenAll(Enumerable.Range(0, 30).Select(n => Sender(caller).RequestAsync<DoubleRequest, DoubleResponse>(Responder, new DoubleRequest(n))));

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
}
