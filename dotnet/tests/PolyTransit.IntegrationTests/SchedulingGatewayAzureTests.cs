using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using PolyTransit.AzureServiceBus;
using PolyTransit.Scheduling.Postgres;
using Testcontainers.ServiceBus;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// An Azure Service Bus emulator of its own for the scheduling gateway tests (the shared one is at the emulator's limit of 50 entities): the topics of the two gateway contracts, one
/// subscription for the consuming application and the command queue of an endpoint. The gateway runs against it in <c>VerifyExisting</c> mode, as against a production namespace.
/// </summary>
public sealed class GatewayServiceBusFixture : IAsyncLifetime
{
    public const string Consumer = "gwapp1";
    public static readonly string[] Contracts = ["orders.order-submitted", "orders.order-cancelled"];
    private ServiceBusContainer? _container;

    public string ConnectionString => _container!.GetConnectionString();

    public static string CommandQueue => AzureServiceBusNames.CommandQueueFor(Consumer, "orders.order-cancelled");

    private static string Config()
    {
        var topics = Contracts.Select(name => new
        {
            Name = name,
            Properties = new { DefaultMessageTimeToLive = "PT1H", RequiresDuplicateDetection = false },
            Subscriptions = new[]
            {
                new
                {
                    Name = Consumer,
                    Properties = new { DeadLetteringOnMessageExpiration = false, DefaultMessageTimeToLive = "PT1H", LockDuration = "PT30S", MaxDeliveryCount = 10, RequiresSession = false },
                    Rules = new[] { new { Name = AzureServiceBusNames.TargetRuleName, Properties = new { FilterType = "Sql", SqlFilter = new { SqlExpression = AzureServiceBusNames.TargetFilter(Consumer) } } } },
                },
            },
        }).ToArray();
        var queues = new[]
        {
            new { Name = CommandQueue, Properties = new { DeadLetteringOnMessageExpiration = false, DefaultMessageTimeToLive = "PT1H", LockDuration = "PT30S", MaxDeliveryCount = 10, RequiresSession = false } },
        };
        return JsonSerializer.Serialize(new { UserConfig = new { Namespaces = new[] { new { Name = "sbemulatorns", Queues = queues, Topics = topics } }, Logging = new { Type = "File" } } });
    }

    public async Task InitializeAsync()
    {
        var path = Path.Combine(Path.GetTempPath(), $"polytransit-sb-gateway-{Guid.NewGuid():N}.json");
        await File.WriteAllTextAsync(path, Config());
        _container = new ServiceBusBuilder("mcr.microsoft.com/azure-messaging/servicebus-emulator:latest").WithAcceptLicenseAgreement(true).WithConfig(path).Build();
        await _container.StartAsync();
    }

    public Task DisposeAsync() => _container is null ? Task.CompletedTask : _container.DisposeAsync().AsTask();

    /// <summary>The gateway's <c>Messaging</c> and transport settings for this emulator.</summary>
    public Dictionary<string, string?> GatewaySettings() => new()
    {
        ["Gateway:Transport"] = "azureservicebus",
        ["Messaging:AzureServiceBus:ConnectionString"] = ConnectionString,
        ["Messaging:AzureServiceBus:ProvisioningMode"] = "VerifyExisting",
        ["Messaging:AzureServiceBus:UseManagementApi"] = "false",
    };
}

[CollectionDefinition("gateway-servicebus")]
public sealed class GatewayServiceBusCollection : ICollectionFixture<GatewayServiceBusFixture>, ICollectionFixture<PostgresFixture>;

/// <summary>The scheduling gateway dispatching to Azure Service Bus (docs/scheduling-gateway-cloud-design.md): the shared scenarios, delivery, cancel and the transport checks, per engine.</summary>
[Collection("gateway-servicebus")]
public abstract class SchedulingGatewayAzureTests(string backend, TestRegistry registry, PostgresFixture pg, GatewayServiceBusFixture bus)
{
    private async Task<GatewayInstance> StartAsync(bool dispatch = false, string? connection = null, Dictionary<string, string?>? extra = null)
    {
        var settings = bus.GatewaySettings();
        foreach (var (k, v) in extra ?? []) settings[k] = v;
        return await GatewayInstance.StartAsync(backend, connection ?? await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString), registry, rabbit: null, dispatch, settings);
    }

    private static async Task<JsonElement> SendAsync(GatewayInstance gateway, HttpMethod method, string path, object? body = null, HttpStatusCode? expect = null)
    {
        using var response = await gateway.Client.SendAsync(gateway.Request(method, path, GatewayInstance.Token(), body));
        if (expect is not null) Assert.Equal(expect, response.StatusCode);
        var text = await response.Content.ReadAsStringAsync();
        return text.Length == 0 ? default : JsonDocument.Parse(text).RootElement.Clone();
    }

    private async Task<ServiceBusReceivedMessage?> ReceiveAsync(ServiceBusClient client, Func<ServiceBusReceivedMessage, bool> match, TimeSpan timeout, string? topic = null, string? queue = null)
    {
        await using var receiver = queue is not null
            ? client.CreateReceiver(queue)
            : client.CreateReceiver(topic, GatewayServiceBusFixture.Consumer);
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2));
            if (message is null) continue;
            await receiver.CompleteMessageAsync(message);
            if (match(message)) return message;
        }
        return null;
    }

    [Fact]
    public async Task Capabilities_report_the_transport_and_the_shared_scenarios_pass()
    {
        await using var gateway = await StartAsync();
        var caps = await SendAsync(gateway, HttpMethod.Get, "/v1/capabilities", expect: HttpStatusCode.OK);
        Assert.Equal("azureservicebus", caps.GetProperty("transport").GetString());

        var token = GatewayInstance.Token();
        foreach (var name in SchedulingConformance.ScenarioNames())
        {
            var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(SchedulingConformance.Dir(), "scenarios", name + ".json"))).RootElement;
            var vars = SchedulingConformance.Vars(doc);
            foreach (var step in doc.GetProperty("steps").EnumerateArray())
            {
                var label = $"{backend}/azure/{name}/{step.GetProperty("name").GetString()}";
                var r = step.GetProperty("request");
                using var request = gateway.Request(new HttpMethod(r.GetProperty("method").GetString()!), SchedulingConformance.Render(r.GetProperty("path").GetString()!, vars), token,
                    r.TryGetProperty("body", out var b) ? SchedulingConformance.Render(b, vars) : null, r.TryGetProperty("rawBody", out var raw) ? raw.GetString() : null);
                using var response = await gateway.Client.SendAsync(request);
                var text = await response.Content.ReadAsStringAsync();
                var expect = step.GetProperty("expect");
                Assert.True((int)response.StatusCode == expect.GetProperty("status").GetInt32(), $"{label}: expected {expect.GetProperty("status")}, got {(int)response.StatusCode}: {text}");
                var body = string.IsNullOrEmpty(text) ? (JsonElement?)null : JsonDocument.Parse(text).RootElement;
                if (expect.TryGetProperty("body", out var eb)) SchedulingConformance.Match(SchedulingConformance.Render(eb, vars), body, label);
                if (step.TryGetProperty("capture", out var capture))
                    foreach (var cap in capture.EnumerateObject()) vars[cap.Name] = body!.Value.GetProperty(cap.Value.GetString()!).ToString();
            }
        }
    }

    [Fact]
    public async Task A_scheduled_event_reaches_the_topic_once_after_the_due_time_with_the_same_message_id()
    {
        await using var gateway = await StartAsync(dispatch: true);
        await using var client = new ServiceBusClient(bus.ConnectionString);
        var order = Guid.NewGuid();
        var due = DateTimeOffset.UtcNow.AddSeconds(4);

        var accepted = await SendAsync(gateway, HttpMethod.Post, "/v1/schedules", new
        {
            kind = "event", contract = "orders.order-submitted", contractVersion = "1.0", dueAtUtc = SchedulingConformance.Instant(due),
            payload = new { orderId = order, total = 42, submittedAt = "2030-01-01T00:00:00Z" }, correlationId = "from-python",
        }, HttpStatusCode.Accepted);
        Assert.Equal("not-confirmed", accepted.GetProperty("delivery").GetString());

        var early = await ReceiveAsync(client, m => m.Body.ToString().Contains(order.ToString()), TimeSpan.FromSeconds(2), topic: "orders.order-submitted");
        Assert.Null(early);   // accepted is not delivered

        var received = await ReceiveAsync(client, m => m.Body.ToString().Contains(order.ToString()), TimeSpan.FromSeconds(60), topic: "orders.order-submitted");
        Assert.NotNull(received);
        Assert.True(DateTimeOffset.UtcNow >= due - TimeSpan.FromMilliseconds(500));
        Assert.Equal(accepted.GetProperty("messageId").GetGuid().ToString(), received.MessageId);
        Assert.Equal("from-python", (string)received.ApplicationProperties["x-correlation-id"]);
        Assert.Equal("scheduling-gateway", (string)received.ApplicationProperties["x-source"]);

        Assert.Null(await ReceiveAsync(client, m => m.Body.ToString().Contains(order.ToString()), TimeSpan.FromSeconds(4), topic: "orders.order-submitted"));   // once
        var id = accepted.GetProperty("id").GetString();
        Assert.True(await Raw.UntilAsync(() => SendAsync(gateway, HttpMethod.Get, $"/v1/schedules/{id}").Result.GetProperty("status").GetString() == "dispatched", TimeSpan.FromSeconds(20)));
    }

    [Fact]
    public async Task A_scheduled_command_reaches_the_endpoints_queue_and_a_missing_queue_is_retried_and_never_created()
    {
        await using var gateway = await StartAsync(dispatch: true);
        await using var client = new ServiceBusClient(bus.ConnectionString);
        var order = Guid.NewGuid();
        var lost = Guid.NewGuid();
        object Command(Guid orderId, string endpoint) => new
        {
            kind = "command", contract = "orders.order-cancelled", contractVersion = "1.0", endpoint,
            dueAtUtc = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddSeconds(2)),
            payload = new { orderId, reason = "x", cancelledAt = "2030-01-01T00:00:00Z" },
        };
        await SendAsync(gateway, HttpMethod.Post, "/v1/schedules", Command(order, GatewayServiceBusFixture.Consumer), HttpStatusCode.Accepted);
        var missing = await SendAsync(gateway, HttpMethod.Post, "/v1/schedules", Command(lost, "nobody"), HttpStatusCode.Accepted);

        var received = await ReceiveAsync(client, m => m.Body.ToString().Contains(order.ToString()), TimeSpan.FromSeconds(60), queue: GatewayServiceBusFixture.CommandQueue);
        Assert.NotNull(received);

        // The endpoint "nobody" has no queue: the dispatch fails, is retried by the engine's bounded rules and the queue is never created by the gateway.
        var id = missing.GetProperty("id").GetString();
        JsonElement status = default;
        Assert.True(await Raw.UntilAsync(() =>
        {
            status = SendAsync(gateway, HttpMethod.Get, $"/v1/schedules/{id}").Result;
            return status.TryGetProperty("attempts", out var attempts) && attempts.ValueKind == JsonValueKind.Number && attempts.GetInt32() >= 1;
        }, TimeSpan.FromSeconds(30)), status.ToString());
        Assert.NotEqual("dispatched", status.GetProperty("status").GetString());
        await using var probe = client.CreateReceiver(AzureServiceBusNames.CommandQueueFor("nobody", "orders.order-cancelled"));
        var absent = await Assert.ThrowsAsync<ServiceBusException>(() => probe.PeekMessageAsync());   // the gateway did not create the queue
        Assert.Equal(ServiceBusFailureReason.MessagingEntityNotFound, absent.Reason);
    }

    [Fact]
    public async Task A_cancel_that_wins_the_race_publishes_nothing_and_a_late_one_is_a_409()
    {
        await using var gateway = await StartAsync(dispatch: true);
        await using var client = new ServiceBusClient(bus.ConnectionString);
        var keep = Guid.NewGuid();
        var drop = Guid.NewGuid();
        async Task<string> CreateAsync(Guid order, int seconds) => (await SendAsync(gateway, HttpMethod.Post, "/v1/schedules", new
        {
            kind = "event", contract = "orders.order-submitted", contractVersion = "1.0", dueAtUtc = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddSeconds(seconds)),
            payload = new { orderId = order, total = 1, submittedAt = "2030-01-01T00:00:00Z" },
        }, HttpStatusCode.Accepted)).GetProperty("id").GetString()!;
        var keepId = await CreateAsync(keep, 2);
        var dropId = await CreateAsync(drop, 30);
        await SendAsync(gateway, HttpMethod.Post, $"/v1/schedules/{dropId}/cancel", expect: HttpStatusCode.OK);

        Assert.NotNull(await ReceiveAsync(client, m => m.Body.ToString().Contains(keep.ToString()), TimeSpan.FromSeconds(60), topic: "orders.order-submitted"));
        Assert.True(await Raw.UntilAsync(() => SendAsync(gateway, HttpMethod.Get, $"/v1/schedules/{keepId}").Result.GetProperty("status").GetString() == "dispatched", TimeSpan.FromSeconds(20)));
        var late = await SendAsync(gateway, HttpMethod.Post, $"/v1/schedules/{keepId}/cancel", expect: HttpStatusCode.Conflict);
        Assert.Equal("too_late", late.GetProperty("code").GetString());
        Assert.Null(await ReceiveAsync(client, m => m.Body.ToString().Contains(drop.ToString()), TimeSpan.FromSeconds(3), topic: "orders.order-submitted"));
    }

    [Fact]
    public async Task A_gateway_for_another_transport_than_the_one_recorded_in_the_database_refuses_to_start()
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        await using (await StartAsync(connection: connection)) { }                     // records "azureservicebus"
        var ex = await Assert.ThrowsAsync<SchedulingTransportMismatchException>(async () =>
        {
            await using var other = await GatewayInstance.StartAsync(backend, connection, registry, rabbit: null, dispatch: false, new() { ["Gateway:Transport"] = "rabbitmq", ["Messaging:RabbitMq:Host"] = "localhost" });
        });
        Assert.Equal(("rabbitmq", "azureservicebus"), (ex.Configured, ex.Recorded));
        Assert.Contains("records 'azureservicebus'", ex.Message);
        Assert.Contains("'rabbitmq'", ex.Message);
    }

    [Theory]
    [InlineData(null, "Gateway:Transport is not set")]
    [InlineData("kafka", "Gateway:Transport is 'kafka'")]
    public async Task An_unset_or_unknown_transport_stops_the_gateway_at_start_with_the_accepted_values(string? value, string expected)
    {
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var gateway = await StartAsync(extra: new() { ["Gateway:Transport"] = value });
        });
        Assert.Contains(expected, ex.Message);
        Assert.Contains("'azureservicebus'", ex.Message);
    }
}

public class PostgresGatewayAzureTests(TestRegistry registry, PostgresFixture pg, GatewayServiceBusFixture bus) : SchedulingGatewayAzureTests("postgres", registry, pg, bus), IClassFixture<TestRegistry>;
public class HangfireGatewayAzureTests(TestRegistry registry, PostgresFixture pg, GatewayServiceBusFixture bus) : SchedulingGatewayAzureTests("hangfire", registry, pg, bus), IClassFixture<TestRegistry>;
public class QuartzGatewayAzureTests(TestRegistry registry, PostgresFixture pg, GatewayServiceBusFixture bus) : SchedulingGatewayAzureTests("quartz", registry, pg, bus), IClassFixture<TestRegistry>;
