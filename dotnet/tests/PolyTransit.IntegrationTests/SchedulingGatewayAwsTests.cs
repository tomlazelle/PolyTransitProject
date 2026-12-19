using System.Net;
using System.Text.Json;
using Amazon.SimpleNotificationService;
using Amazon.SQS;
using Amazon.SQS.Model;
using PolyTransit.AwsSnsSqs;
using PolyTransit.Scheduling.Postgres;

namespace PolyTransit.IntegrationTests;

[CollectionDefinition("gateway-localstack")]
public sealed class GatewayLocalStackCollection : ICollectionFixture<LocalStackFixture>, ICollectionFixture<PostgresFixture>;

/// <summary>The scheduling gateway dispatching to AWS SNS/SQS (docs/scheduling-gateway-cloud-design.md) against LocalStack: the same behaviour as on RabbitMQ and Azure, per engine.</summary>
[Collection("gateway-localstack")]
public abstract class SchedulingGatewayAwsTests(string backend, TestRegistry registry, PostgresFixture pg, LocalStackFixture aws)
{
    private const string Consumer = "gwapp1";
    private const string Prefix = "pt-";
    private static readonly string[] Contracts = ["orders.order-submitted", "orders.order-cancelled"];

    private AmazonSQSClient Sqs() => aws.Sqs();
    private AmazonSimpleNotificationServiceClient Sns() => new(LocalStackFixture.Credentials, new AmazonSimpleNotificationServiceConfig { ServiceURL = aws.ServiceUrl, AuthenticationRegion = "us-east-1" });

    private async Task<GatewayInstance> StartAsync(bool dispatch = false, string? connection = null, Dictionary<string, string?>? extra = null)
    {
        // The gateway's transport uses the default credential chain, as in production. Only set when absent, with the same dummy values LocalStack accepts, so no other test sees a different credential.
        Environment.SetEnvironmentVariable("AWS_ACCESS_KEY_ID", Environment.GetEnvironmentVariable("AWS_ACCESS_KEY_ID") ?? "test");
        Environment.SetEnvironmentVariable("AWS_SECRET_ACCESS_KEY", Environment.GetEnvironmentVariable("AWS_SECRET_ACCESS_KEY") ?? "test");
        var settings = new Dictionary<string, string?>
        {
            ["Gateway:Transport"] = "awssnssqs",
            ["Messaging:AwsSnsSqs:ServiceUrl"] = aws.ServiceUrl,
            ["Messaging:AwsSnsSqs:Region"] = "us-east-1",
            ["Messaging:AwsSnsSqs:ProvisioningMode"] = "VerifyExisting",
        };
        foreach (var (k, v) in extra ?? []) settings[k] = v;
        return await GatewayInstance.StartAsync(backend, connection ?? await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString), registry, rabbit: null, dispatch, settings);
    }

    /// <summary>What infrastructure code provides: the topics, the consumer's queue subscribed to each with raw delivery, and the command queue of the endpoint.</summary>
    private async Task<string> ProvisionAsync(string contract)
    {
        using var sns = Sns();
        using var sqs = Sqs();
        var topic = (await sns.CreateTopicAsync(AwsSnsSqsNames.TopicFor(Prefix, contract))).TopicArn;
        var queueUrl = (await sqs.CreateQueueAsync(AwsSnsSqsNames.QueueFor(Prefix, Consumer, contract))).QueueUrl;
        var queueArn = (await sqs.GetQueueAttributesAsync(queueUrl, ["QueueArn"])).QueueARN;
        await sns.SubscribeAsync(new Amazon.SimpleNotificationService.Model.SubscribeRequest
        {
            TopicArn = topic, Protocol = "sqs", Endpoint = queueArn, Attributes = new() { ["RawMessageDelivery"] = "true" },
        });
        return queueUrl;
    }

    private async Task<string> ProvisionCommandQueueAsync()
    {
        using var sqs = Sqs();
        return (await sqs.CreateQueueAsync(AwsSnsSqsNames.CommandQueueFor(Prefix, Consumer, "orders.order-cancelled"))).QueueUrl;
    }

    private static async Task<JsonElement> SendAsync(GatewayInstance gateway, HttpMethod method, string path, object? body = null, HttpStatusCode? expect = null)
    {
        using var response = await gateway.Client.SendAsync(gateway.Request(method, path, GatewayInstance.Token(), body));
        if (expect is not null) Assert.Equal(expect, response.StatusCode);
        var text = await response.Content.ReadAsStringAsync();
        return text.Length == 0 ? default : JsonDocument.Parse(text).RootElement.Clone();
    }

    /// <summary>Receives from <paramref name="queueUrl"/> until a message whose body mentions <paramref name="needle"/> arrives; returns its body and headers.</summary>
    private async Task<(string Body, Dictionary<string, string> Headers)?> ReceiveAsync(string queueUrl, string needle, TimeSpan timeout)
    {
        using var sqs = Sqs();
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var batch = await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = queueUrl, MaxNumberOfMessages = 10, WaitTimeSeconds = 2, MessageAttributeNames = ["All"] });
            foreach (var m in batch.Messages ?? [])
            {
                await sqs.DeleteMessageAsync(queueUrl, m.ReceiptHandle);
                if (!m.Body.Contains(needle)) continue;
                var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(m.MessageAttributes[AwsSnsSqsTransport.HeadersAttribute].StringValue)!;
                return (m.Body, headers);
            }
        }
        return null;
    }

    [Fact]
    public async Task Capabilities_report_the_transport_and_the_shared_scenarios_pass()
    {
        foreach (var contract in Contracts) await ProvisionAsync(contract);
        await using var gateway = await StartAsync();
        var caps = await SendAsync(gateway, HttpMethod.Get, "/v1/capabilities", expect: HttpStatusCode.OK);
        Assert.Equal("awssnssqs", caps.GetProperty("transport").GetString());

        var token = GatewayInstance.Token();
        foreach (var name in SchedulingConformance.ScenarioNames())
        {
            var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(SchedulingConformance.Dir(), "scenarios", name + ".json"))).RootElement;
            var vars = SchedulingConformance.Vars(doc);
            foreach (var step in doc.GetProperty("steps").EnumerateArray())
            {
                var label = $"{backend}/aws/{name}/{step.GetProperty("name").GetString()}";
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
    public async Task A_scheduled_event_reaches_the_subscribed_queue_once_after_the_due_time_with_the_same_message_id()
    {
        var queue = await ProvisionAsync("orders.order-submitted");
        await ProvisionAsync("orders.order-cancelled");
        await using var gateway = await StartAsync(dispatch: true);
        var order = Guid.NewGuid();
        var due = DateTimeOffset.UtcNow.AddSeconds(4);

        var accepted = await SendAsync(gateway, HttpMethod.Post, "/v1/schedules", new
        {
            kind = "event", contract = "orders.order-submitted", contractVersion = "1.0", dueAtUtc = SchedulingConformance.Instant(due),
            payload = new { orderId = order, total = 42, submittedAt = "2030-01-01T00:00:00Z" }, correlationId = "from-python",
        }, HttpStatusCode.Accepted);
        Assert.Equal("not-confirmed", accepted.GetProperty("delivery").GetString());
        Assert.Null(await ReceiveAsync(queue, order.ToString(), TimeSpan.FromSeconds(2)));   // accepted is not delivered

        var received = await ReceiveAsync(queue, order.ToString(), TimeSpan.FromSeconds(60));
        Assert.NotNull(received);
        Assert.True(DateTimeOffset.UtcNow >= due - TimeSpan.FromMilliseconds(500));
        Assert.Equal(accepted.GetProperty("messageId").GetGuid().ToString(), received.Value.Headers["x-message-id"]);
        Assert.Equal("from-python", received.Value.Headers["x-correlation-id"]);
        Assert.Equal("scheduling-gateway", received.Value.Headers["x-source"]);
        Assert.Null(await ReceiveAsync(queue, order.ToString(), TimeSpan.FromSeconds(4)));   // once

        var id = accepted.GetProperty("id").GetString();
        Assert.True(await Raw.UntilAsync(() => SendAsync(gateway, HttpMethod.Get, $"/v1/schedules/{id}").Result.GetProperty("status").GetString() == "dispatched", TimeSpan.FromSeconds(20)));
    }

    [Fact]
    public async Task A_scheduled_command_reaches_the_endpoints_queue_and_a_missing_queue_is_retried_and_never_created()
    {
        await ProvisionAsync("orders.order-cancelled");
        var queue = await ProvisionCommandQueueAsync();
        await using var gateway = await StartAsync(dispatch: true);
        var order = Guid.NewGuid();
        var lost = Guid.NewGuid();
        object Command(Guid orderId, string endpoint) => new
        {
            kind = "command", contract = "orders.order-cancelled", contractVersion = "1.0", endpoint,
            dueAtUtc = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddSeconds(2)),
            payload = new { orderId, reason = "x", cancelledAt = "2030-01-01T00:00:00Z" },
        };
        await SendAsync(gateway, HttpMethod.Post, "/v1/schedules", Command(order, Consumer), HttpStatusCode.Accepted);
        var missing = await SendAsync(gateway, HttpMethod.Post, "/v1/schedules", Command(lost, "nobody"), HttpStatusCode.Accepted);

        Assert.NotNull(await ReceiveAsync(queue, order.ToString(), TimeSpan.FromSeconds(60)));

        var id = missing.GetProperty("id").GetString();
        JsonElement status = default;
        Assert.True(await Raw.UntilAsync(() =>
        {
            status = SendAsync(gateway, HttpMethod.Get, $"/v1/schedules/{id}").Result;
            return status.TryGetProperty("attempts", out var attempts) && attempts.ValueKind == JsonValueKind.Number && attempts.GetInt32() >= 1;
        }, TimeSpan.FromSeconds(30)), status.ToString());
        Assert.NotEqual("dispatched", status.GetProperty("status").GetString());
        using var sqs = Sqs();
        await Assert.ThrowsAsync<QueueDoesNotExistException>(() => sqs.GetQueueUrlAsync(AwsSnsSqsNames.CommandQueueFor(Prefix, "nobody", "orders.order-cancelled")));   // the gateway did not create it
    }

    [Fact]
    public async Task A_cancel_that_wins_the_race_publishes_nothing_and_a_late_one_is_a_409()
    {
        var queue = await ProvisionAsync("orders.order-submitted");
        await ProvisionAsync("orders.order-cancelled");
        await using var gateway = await StartAsync(dispatch: true);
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

        Assert.NotNull(await ReceiveAsync(queue, keep.ToString(), TimeSpan.FromSeconds(60)));
        Assert.True(await Raw.UntilAsync(() => SendAsync(gateway, HttpMethod.Get, $"/v1/schedules/{keepId}").Result.GetProperty("status").GetString() == "dispatched", TimeSpan.FromSeconds(20)));
        var late = await SendAsync(gateway, HttpMethod.Post, $"/v1/schedules/{keepId}/cancel", expect: HttpStatusCode.Conflict);
        Assert.Equal("too_late", late.GetProperty("code").GetString());
        Assert.Null(await ReceiveAsync(queue, drop.ToString(), TimeSpan.FromSeconds(3)));
    }

    [Fact]
    public async Task A_gateway_for_another_transport_than_the_one_recorded_in_the_database_refuses_to_start()
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        await using (await StartAsync(connection: connection)) { }                     // records "awssnssqs"
        var ex = await Assert.ThrowsAsync<SchedulingTransportMismatchException>(async () =>
        {
            await using var other = await GatewayInstance.StartAsync(backend, connection, registry, rabbit: null, dispatch: false, new() { ["Gateway:Transport"] = "rabbitmq", ["Messaging:RabbitMq:Host"] = "localhost" });
        });
        Assert.Equal(("rabbitmq", "awssnssqs"), (ex.Configured, ex.Recorded));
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
        Assert.Contains("'awssnssqs'", ex.Message);
    }
}

public class PostgresGatewayAwsTests(TestRegistry registry, PostgresFixture pg, LocalStackFixture aws) : SchedulingGatewayAwsTests("postgres", registry, pg, aws), IClassFixture<TestRegistry>;
public class HangfireGatewayAwsTests(TestRegistry registry, PostgresFixture pg, LocalStackFixture aws) : SchedulingGatewayAwsTests("hangfire", registry, pg, aws), IClassFixture<TestRegistry>;
public class QuartzGatewayAwsTests(TestRegistry registry, PostgresFixture pg, LocalStackFixture aws) : SchedulingGatewayAwsTests("quartz", registry, pg, aws), IClassFixture<TestRegistry>;
