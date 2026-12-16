using Amazon.Runtime;
using System.Text;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AwsSnsSqs;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;
using PolyTransit.Messages;
using PolyTransit.Transport;
using PolyTransit.Transport.Conformance;

namespace PolyTransit.IntegrationTests;

/// <summary>AWS specific behaviour of the SNS/SQS transport (PT-806) against LocalStack: what pre-provisioned resources must look like, and what happens to a message that is not PolyTransit's.</summary>
[Collection("localstack")]
public sealed class AwsSnsSqsTests(LocalStackFixture localStack)
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(60);

    private AwsSnsSqsTransport Transport(string app, Action<AwsSnsSqsOptions>? tune = null) =>
        new(new MessagingOptions { ApplicationName = app }, localStack.Options(tune), NullLogger<AwsSnsSqsTransport>.Instance);

    private static ConsumerEndpoint Endpoint(string contract, Recorder recorder) => new(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder));

    private AmazonSimpleNotificationServiceClient Sns() => new(LocalStackFixture.Credentials, new AmazonSimpleNotificationServiceConfig { ServiceURL = localStack.ServiceUrl, AuthenticationRegion = "us-east-1" });

    private static string Unique(string prefix) => prefix + Guid.NewGuid().ToString("N")[..8];

    /// <summary>What an administrator creates by hand: topic, parking queue, queue, subscription (raw delivery on or off).</summary>
    private async Task<(string QueueUrl, string QueueArn)> AdministerAsync(string app, string contract, bool subscribe, bool raw)
    {
        using var sns = Sns();
        using var sqs = localStack.Sqs();
        var topicArn = (await sns.CreateTopicAsync(AwsSnsSqsNames.TopicFor("pt-", contract))).TopicArn;
        var queueName = AwsSnsSqsNames.QueueFor("pt-", app, contract);
        await sqs.CreateQueueAsync(AwsSnsSqsNames.ParkingQueueFor(queueName));
        var url = (await sqs.CreateQueueAsync(queueName)).QueueUrl;
        var arn = (await sqs.GetQueueAttributesAsync(url, ["QueueArn"])).QueueARN;
        if (subscribe)
            await sns.SubscribeAsync(new SubscribeRequest { TopicArn = topicArn, Protocol = "sqs", Endpoint = arn, ReturnSubscriptionArn = true, Attributes = new Dictionary<string, string> { ["RawMessageDelivery"] = raw ? "true" : "false" } });
        return (url, arn);
    }

    [Fact]
    public async Task A_subscription_without_raw_message_delivery_is_refused_at_startup_because_the_queue_message_would_not_be_the_envelope()
    {
        var contract = Unique("aws.raw"); var app = Unique("rawapp");
        await AdministerAsync(app, contract, subscribe: true, raw: false);
        var transport = Transport(app, o => o.ProvisioningMode = TransportProvisioningMode.VerifyExisting);
        await transport.StartAsync(CancellationToken.None);
        try
        {
            var ex = await Assert.ThrowsAsync<TransportResourceMissingException>(() => transport.StartConsumingAsync([Endpoint(contract, new Recorder())], CancellationToken.None));
            Assert.Contains("RawMessageDelivery", ex.Message);
        }
        finally { await transport.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task A_queue_that_is_not_subscribed_to_the_topic_is_refused_at_startup()
    {
        var contract = Unique("aws.nosub"); var app = Unique("nosubapp");
        await AdministerAsync(app, contract, subscribe: false, raw: true);
        var transport = Transport(app, o => o.ProvisioningMode = TransportProvisioningMode.VerifyExisting);
        await transport.StartAsync(CancellationToken.None);
        try
        {
            var ex = await Assert.ThrowsAsync<TransportResourceMissingException>(() => transport.StartConsumingAsync([Endpoint(contract, new Recorder())], CancellationToken.None));
            Assert.Contains("not subscribed", ex.Message);
        }
        finally { await transport.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task A_publish_to_a_topic_that_does_not_exist_is_not_sent()
    {
        var contract = Unique("aws.notopic");
        var transport = Transport(Unique("pubapp"), o => { o.ProvisioningMode = TransportProvisioningMode.VerifyExisting; o.VerifyTopics = false; o.AccountId = "000000000000"; });
        await transport.StartAsync(CancellationToken.None);
        try
        {
            var ex = await Assert.ThrowsAsync<TransportResourceMissingException>(() => transport.PublishAsync(
                new OutboundTransportMessage(contract, Encoding.UTF8.GetBytes("{}"), new Dictionary<string, string> { [MessageHeaders.MessageId] = Guid.NewGuid().ToString() }), CancellationToken.None));
            Assert.Equal(PublishOutcome.NotSent, PublishOutcomeClassifier.Classify(ex));
        }
        finally { await transport.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task A_message_that_does_not_carry_polytransit_headers_is_parked_not_handled_and_not_lost()
    {
        var contract = Unique("aws.foreign"); var app = Unique("foreignapp");
        var recorder = new Recorder();
        var transport = Transport(app);
        await transport.StartAsync(CancellationToken.None);
        await transport.StartConsumingAsync([Endpoint(contract, recorder)], CancellationToken.None);
        try
        {
            using var sqs = localStack.Sqs();
            var queue = AwsSnsSqsNames.QueueFor("pt-", app, contract);
            await sqs.SendMessageAsync((await sqs.GetQueueUrlAsync(queue)).QueueUrl, "{\"not\":\"ours\"}");   // someone wrote straight to the queue
            var parkingUrl = (await sqs.GetQueueUrlAsync(AwsSnsSqsNames.ParkingQueueFor(queue))).QueueUrl;
            var deadline = DateTime.UtcNow + Wait;
            Message? parked = null;
            while (parked is null && DateTime.UtcNow < deadline)
                parked = (await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = parkingUrl, WaitTimeSeconds = 1, MessageAttributeNames = ["All"] })).Messages?.FirstOrDefault();
            Assert.NotNull(parked);
            Assert.Equal("{\"not\":\"ours\"}", parked!.Body);
            Assert.Equal("unrecognized", parked.MessageAttributes[AwsSnsSqsTransport.ParkedReasonAttribute].StringValue);
            Assert.Equal(0, recorder.Count);
        }
        finally { await transport.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task One_event_reaches_every_subscribed_application_once_with_the_canonical_id_and_headers_unchanged()
    {
        var contract = Unique("aws.fanout");
        var billing = new Recorder(); var audit = new Recorder();
        var consumers = new[] { (Transport(Unique("billing")), billing), (Transport(Unique("audit")), audit) };
        var publisher = Transport(Unique("pub"));
        try
        {
            foreach (var (transport, recorder) in consumers)
            {
                await transport.StartAsync(CancellationToken.None);
                await transport.StartConsumingAsync([Endpoint(contract, recorder)], CancellationToken.None);
            }
            await publisher.StartAsync(CancellationToken.None);
            await publisher.EnsureEventRouteAsync(contract, CancellationToken.None);
            var id = Guid.NewGuid().ToString();
            var headers = new Dictionary<string, string>
            {
                [MessageHeaders.MessageId] = id, [MessageHeaders.MessageType] = contract, [MessageHeaders.ContractVersion] = "1.0", [MessageHeaders.CorrelationId] = "corr", [MessageHeaders.CausationId] = "cause",
                [MessageHeaders.Source] = "orders", [MessageHeaders.TraceParent] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", [MessageHeaders.TraceState] = "vendor=1",
                ["x-custom-1"] = "a", ["x-custom-2"] = "b", ["x-custom-3"] = "c", ["x-custom-4"] = "d",   // more than the ten attributes SNS allows, in one attribute
            };
            await publisher.PublishAsync(new OutboundTransportMessage(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), headers), CancellationToken.None);
            Assert.True(await billing.WaitForAsync(r => r.Count >= 1, Wait));
            Assert.True(await audit.WaitForAsync(r => r.Count >= 1, Wait));
            await Task.Delay(TimeSpan.FromSeconds(2));
            foreach (var recorder in new[] { billing, audit })
            {
                var got = Assert.Single(recorder.Messages);
                Assert.Equal("{\"n\":1}", Encoding.UTF8.GetString(got.Body.Span));
                foreach (var (key, value) in headers) Assert.Equal(value, got.Headers[key]);   // the canonical id, not SNS's or SQS's, and every header
            }
        }
        finally
        {
            foreach (var (transport, _) in consumers) await transport.StopAsync(CancellationToken.None);
            await publisher.StopAsync(CancellationToken.None);
        }
    }
}

/// <summary>Point-to-point commands over SQS (PT-807) against LocalStack.</summary>
[Collection("localstack")]
public sealed class AwsSqsCommandTests(LocalStackFixture localStack)
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(60);

    private AwsSnsSqsTransport Transport(string app, Action<AwsSnsSqsOptions>? tune = null) =>
        new(new MessagingOptions { ApplicationName = app }, localStack.Options(tune), NullLogger<AwsSnsSqsTransport>.Instance);

    private static string Unique(string prefix) => prefix + Guid.NewGuid().ToString("N")[..8];

    private static ConsumerEndpoint Command(string contract, IInboundMessageHandler handler) => new(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), handler, IsCommand: true);

    private static OutboundTransportMessage Message(string contract, string endpoint, Guid id, string body = "{\"n\":1}") => new(contract, Encoding.UTF8.GetBytes(body), new Dictionary<string, string>
    {
        [MessageHeaders.MessageId] = id.ToString(), [MessageHeaders.CorrelationId] = "corr-" + id, [MessageHeaders.CausationId] = "cause-" + id,
        [MessageHeaders.TraceParent] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", [MessageHeaders.Endpoint] = endpoint,
    }, endpoint);

    [Fact]
    public async Task A_command_goes_straight_to_the_endpoint_queue_with_no_sns_and_keeps_its_envelope()
    {
        var contract = Unique("aws.cmd"); var app = Unique("cmdapp");
        var recorder = new Recorder();
        var receiver = Transport(app); var sender = Transport(Unique("sender"));
        await receiver.StartAsync(CancellationToken.None);
        await receiver.StartConsumingAsync([Command(contract, new ScriptedHandler(recorder))], CancellationToken.None);
        await sender.StartAsync(CancellationToken.None);
        try
        {
            var id = Guid.NewGuid();
            await sender.PublishAsync(Message(contract, app, id), CancellationToken.None);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait));
            var got = Assert.Single(recorder.Messages);
            Assert.Equal("{\"n\":1}", Encoding.UTF8.GetString(got.Body.Span));
            Assert.Equal(id.ToString(), got.Headers[MessageHeaders.MessageId]);
            Assert.Equal("corr-" + id, got.Headers[MessageHeaders.CorrelationId]);
            Assert.Equal("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", got.Headers[MessageHeaders.TraceParent]);

            using var sns = new Amazon.SimpleNotificationService.AmazonSimpleNotificationServiceClient(LocalStackFixture.Credentials, new Amazon.SimpleNotificationService.AmazonSimpleNotificationServiceConfig { ServiceURL = localStack.ServiceUrl, AuthenticationRegion = "us-east-1" });
            var topics = ((await sns.ListTopicsAsync()).Topics ?? []).Select(t => t.TopicArn);
            Assert.DoesNotContain(topics, t => t.EndsWith(AwsSnsSqsNames.TopicFor("pt-", contract), StringComparison.Ordinal));   // never an event: no topic was ever created
        }
        finally { await receiver.StopAsync(CancellationToken.None); await sender.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task A_command_to_a_missing_endpoint_is_reported_and_names_the_queue()
    {
        var contract = Unique("aws.nocmd");
        var sender = Transport(Unique("sender"), o => o.ProvisioningMode = TransportProvisioningMode.VerifyExisting);
        await sender.StartAsync(CancellationToken.None);
        try
        {
            var ex = await Assert.ThrowsAsync<EndpointNotFoundException>(() => sender.PublishAsync(Message(contract, "nobody", Guid.NewGuid()), CancellationToken.None));
            Assert.Equal("nobody", ex.Endpoint);
            Assert.Contains(AwsSnsSqsNames.CommandQueueFor("pt-", "nobody", contract), ex.Message);
            Assert.Equal(PublishOutcome.Unroutable, PublishOutcomeClassifier.Classify(ex));
        }
        finally { await sender.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task A_command_queue_that_was_not_provisioned_fails_the_receiver_at_startup_in_verify_mode()
    {
        var contract = Unique("aws.cmdverify"); var app = Unique("verifyapp");
        var receiver = Transport(app, o => o.ProvisioningMode = TransportProvisioningMode.VerifyExisting);
        await receiver.StartAsync(CancellationToken.None);
        try
        {
            var ex = await Assert.ThrowsAsync<TransportResourceMissingException>(() => receiver.StartConsumingAsync([Command(contract, new ScriptedHandler(new Recorder()))], CancellationToken.None));
            Assert.Contains(AwsSnsSqsNames.CommandQueueFor("pt-", app, contract), ex.Message);
        }
        finally { await receiver.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task A_duplicate_command_is_delivered_twice_with_the_same_id_and_the_inbox_runs_the_handler_once()
    {
        var contract = Unique("aws.cmddup"); var app = Unique("dupapp");
        var inbox = new PolyTransit.Client.Inbox.InMemoryInboxStore();
        var recorder = new Recorder();
        var ran = 0; var finished = 0;
        var handler = new ScriptedHandler(recorder, async (message, _, ct) =>
        {
            var key = message.Headers[MessageHeaders.MessageId];
            if ((await inbox.TryBeginAsync(app, key, TimeSpan.FromMinutes(1), ct)).Result == PolyTransit.Inbox.InboxBeginResult.Started)
            {
                Interlocked.Increment(ref ran);
                await inbox.CompleteAsync(app, key, ct);
            }
            Interlocked.Increment(ref finished);
            return InboundResult.Ack;
        });
        var receiver = Transport(app); var sender = Transport(Unique("sender"));
        await receiver.StartAsync(CancellationToken.None);
        await receiver.StartConsumingAsync([Command(contract, handler)], CancellationToken.None);
        await sender.StartAsync(CancellationToken.None);
        try
        {
            var id = Guid.NewGuid();
            await sender.PublishAsync(Message(contract, app, id), CancellationToken.None);
            await sender.PublishAsync(Message(contract, app, id), CancellationToken.None);   // a retry after an unknown outcome: standard queues deliver both
            var deadline = DateTime.UtcNow + Wait;
            while (Volatile.Read(ref finished) < 2 && DateTime.UtcNow < deadline) await Task.Delay(50);
            Assert.Equal(2, Volatile.Read(ref finished));
            Assert.All(recorder.Ids, got => Assert.Equal(id.ToString(), got));
            Assert.Equal(1, Volatile.Read(ref ran));
        }
        finally { await receiver.StopAsync(CancellationToken.None); await sender.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task An_invalid_command_is_parked_with_its_errors_and_never_redelivered()
    {
        var contract = Unique("aws.cmdbad"); var app = Unique("badapp");
        var recorder = new Recorder();
        var handler = new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(InboundResult.Invalid("not a valid command", [new PolyTransit.Contracts.ValidationError("$.n", "must be a string")])));
        var receiver = Transport(app); var sender = Transport(Unique("sender"));
        await receiver.StartAsync(CancellationToken.None);
        await receiver.StartConsumingAsync([Command(contract, handler)], CancellationToken.None);
        await sender.StartAsync(CancellationToken.None);
        try
        {
            await sender.PublishAsync(Message(contract, app, Guid.NewGuid()), CancellationToken.None);
            using var sqs = localStack.Sqs();
            var parkingUrl = (await sqs.GetQueueUrlAsync(AwsSnsSqsNames.ParkingQueueFor(AwsSnsSqsNames.CommandQueueFor("pt-", app, contract)))).QueueUrl;
            var deadline = DateTime.UtcNow + Wait;
            Amazon.SQS.Model.Message? parked = null;
            while (parked is null && DateTime.UtcNow < deadline)
                parked = (await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = parkingUrl, WaitTimeSeconds = 1, MessageAttributeNames = ["All"] })).Messages?.FirstOrDefault();
            Assert.NotNull(parked);
            Assert.Equal("invalid", parked!.MessageAttributes[AwsSnsSqsTransport.ParkedReasonAttribute].StringValue);
            Assert.Contains("must be a string", parked.MessageAttributes[AwsSnsSqsTransport.HeadersAttribute].StringValue);
            await Task.Delay(TimeSpan.FromSeconds(7));   // longer than the visibility timeout: it must not come back to the handler
            Assert.Equal(1, recorder.Count);
        }
        finally { await receiver.StopAsync(CancellationToken.None); await sender.StopAsync(CancellationToken.None); }
    }
}

/// <summary>Runs only when <c>POLYTRANSIT_AWS_SMOKE=1</c>, against real AWS with the default credential chain and region: a disposable account is expected.</summary>
public sealed class RealAwsFactAttribute : FactAttribute
{
    public const string Variable = "POLYTRANSIT_AWS_SMOKE";

    public RealAwsFactAttribute()
    {
        if (Environment.GetEnvironmentVariable(Variable) != "1") Skip = $"Set {Variable}=1 (with AWS credentials and AWS_REGION for a disposable account) to run against real AWS.";
    }
}

public class AwsSnsSqsRealAwsTests
{
    [RealAwsFact]
    public async Task Create_if_missing_provisions_topic_queue_and_subscription_and_an_event_flows_end_to_end()
    {
        var contract = "smoke.s" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke" + Guid.NewGuid().ToString("N")[..8];
        var options = new AwsSnsSqsOptions { ProvisioningMode = TransportProvisioningMode.CreateIfMissing, NamePrefix = "ptsmoke-" };
        var consumer = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var publisher = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = "smokepub" }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var recorder = new Recorder();
        var topic = AwsSnsSqsNames.TopicFor(options.NamePrefix, contract);
        var queue = AwsSnsSqsNames.QueueFor(options.NamePrefix, app, contract);
        try
        {
            await consumer.StartAsync(CancellationToken.None);
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder))], CancellationToken.None);
            await publisher.StartAsync(CancellationToken.None);
            await publisher.EnsureEventRouteAsync(contract, CancellationToken.None);
            var id = Guid.NewGuid().ToString();
            await publisher.PublishAsync(new OutboundTransportMessage(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string> { [MessageHeaders.MessageId] = id }), CancellationToken.None);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, TimeSpan.FromSeconds(90)));
            Assert.Equal(id, Assert.Single(recorder.Ids));
        }
        finally
        {
            try { await consumer.StopAsync(CancellationToken.None); }
            finally
            {
                try { await publisher.StopAsync(CancellationToken.None); }
                finally
                {
                    using var sqs = new AmazonSQSClient();
                    using var sns = new AmazonSimpleNotificationServiceClient();
                    foreach (var name in new[] { queue, AwsSnsSqsNames.ParkingQueueFor(queue) })
                        try { await sqs.DeleteQueueAsync((await sqs.GetQueueUrlAsync(name)).QueueUrl); } catch (AmazonServiceException) { /* already gone */ }
                    try { await sns.DeleteTopicAsync(new DeleteTopicRequest { TopicArn = (await sns.CreateTopicAsync(topic)).TopicArn }); } catch (AmazonServiceException) { /* already gone */ }
                }
            }
        }
    }

    [RealAwsFact]
    public async Task Commands_missing_endpoints_and_parking_work_on_real_aws()
    {
        var contract = "smoke.c" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke" + Guid.NewGuid().ToString("N")[..8];
        var options = new AwsSnsSqsOptions { ProvisioningMode = TransportProvisioningMode.CreateIfMissing, NamePrefix = "ptsmoke-", ParkingDepthInterval = TimeSpan.FromSeconds(5) };
        var receiver = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var sender = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = "smokesend" }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var recorder = new Recorder();
        var queue = AwsSnsSqsNames.CommandQueueFor(options.NamePrefix, app, contract);
        OutboundTransportMessage Command(Guid id) => new(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string> { [MessageHeaders.MessageId] = id.ToString() }, app);
        try
        {
            await sender.StartAsync(CancellationToken.None);
            await Assert.ThrowsAsync<EndpointNotFoundException>(() => sender.PublishAsync(Command(Guid.NewGuid()), CancellationToken.None));   // not provisioned yet
            await receiver.StartAsync(CancellationToken.None);
            await receiver.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(InboundResult.Faulted("smoke fault"))), IsCommand: true)], CancellationToken.None);
            var started = DateTime.UtcNow;
            while (true)   // a just-created SQS queue is not visible to every request at once
            {
                try { await sender.PublishAsync(Command(Guid.NewGuid()), CancellationToken.None); break; }
                catch (EndpointNotFoundException) when (DateTime.UtcNow - started < TimeSpan.FromSeconds(60)) { await Task.Delay(1000); }
            }
            Console.WriteLine($"command accepted {(DateTime.UtcNow - started).TotalSeconds:F1}s after the receiver started");
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, TimeSpan.FromSeconds(90)));
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(90);
            while (AwsSnsSqsTelemetry.ParkingDepth(queue) is not 1 && DateTime.UtcNow < deadline) await Task.Delay(1000);
            Assert.Equal(1, AwsSnsSqsTelemetry.ParkingDepth(queue));
        }
        finally
        {
            try { await receiver.StopAsync(CancellationToken.None); }
            finally
            {
                try { await sender.StopAsync(CancellationToken.None); }
                finally
                {
                    using var sqs = new AmazonSQSClient();
                    foreach (var name in new[] { queue, AwsSnsSqsNames.ParkingQueueFor(queue) })
                        try { await sqs.DeleteQueueAsync((await sqs.GetQueueUrlAsync(name)).QueueUrl); } catch (AmazonServiceException) { /* already gone */ }
                }
            }
        }
    }

    /// <summary>What LocalStack cannot prove: the queue policy the transport writes admits only the contract's own topic (a foreign topic subscribed to the queue is not delivered).</summary>
    [RealAwsFact]
    public async Task The_queue_policy_admits_only_the_contracts_own_topic()
    {
        var contract = "smoke.p" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke" + Guid.NewGuid().ToString("N")[..8];
        var options = new AwsSnsSqsOptions { ProvisioningMode = TransportProvisioningMode.CreateIfMissing, NamePrefix = "ptsmoke-" };
        var consumer = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var recorder = new Recorder();
        var queue = AwsSnsSqsNames.QueueFor(options.NamePrefix, app, contract);
        var topic = AwsSnsSqsNames.TopicFor(options.NamePrefix, contract);
        var foreign = "ptsmoke-foreign-" + Guid.NewGuid().ToString("N")[..8];
        using var sqs = new AmazonSQSClient();
        using var sns = new AmazonSimpleNotificationServiceClient();
        string? foreignArn = null;
        try
        {
            await consumer.StartAsync(CancellationToken.None);
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder))], CancellationToken.None);
            var url = (await sqs.GetQueueUrlAsync(queue)).QueueUrl;
            var queueArn = (await sqs.GetQueueAttributesAsync(url, ["QueueArn"])).Attributes["QueueArn"];
            foreignArn = (await sns.CreateTopicAsync(foreign)).TopicArn;
            await sns.SubscribeAsync(new SubscribeRequest { TopicArn = foreignArn, Protocol = "sqs", Endpoint = queueArn, Attributes = new Dictionary<string, string> { ["RawMessageDelivery"] = "true" } });
            var subscription = (await sns.ListSubscriptionsByTopicAsync(foreignArn)).Subscriptions.Single();
            Assert.NotEqual("PendingConfirmation", subscription.SubscriptionArn);   // the subscription is live, so a denial can only come from the queue policy
            await sns.PublishAsync(foreignArn, "{\"from\":\"a topic the queue policy does not admit\"}");
            await Task.Delay(TimeSpan.FromSeconds(20));

            // Denied means: nothing reached the queue (it would be consumed and parked as unrecognized) and the policy names only the contract's own topic.
            var topicArn = (await sns.CreateTopicAsync(topic)).TopicArn;
            var policy = (await sqs.GetQueueAttributesAsync(url, ["Policy"])).Attributes["Policy"];
            Assert.Contains(topicArn, policy);
            Assert.DoesNotContain(foreignArn, policy);
            Assert.Contains("aws:SourceArn", policy);
            Assert.Equal(0, recorder.Count);
            var parkingUrl = (await sqs.GetQueueUrlAsync(AwsSnsSqsNames.ParkingQueueFor(queue))).QueueUrl;
            var parked = (await sqs.GetQueueAttributesAsync(parkingUrl, ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])).Attributes;
            Assert.Equal("0", parked["ApproximateNumberOfMessages"]);
            Assert.Equal("0", parked["ApproximateNumberOfMessagesNotVisible"]);

            var publisher = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = "smokepub" }, options, NullLogger<AwsSnsSqsTransport>.Instance);
            try
            {
                await publisher.StartAsync(CancellationToken.None);
                await publisher.EnsureEventRouteAsync(contract, CancellationToken.None);
                await publisher.PublishAsync(new OutboundTransportMessage(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string> { [MessageHeaders.MessageId] = Guid.NewGuid().ToString() }), CancellationToken.None);
                Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, TimeSpan.FromSeconds(90)), "the contract's own topic is admitted");
            }
            finally { await publisher.StopAsync(CancellationToken.None); }
        }
        finally
        {
            try { await consumer.StopAsync(CancellationToken.None); }
            finally
            {
                foreach (var name in new[] { queue, AwsSnsSqsNames.ParkingQueueFor(queue) })
                    try { await sqs.DeleteQueueAsync((await sqs.GetQueueUrlAsync(name)).QueueUrl); } catch (AmazonServiceException) { /* already gone */ }
                if (foreignArn is not null) try { await sns.DeleteTopicAsync(foreignArn); } catch (AmazonServiceException) { /* already gone */ }
                try { await sns.DeleteTopicAsync((await sns.CreateTopicAsync(topic)).TopicArn); } catch (AmazonServiceException) { /* already gone */ }
            }
        }
    }

    /// <summary>The outbox dispatcher over real SNS/SQS: identity and trace context arrive unchanged and a re-dispatch after a death before "sent" keeps the message id.</summary>
    [RealAwsFact]
    public async Task Outbox_dispatch_keeps_identity_and_trace_context_on_real_aws()
    {
        var contract = "smoke.o" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke" + Guid.NewGuid().ToString("N")[..8];
        var options = new AwsSnsSqsOptions { ProvisioningMode = TransportProvisioningMode.CreateIfMissing, NamePrefix = "ptsmoke-" };
        var consumer = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var publisher = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = "smokepub" }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var recorder = new Recorder();
        var queue = AwsSnsSqsNames.QueueFor(options.NamePrefix, app, contract);
        var topic = AwsSnsSqsNames.TopicFor(options.NamePrefix, contract);
        const string traceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        try
        {
            await consumer.StartAsync(CancellationToken.None);
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder))], CancellationToken.None);
            await publisher.StartAsync(CancellationToken.None);
            await publisher.EnsureEventRouteAsync(contract, CancellationToken.None);
            var id = Guid.NewGuid();
            var store = new InMemoryOutboxStore { FailNextMarkSent = true };
            store.Add(new NewOutboxEntry(id, contract, null, null, new Dictionary<string, string>
            {
                [MessageHeaders.MessageId] = id.ToString(), [MessageHeaders.MessageType] = contract, [MessageHeaders.CorrelationId] = "smoke-corr", [MessageHeaders.TraceParent] = traceParent,
            }, "{\"n\":1}"));
            var dispatcher = new OutboxBatchPublisher(store, publisher, new OutboxOptions { Lease = TimeSpan.FromSeconds(4), RetryInitialDelay = TimeSpan.FromMilliseconds(200), RetryMaxDelay = TimeSpan.FromMilliseconds(500) }, NullLogger<OutboxBatchPublisher>.Instance);
            await Assert.ThrowsAsync<IOException>(() => dispatcher.DispatchOnceAsync(CancellationToken.None));   // accepted by SNS, then "died" before recording it
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
            while (store.Count(OutboxState.Sent) < 1 && DateTime.UtcNow < deadline)
            {
                try { await dispatcher.DispatchOnceAsync(CancellationToken.None); } catch (Exception ex) when (ex is not OperationCanceledException) { /* a transient cloud error: the row stays pending and the next pass retries */ }
                await Task.Delay(500);
            }
            Assert.Equal(1, store.Count(OutboxState.Sent));
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, TimeSpan.FromSeconds(90)), "at least once: published again after the lease expired");
            Assert.All(recorder.Messages, m =>
            {
                Assert.Equal(id.ToString(), m.Headers[MessageHeaders.MessageId]);
                Assert.Equal("smoke-corr", m.Headers[MessageHeaders.CorrelationId]);
                Assert.Equal(traceParent, m.Headers[MessageHeaders.TraceParent]);
            });
        }
        finally
        {
            try { await consumer.StopAsync(CancellationToken.None); }
            finally
            {
                try { await publisher.StopAsync(CancellationToken.None); }
                finally
                {
                    using var sqs = new AmazonSQSClient();
                    using var sns = new AmazonSimpleNotificationServiceClient();
                    foreach (var name in new[] { queue, AwsSnsSqsNames.ParkingQueueFor(queue) })
                        try { await sqs.DeleteQueueAsync((await sqs.GetQueueUrlAsync(name)).QueueUrl); } catch (AmazonServiceException) { /* already gone */ }
                    try { await sns.DeleteTopicAsync((await sns.CreateTopicAsync(topic)).TopicArn); } catch (AmazonServiceException) { /* already gone */ }
                }
            }
        }
    }

    // ---- PT-957 phase 2: reliability on real AWS (retry, redrive, duplicate with the inbox) ----------------------------------------------------------------

    private static AwsSnsSqsOptions Options(Action<AwsSnsSqsOptions>? tune = null)
    {
        var options = new AwsSnsSqsOptions { ProvisioningMode = TransportProvisioningMode.CreateIfMissing, NamePrefix = "ptsmoke-" };
        tune?.Invoke(options);
        return options;
    }

    private static AwsSnsSqsTransport Transport(string app, AwsSnsSqsOptions options, Action<MessagingOptions>? tune = null)
    {
        var messaging = new MessagingOptions { ApplicationName = app };
        tune?.Invoke(messaging);
        return new AwsSnsSqsTransport(messaging, options, NullLogger<AwsSnsSqsTransport>.Instance);
    }

    private static OutboundTransportMessage Event(string contract, Guid id) => new(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string> { [MessageHeaders.MessageId] = id.ToString() });

    private static async Task DeleteAsync(string contract, params string[] apps)
    {
        using var sqs = new AmazonSQSClient();
        using var sns = new AmazonSimpleNotificationServiceClient();
        foreach (var app in apps)
            foreach (var name in new[] { AwsSnsSqsNames.QueueFor("ptsmoke-", app, contract), AwsSnsSqsNames.ParkingQueueFor(AwsSnsSqsNames.QueueFor("ptsmoke-", app, contract)) })
                try { await sqs.DeleteQueueAsync((await sqs.GetQueueUrlAsync(name)).QueueUrl); } catch (AmazonServiceException) { /* already gone */ }
        try { await sns.DeleteTopicAsync((await sns.CreateTopicAsync(AwsSnsSqsNames.TopicFor("ptsmoke-", contract))).TopicArn); } catch (AmazonServiceException) { /* already gone */ }
    }

    private static async Task StopAsync(params AwsSnsSqsTransport[] transports)
    {
        foreach (var transport in transports) try { await transport.StopAsync(CancellationToken.None); } catch (Exception) { /* cleanup must continue */ }
    }

    private static async Task PublishWhenVisibleAsync(AwsSnsSqsTransport publisher, string contract, params Guid[] ids)
    {
        await publisher.StartAsync(CancellationToken.None);
        await publisher.EnsureEventRouteAsync(contract, CancellationToken.None);
        foreach (var id in ids) await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
    }

    [RealAwsFact]
    public async Task A_handler_that_fails_twice_is_redelivered_with_the_same_message_id_and_then_succeeds_on_real_aws()
    {
        var contract = "smoke.r" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke" + Guid.NewGuid().ToString("N")[..8];
        var options = Options();
        var recorder = new Recorder();
        var consumer = Transport(app, options, m => { m.RetryInitialDelay = TimeSpan.FromSeconds(1); m.RetryMaxDelay = TimeSpan.FromSeconds(2); m.RetryJitter = false; });
        var publisher = Transport("smokepub", options);
        var id = Guid.NewGuid();
        try
        {
            await consumer.StartAsync(CancellationToken.None);
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder, (_, attempt, _) => Task.FromResult(attempt < 3 ? new InboundResult(InboundDisposition.Retry, "smoke retry") : InboundResult.Ack)))], CancellationToken.None);
            await PublishWhenVisibleAsync(publisher, contract, id);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 3, TimeSpan.FromSeconds(90)));
            await Task.Delay(TimeSpan.FromSeconds(8));   // no further delivery after the success
            Assert.Equal(3, recorder.Count);
            Assert.All(recorder.Ids, got => Assert.Equal(id.ToString(), got));
            Assert.Equal([0, 1, 2], recorder.Messages.Select(Recorder.RetryCount).ToArray());
        }
        finally { await StopAsync(consumer, publisher); await DeleteAsync(contract, app); }
    }

    [RealAwsFact]
    public async Task A_message_that_always_fails_is_moved_by_sqs_to_the_parking_queue_with_its_message_id_on_real_aws()
    {
        var contract = "smoke.d" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke" + Guid.NewGuid().ToString("N")[..8];
        var options = Options(o => { o.MaxReceiveCount = 3; o.VisibilityTimeout = TimeSpan.FromSeconds(5); });
        var recorder = new Recorder();
        var consumer = Transport(app, options);
        var publisher = Transport("smokepub", options);
        var id = Guid.NewGuid();
        var queue = AwsSnsSqsNames.QueueFor(options.NamePrefix, app, contract);
        try
        {
            await consumer.StartAsync(CancellationToken.None);
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder, (_, _, _) => throw new InvalidOperationException("smoke dependency down")))], CancellationToken.None);
            await PublishWhenVisibleAsync(publisher, contract, id);
            using var sqs = new AmazonSQSClient();
            var parkingUrl = (await sqs.GetQueueUrlAsync(AwsSnsSqsNames.ParkingQueueFor(queue))).QueueUrl;
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(100);
            Amazon.SQS.Model.Message? parked = null;
            while (parked is null && DateTime.UtcNow < deadline)
                parked = (await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = parkingUrl, WaitTimeSeconds = 2, VisibilityTimeout = 0, MessageAttributeNames = ["All"] })).Messages?.FirstOrDefault();
            Assert.NotNull(parked);
            Assert.Equal("{\"n\":1}", parked!.Body);
            Assert.Equal(id.ToString(), System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(parked.MessageAttributes[AwsSnsSqsTransport.HeadersAttribute].StringValue)![MessageHeaders.MessageId]);
            Assert.Equal(3, recorder.Count);   // SQS's own receive count (MaxReceiveCount), not PolyTransit's retry count
            Assert.All(recorder.Ids, got => Assert.Equal(id.ToString(), got));
        }
        finally { await StopAsync(consumer, publisher); await DeleteAsync(contract, app); }
    }

    [RealAwsFact]
    public async Task The_same_message_id_published_twice_runs_the_handler_effect_once_with_an_inbox_on_real_aws()
    {
        var contract = "smoke.u" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke" + Guid.NewGuid().ToString("N")[..8];
        var options = Options();
        var inbox = new PolyTransit.Client.Inbox.InMemoryInboxStore();
        var recorder = new Recorder();
        var ran = 0; var finished = 0;
        var handler = new ScriptedHandler(recorder, async (message, _, ct) =>
        {
            var key = message.Headers[MessageHeaders.MessageId];
            if ((await inbox.TryBeginAsync(app, key, TimeSpan.FromMinutes(1), ct)).Result == PolyTransit.Inbox.InboxBeginResult.Started)
            {
                Interlocked.Increment(ref ran);
                await inbox.CompleteAsync(app, key, ct);
            }
            Interlocked.Increment(ref finished);
            return InboundResult.Ack;
        });
        var consumer = Transport(app, options);
        var publisher = Transport("smokepub", options);
        var id = Guid.NewGuid();
        try
        {
            await consumer.StartAsync(CancellationToken.None);
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), handler)], CancellationToken.None);
            await PublishWhenVisibleAsync(publisher, contract, id, id);   // a publisher retry after an unknown outcome: the same id, accepted twice
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(90);
            while (Volatile.Read(ref finished) < 2 && DateTime.UtcNow < deadline) await Task.Delay(100);
            Assert.Equal(2, Volatile.Read(ref finished));
            Assert.All(recorder.Ids, got => Assert.Equal(id.ToString(), got));
            Assert.Equal(1, Volatile.Read(ref ran));
        }
        finally { await StopAsync(consumer, publisher); await DeleteAsync(contract, app); }
    }
}
