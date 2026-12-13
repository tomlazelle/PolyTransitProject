using Amazon.Runtime;
using System.Text;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AwsSnsSqs;
using PolyTransit.Client.Configuration;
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
}
