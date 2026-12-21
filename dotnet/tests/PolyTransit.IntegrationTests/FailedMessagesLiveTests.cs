using System.Text;
using System.Text.Json;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AwsSnsSqs;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Configuration;
using PolyTransit.Messages;
using PolyTransit.Transport;
using PolyTransit.Transport.Conformance;
using AwsAdmin = PolyTransit.AwsSnsSqs.Admin;
using AzureAdmin = PolyTransit.AzureServiceBus.Admin;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// Failed-message scenarios on a real Service Bus namespace and a real AWS account (#404, #295, docs/live-cloud.md): the .NET twin of python/tests/test_failed_messages_live.py.
/// Gated by <c>POLYTRANSIT_ASB_CONNECTION_STRING</c> and <c>POLYTRANSIT_AWS_SMOKE=1</c>; contracts are <c>smoke.*</c>, applications <c>smoke-*</c> / prefix <c>ptsmoke-</c>, and each test removes what it created.
/// </summary>
public class FailedMessagesLiveTests
{
    private static string Letters() => new(Guid.NewGuid().ToString("N")[..8].Select(c => (char)('a' + Convert.ToInt32(c.ToString(), 16))).ToArray());   // a contract segment may not start with a digit

    private static async Task<T> EventuallyAsync<T>(Func<Task<T>> read, Func<T, bool> ok, int seconds = 60)
    {
        var deadline = DateTime.UtcNow.AddSeconds(seconds);
        while (true)
        {
            var value = await read();
            if (ok(value) || DateTime.UtcNow > deadline) return value;
            await Task.Delay(2000);
        }
    }

    private static OutboundTransportMessage Message(string contract, Guid id, string? endpoint = null) =>
        new(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string> { [MessageHeaders.MessageId] = id.ToString(), [MessageHeaders.MessageType] = contract, [MessageHeaders.ContractVersion] = "1.0" }, endpoint);

    [RealServiceBusFact]
    public async Task Azure_a_faulting_event_is_dead_lettered_counted_inspected_and_replayed()
    {
        var cs = Environment.GetEnvironmentVariable(RealServiceBusFactAttribute.Variable)!;
        var contract = "smoke.dlq." + Letters();
        var app = "smoke-dlq-" + Guid.NewGuid().ToString("N")[..8];
        var options = new AzureServiceBusOptions { ConnectionString = cs, ProvisioningMode = TransportProvisioningMode.CreateIfMissing };
        var consumer = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AzureServiceBusTransport>.Instance);
        var publisher = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = "smoke-dlq-pub" }, options, NullLogger<AzureServiceBusTransport>.Instance);
        var recorder = new Recorder();
        var management = new ServiceBusAdministrationClient(cs);
        await using var admin = new AzureAdmin.AzureFailedMessageAdmin(options);
        try
        {
            await consumer.StartAsync(CancellationToken.None);
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"),
                new ScriptedHandler(recorder, (_, attempt, _) => Task.FromResult(attempt == 1 ? InboundResult.Faulted("first delivery fails") : InboundResult.Ack)))], CancellationToken.None);
            await publisher.StartAsync(CancellationToken.None);
            await publisher.EnsureEventRouteAsync(contract, CancellationToken.None);
            var id = Guid.NewGuid();
            await publisher.PublishAsync(Message(contract, id), CancellationToken.None);
            var count = await EventuallyAsync<FailedMessageCount>(() => admin.CountEventsAsync(contract, app), c => c.Count == 1);
            Assert.Equal((1L, true, "management-api"), (count.Count, count.Exact, count.Method));
            var record = Assert.Single(await admin.InspectEventsAsync(contract, app));
            Assert.Equal(id.ToString(), record.MessageId);
            Assert.Equal("fault", record.NativeReason);
            Assert.Equal(FailureStage.ConsumerProcessing, record.FailureStage);
            Assert.Equal(app, record.ConsumerApplication);
            Assert.Equal($"{contract}/Subscriptions/{app}", record.OriginalDestination);
            var report = await admin.ReplayEventsAsync(contract, app, new AzureAdmin.ReplayOptions([id.ToString()]));
            Assert.Equal([id.ToString()], report.MessageIds);
            Assert.Null(report.Failure);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, TimeSpan.FromSeconds(60)), "the replayed message should be handled");
            Assert.Equal(0, (await EventuallyAsync(() => admin.CountEventsAsync(contract, app), c => c.Count == 0)).Count);
        }
        finally
        {
            foreach (var t in new[] { consumer, publisher }) { try { await t.StopAsync(CancellationToken.None); } catch (Exception) { /* keep going */ } }
            try { await management.DeleteTopicAsync(contract); } catch (Azure.RequestFailedException) { /* already gone */ }
        }
    }

    [RealServiceBusFact]
    public async Task Azure_a_faulting_command_is_dead_lettered_and_replayed_and_a_broker_dead_letter_keeps_its_own_reason()
    {
        var cs = Environment.GetEnvironmentVariable(RealServiceBusFactAttribute.Variable)!;
        var contract = "smoke.cmddlq." + Letters();
        var rawContract = "smoke.rawdlq." + Letters();
        var app = "smoke-cmddlq-" + Guid.NewGuid().ToString("N")[..8];
        var queue = AzureServiceBusNames.CommandQueueFor(app, contract);
        var rawQueue = AzureServiceBusNames.CommandQueueFor(app, rawContract);
        var options = new AzureServiceBusOptions { ConnectionString = cs, ProvisioningMode = TransportProvisioningMode.CreateIfMissing };
        var receiver = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AzureServiceBusTransport>.Instance);
        var sender = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = "smoke-cmddlq-sender" }, options, NullLogger<AzureServiceBusTransport>.Instance);
        var recorder = new Recorder();
        var management = new ServiceBusAdministrationClient(cs);
        await using var admin = new AzureAdmin.AzureFailedMessageAdmin(options);
        await using var client = new ServiceBusClient(cs);
        try
        {
            await receiver.StartAsync(CancellationToken.None);
            await receiver.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"),
                new ScriptedHandler(recorder, (_, attempt, _) => Task.FromResult(attempt == 1 ? InboundResult.Faulted("first delivery fails") : InboundResult.Ack)), IsCommand: true)], CancellationToken.None);
            await sender.StartAsync(CancellationToken.None);
            var id = Guid.NewGuid();
            var started = DateTime.UtcNow;
            while (true)   // a just-created queue is not immediately sendable on a real namespace
            {
                try { await sender.PublishAsync(Message(contract, id, app), CancellationToken.None); break; }
                catch (EndpointNotFoundException) when (DateTime.UtcNow - started < TimeSpan.FromSeconds(60)) { await Task.Delay(1000); }
            }
            var count = await EventuallyAsync(() => admin.CountCommandsAsync(app, contract), c => c.Count == 1);
            Assert.Equal((1L, true, "management-api"), (count.Count, count.Exact, count.Method));
            var record = Assert.Single(await admin.InspectCommandsAsync(app, contract));
            Assert.Equal(id.ToString(), record.MessageId);
            Assert.Equal("fault", record.NativeReason);
            Assert.Equal(queue, record.OriginalDestination);
            var report = await admin.ReplayCommandsAsync(app, contract, new AzureAdmin.ReplayOptions([id.ToString()]));
            Assert.Equal([id.ToString()], report.MessageIds);
            Assert.Null(report.Failure);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, TimeSpan.FromSeconds(60)), "the replayed command should be handled");

            // A broker dead-letter: the queue allows one delivery, so one abandoned receive moves the message with the broker's own reason.
            await management.CreateQueueAsync(new CreateQueueOptions(rawQueue) { MaxDeliveryCount = 1 });
            await using (var send = client.CreateSender(rawQueue))
                await send.SendMessageAsync(new ServiceBusMessage(Encoding.UTF8.GetBytes("{\"text\":\"raw\"}")) { ApplicationProperties = { [MessageHeaders.MessageId] = "raw-1", [MessageHeaders.MessageType] = rawContract, [MessageHeaders.ContractVersion] = "1.0" } });
            await using (var recv = client.CreateReceiver(rawQueue))
            {
                var message = await recv.ReceiveMessageAsync(TimeSpan.FromSeconds(30));
                Assert.NotNull(message);
                await recv.AbandonMessageAsync(message);
            }
            var parked = await EventuallyAsync(() => admin.InspectCommandsAsync(app, rawContract), r => r.Count == 1);
            var raw = Assert.Single(parked);
            Assert.Equal("MaxDeliveryCountExceeded", raw.NativeReason);
            Assert.Null(raw.FailureStage);
        }
        finally
        {
            foreach (var t in new[] { sender, receiver }) { try { await t.StopAsync(CancellationToken.None); } catch (Exception) { /* keep going */ } }
            foreach (var q in new[] { queue, rawQueue }) { try { await management.DeleteQueueAsync(q); } catch (Azure.RequestFailedException) { /* already gone */ } }
        }
    }

    private const string Prefix = "ptsmoke-";

    private static async Task DeleteQueuesAsync(AmazonSQSClient sqs, params string[] names)
    {
        foreach (var name in names)
            try { await sqs.DeleteQueueAsync((await sqs.GetQueueUrlAsync(name)).QueueUrl); } catch (AmazonServiceException) { /* already gone */ }
    }

    private static async Task<int> DepthAsync(AmazonSQSClient sqs, string name)
    {
        var url = (await sqs.GetQueueUrlAsync(name)).QueueUrl;
        var a = (await sqs.GetQueueAttributesAsync(url, ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])).Attributes;
        return int.Parse(a["ApproximateNumberOfMessages"]) + int.Parse(a["ApproximateNumberOfMessagesNotVisible"]);
    }

    [RealAwsFact]
    public async Task Aws_a_faulting_command_is_parked_counted_inspected_and_replayed()
    {
        var contract = "smoke.park." + Letters();
        var endpoint = "netrecv" + Guid.NewGuid().ToString("N")[..8];
        var options = new AwsSnsSqsOptions { ProvisioningMode = TransportProvisioningMode.CreateIfMissing, NamePrefix = Prefix };
        var receiver = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = endpoint }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var sender = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = "netsender" }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var recorder = new Recorder();
        var queue = AwsSnsSqsNames.CommandQueueFor(Prefix, endpoint, contract);
        using var sqs = new AmazonSQSClient();
        using var admin = new AwsAdmin.AwsFailedMessageAdmin(options);
        try
        {
            await receiver.StartAsync(CancellationToken.None);
            await receiver.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"),
                new ScriptedHandler(recorder, (_, attempt, _) => Task.FromResult(attempt == 1 ? InboundResult.Faulted("first delivery fails") : InboundResult.Ack)), IsCommand: true)], CancellationToken.None);
            await sender.StartAsync(CancellationToken.None);
            var id = Guid.NewGuid();
            var started = DateTime.UtcNow;
            while (true)
            {
                try { await sender.PublishAsync(Message(contract, id, endpoint), CancellationToken.None); break; }
                catch (EndpointNotFoundException) when (DateTime.UtcNow - started < TimeSpan.FromSeconds(60)) { await Task.Delay(1000); }
            }
            var count = await EventuallyAsync(() => admin.CountCommandsAsync(endpoint, contract), c => c.Count == 1, 90);
            Assert.Equal((1L, "sqs-approximate"), (count.Count, count.Method));
            var records = await EventuallyAsync(() => admin.InspectCommandsAsync(endpoint, contract), r => r.Count == 1, 90);
            var record = Assert.Single(records);
            Assert.Equal(id.ToString(), record.MessageId);
            Assert.Equal("fault", record.NativeReason);
            Assert.Equal(FailureStage.ConsumerProcessing, record.FailureStage);
            Assert.Null(record.Attempts);
            AwsAdmin.ReplayReport report = new([], [], false, null, false);
            for (var i = 0; i < 30 && report.MessageIds.Count == 0; i++)   // the inspect released it: invisible until its visibility timeout ends
            {
                report = await admin.ReplayCommandsAsync(endpoint, contract, new AwsAdmin.ReplayOptions([id.ToString()]));
                if (report.MessageIds.Count == 0) await Task.Delay(3000);
            }
            Assert.Equal([id.ToString()], report.MessageIds);
            Assert.Null(report.Failure);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, TimeSpan.FromSeconds(90)), "the replayed command should be handled");
        }
        finally
        {
            foreach (var t in new[] { sender, receiver }) { try { await t.StopAsync(CancellationToken.None); } catch (Exception) { /* keep going */ } }
            await DeleteQueuesAsync(sqs, queue, AwsSnsSqsNames.ParkingQueueFor(queue));
        }
    }

    [RealAwsFact]
    public async Task Aws_sqs_redrives_a_message_received_max_receive_count_times_and_the_admin_sees_it_with_no_reason()
    {
        var contract = "smoke.redrive." + Letters();
        var app = "netredrive" + Guid.NewGuid().ToString("N")[..8];
        var options = new AwsSnsSqsOptions { ProvisioningMode = TransportProvisioningMode.CreateIfMissing, NamePrefix = Prefix, MaxReceiveCount = 2 };
        var consumer = new AwsSnsSqsTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AwsSnsSqsTransport>.Instance);
        var queue = AwsSnsSqsNames.QueueFor(Prefix, app, contract);
        var parking = AwsSnsSqsNames.ParkingQueueFor(queue);
        var topic = AwsSnsSqsNames.TopicFor(Prefix, contract);
        using var sqs = new AmazonSQSClient();
        using var sns = new AmazonSimpleNotificationServiceClient();
        using var admin = new AwsAdmin.AwsFailedMessageAdmin(options);
        try
        {
            await consumer.StartAsync(CancellationToken.None);   // creates the topic, the queue (redrive after 2 receives), the parking queue and the subscription
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(new Recorder()))], CancellationToken.None);
            await consumer.StopAsync(CancellationToken.None);
            await Task.Delay(TimeSpan.FromSeconds(25));   // a long poll the consumer had open (20 s) must end first, or it would take the message and the handler would delete it
            var url = (await sqs.GetQueueUrlAsync(queue)).QueueUrl;
            var arn = (await sns.CreateTopicAsync(topic)).TopicArn;
            await sns.PublishAsync(new PublishRequest
            {
                TopicArn = arn, Message = "{\"payload\":{\"text\":\"x\"}}",
                MessageAttributes = new Dictionary<string, Amazon.SimpleNotificationService.Model.MessageAttributeValue> { ["polytransit-headers"] = new Amazon.SimpleNotificationService.Model.MessageAttributeValue { DataType = "String", StringValue = JsonSerializer.Serialize(new Dictionary<string, string> { ["x-message-id"] = "redrive-1", ["x-message-type"] = contract, ["x-contract-version"] = "1.0" }) } },
            });
            for (var i = 0; i < 2; i++)   // received twice and never deleted
            {
                List<Message> got = [];
                for (var end = DateTime.UtcNow.AddSeconds(60); got.Count == 0 && DateTime.UtcNow < end;)
                    got = (await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = url, MaxNumberOfMessages = 1, WaitTimeSeconds = 5, VisibilityTimeout = 1 })).Messages ?? [];
                Assert.NotEmpty(got);
                await Task.Delay(2000);
            }
            Assert.Empty((await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = url, MaxNumberOfMessages = 1, WaitTimeSeconds = 2, VisibilityTimeout = 1 })).Messages ?? []);   // the receive past the limit moves it
            Assert.Equal(1, await EventuallyAsync(() => DepthAsync(sqs, parking), d => d == 1, 120));
            var record = Assert.Single(await EventuallyAsync(() => admin.InspectEventsAsync(contract, app), r => r.Count == 1));
            Assert.Null(record.NativeReason);
            Assert.Equal("redrive-1", record.MessageId);
            Assert.Equal(AwsAdmin.AwsFailedMessageAdmin.Provider, record.Provider);
        }
        finally
        {
            await DeleteQueuesAsync(sqs, queue, parking);
            try { await sns.DeleteTopicAsync((await sns.CreateTopicAsync(topic)).TopicArn); } catch (AmazonServiceException) { /* already gone */ }
        }
    }

    [RealAwsFact]
    public async Task Aws_sns_delivers_an_undeliverable_message_to_the_subscription_dead_letter_queue()
    {
        var contract = "smoke.sdl." + Letters();
        var app = "netsdl" + Guid.NewGuid().ToString("N")[..8];
        var options = new AwsSnsSqsOptions { ProvisioningMode = TransportProvisioningMode.CreateIfMissing, NamePrefix = Prefix };
        var queue = AwsSnsSqsNames.QueueFor(Prefix, app, contract);
        var sdl = AwsSnsSqsNames.SubscriptionDeadLetterQueueFor(queue);
        var topic = AwsSnsSqsNames.TopicFor(Prefix, contract);
        using var sqs = new AmazonSQSClient();
        using var sns = new AmazonSimpleNotificationServiceClient();
        using var admin = new AwsAdmin.AwsFailedMessageAdmin(options);
        try
        {
            var arn = (await sns.CreateTopicAsync(topic)).TopicArn;
            var sdlUrl = (await sqs.CreateQueueAsync(sdl)).QueueUrl;
            var sdlArn = (await sqs.GetQueueAttributesAsync(sdlUrl, ["QueueArn"])).Attributes["QueueArn"];
            // Let SNS write to the dead-letter queue, but leave the consumer queue without any policy: SNS may not deliver to it.
            await sqs.SetQueueAttributesAsync(sdlUrl, new Dictionary<string, string>
            {
                ["Policy"] = JsonSerializer.Serialize(new { Version = "2012-10-17", Statement = new[] { new Dictionary<string, object> { ["Effect"] = "Allow", ["Principal"] = new { Service = "sns.amazonaws.com" }, ["Action"] = "sqs:SendMessage", ["Resource"] = sdlArn, ["Condition"] = new { ArnEquals = new Dictionary<string, string> { ["aws:SourceArn"] = arn } } } } }),
            });
            var badUrl = (await sqs.CreateQueueAsync(queue)).QueueUrl;
            var badArn = (await sqs.GetQueueAttributesAsync(badUrl, ["QueueArn"])).Attributes["QueueArn"];
            await sns.SubscribeAsync(new SubscribeRequest
            {
                TopicArn = arn, Protocol = "sqs", Endpoint = badArn, ReturnSubscriptionArn = true,
                Attributes = new Dictionary<string, string> { ["RawMessageDelivery"] = "true", ["RedrivePolicy"] = JsonSerializer.Serialize(new { deadLetterTargetArn = sdlArn }) },
            });
            var mid = Guid.NewGuid().ToString();
            await sns.PublishAsync(new PublishRequest
            {
                TopicArn = arn, Message = "{\"payload\":{\"text\":\"x\"}}",
                MessageAttributes = new Dictionary<string, Amazon.SimpleNotificationService.Model.MessageAttributeValue> { ["polytransit-headers"] = new Amazon.SimpleNotificationService.Model.MessageAttributeValue { DataType = "String", StringValue = JsonSerializer.Serialize(new Dictionary<string, string> { ["x-message-id"] = mid, ["x-message-type"] = contract, ["x-contract-version"] = "1.0" }) } },
            });
            var records = await EventuallyAsync(() => admin.InspectSubscriptionFailuresAsync(contract, app), r => r.Count == 1, 180);
            var record = Assert.Single(records);
            // A real SNS gives no reason: it adds no ERROR_CODE/ERROR_MESSAGE (an emulator does), so the record says nothing rather than inventing one.
            Assert.Equal(FailureStage.PublishToSubscription, record.FailureStage);
            Assert.Equal(mid, record.MessageId);
            Assert.Equal(sdl, record.NativeAddress);
            Assert.Null(record.NativeReason);
            Assert.Null(record.NativeDescription);
            Assert.Equal(1, (await admin.CountSubscriptionFailuresAsync(contract, app)).Count);
        }
        finally
        {
            await DeleteQueuesAsync(sqs, queue, sdl);
            try { await sns.DeleteTopicAsync((await sns.CreateTopicAsync(topic)).TopicArn); } catch (AmazonServiceException) { /* already gone */ }
        }
    }
}
