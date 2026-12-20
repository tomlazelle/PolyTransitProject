using System.Text;
using System.Text.Json;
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
using PolyTransit.Contracts;
using PolyTransit.Notifications;
using PolyTransit.Transport;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// Contract notifications on a real Service Bus namespace and a real AWS account (#295, docs/live-cloud.md): the subscription and the queue every instance creates for itself, which the
/// emulators cannot prove. Gated by <c>POLYTRANSIT_ASB_CONNECTION_STRING</c> and <c>POLYTRANSIT_AWS_SMOKE=1</c>; each test removes what it created.
/// </summary>
public class ContractNotificationsLiveTests
{
    private static string Announcement(string id) => JsonSerializer.Serialize(new Dictionary<string, string>
    {
        ["eventId"] = id, ["type"] = "contract.published", ["name"] = "smoke.orders.order-submitted", ["version"] = "1.1", ["hash"] = "sha256:" + new string('a', 64), ["publishedAt"] = "2026-12-20T10:00:00Z",
    });

    private static async Task<bool> UntilAsync(Func<bool> condition, int seconds = 90)
    {
        for (var i = 0; i < seconds * 4; i++)
        {
            if (condition()) return true;
            await Task.Delay(250);
        }
        return false;
    }

    [RealServiceBusFact]
    public async Task Azure_every_instance_gets_its_own_subscription_and_removes_it_at_stop()
    {
        var cs = Environment.GetEnvironmentVariable(RealServiceBusFactAttribute.Variable)!;
        var admin = new ServiceBusAdministrationClient(cs);
        var app = "smoke-notify-net-" + Guid.NewGuid().ToString("N")[..8];   // jobs of every SDK share the topic: count only the subscriptions carrying this application name
        try { await admin.CreateTopicAsync(ContractPublished.ExchangeName); }   // infrastructure creates it; shared with other jobs, so never deleted here (it goes with the namespace)
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityAlreadyExists) { }
        catch (Azure.RequestFailedException ex) when (ex.Status == 409) { }
        var a = new List<ContractPublished>();
        var b = new List<ContractPublished>();
        var resynced = 0;
        var options = new AzureServiceBusOptions { ConnectionString = cs, ProvisioningMode = TransportProvisioningMode.CreateIfMissing };
        AzureServiceBusTransport Make(List<ContractPublished> sink, bool resync) => new(new MessagingOptions { ApplicationName = app }, options, NullLogger<AzureServiceBusTransport>.Instance,
            new AzureContractNotificationListener((e, _) => { lock (sink) sink.Add(e); return Task.CompletedTask; }, resync ? _ => { Interlocked.Increment(ref resynced); return Task.CompletedTask; } : null, NullLogger<AzureContractNotificationListener>.Instance));
        var first = Make(a, true);
        var second = Make(b, false);
        async Task<List<string>> Ntf()
        {
            var names = new List<string>();
            await foreach (var s in admin.GetSubscriptionsAsync(ContractPublished.ExchangeName)) if (s.SubscriptionName.StartsWith("ntf-", StringComparison.Ordinal) && s.UserMetadata == app) names.Add(s.SubscriptionName);
            return names;
        }
        try
        {
            await first.StartAsync(CancellationToken.None);
            await second.StartAsync(CancellationToken.None);
            Assert.Equal(2, (await Ntf()).Count);
            var id = Guid.NewGuid().ToString();
            await using var client = new ServiceBusClient(cs);
            await using var sender = client.CreateSender(ContractPublished.ExchangeName);
            await sender.SendMessageAsync(new ServiceBusMessage(Encoding.UTF8.GetBytes(Announcement(id))) { MessageId = id });
            Assert.True(await UntilAsync(() => { lock (a) lock (b) return a.Any(x => x.EventId == id) && b.Any(x => x.EventId == id); }), "both instances should hear the announcement");
            Assert.True(await UntilAsync(() => Volatile.Read(ref resynced) > 0), "the resync callback never ran");
        }
        finally
        {
            foreach (var t in new[] { first, second }) { try { await t.StopAsync(CancellationToken.None); } catch (Exception) { /* keep going: the other must stop too */ } }
        }
        Assert.Empty(await Ntf());
    }

    [RealAwsFact]
    public async Task Aws_every_instance_gets_its_own_queue_and_removes_it_at_stop()
    {
        var prefix = "ptsmoke-net" + Guid.NewGuid().ToString("N")[..6] + "-";   // its own topic and queues: jobs of every SDK run side by side, and the sweep prefix still matches
        var options = new AwsSnsSqsOptions { ProvisioningMode = TransportProvisioningMode.CreateIfMissing, NamePrefix = prefix };
        using var sns = new AmazonSimpleNotificationServiceClient();
        using var sqs = new AmazonSQSClient();
        var arn = (await sns.CreateTopicAsync(AwsSnsSqsNames.TopicFor(prefix, ContractPublished.ExchangeName))).TopicArn;
        var queuePrefix = AwsSnsSqsNames.NotificationQueuePrefixFor(prefix, "smoke-notify");
        var a = new List<ContractPublished>();
        var b = new List<ContractPublished>();
        var resynced = 0;
        AwsSnsSqsTransport Make(List<ContractPublished> sink, bool resync) => new(new MessagingOptions { ApplicationName = "smoke-notify" }, options, NullLogger<AwsSnsSqsTransport>.Instance,
            new AwsContractNotificationListener((e, _) => { lock (sink) sink.Add(e); return Task.CompletedTask; }, resync ? _ => { Interlocked.Increment(ref resynced); return Task.CompletedTask; } : null, NullLogger<AwsContractNotificationListener>.Instance));
        var first = Make(a, true);
        var second = Make(b, false);
        List<string> leftQueues = ["?"];
        List<Subscription> leftSubs = [];
        try
        {
            await first.StartAsync(CancellationToken.None);
            await second.StartAsync(CancellationToken.None);
            var seen = 0;
            for (var i = 0; i < 40 && seen != 2; i++)   // a just-created queue can take a moment to be listed
            {
                seen = ((await sqs.ListQueuesAsync(queuePrefix)).QueueUrls ?? []).Count;
                if (seen != 2) await Task.Delay(1000);
            }
            Assert.Equal(2, seen);
            Assert.Equal(2, (await sns.ListSubscriptionsByTopicAsync(arn)).Subscriptions.Count);
            var id = Guid.NewGuid().ToString();
            await sns.PublishAsync(new PublishRequest { TopicArn = arn, Message = Announcement(id) });
            Assert.True(await UntilAsync(() => { lock (a) lock (b) return a.Any(x => x.EventId == id) && b.Any(x => x.EventId == id); }), "both instances should hear the announcement");
            Assert.True(await UntilAsync(() => Volatile.Read(ref resynced) > 0), "the resync callback never ran");
        }
        finally
        {
            foreach (var t in new[] { first, second }) { try { await t.StopAsync(CancellationToken.None); } catch (Exception) { /* keep going: the other must stop too */ } }
            for (var i = 0; i < 40; i++)   // SQS keeps listing a deleted queue for up to a minute
            {
                leftQueues = (await sqs.ListQueuesAsync(queuePrefix)).QueueUrls ?? [];
                if (leftQueues.Count == 0) break;
                await Task.Delay(3000);
            }
            leftSubs = (await sns.ListSubscriptionsByTopicAsync(arn)).Subscriptions ?? [];
            try { await sns.DeleteTopicAsync(arn); } catch (AmazonSimpleNotificationServiceException) { }
        }
        Assert.Empty(leftQueues);
        Assert.Empty(leftSubs);
    }
}
