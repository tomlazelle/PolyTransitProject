using Amazon.SQS.Model;
using PolyTransit.AwsSnsSqs;
using PolyTransit.AwsSnsSqs.Admin;
using PolyTransit.Dashboard.Providers;
using PolyTransit.Messages;
using System.Text.Json;

namespace PolyTransit.IntegrationTests;

/// <summary>US-007 against LocalStack: the AWS provider over the real admin and real SQS queues.</summary>
[Collection("localstack")]
public sealed class DashboardAwsProviderTests(LocalStackFixture localStack)
{
    private static string Unique(string p) => p + Guid.NewGuid().ToString("N")[..8];

    [Fact]
    public async Task Inspect_count_dry_run_and_replay_work_through_the_facade_and_replay_goes_to_the_source_queue()
    {
        var contract = Unique("dash.contract."); var app = Unique("dashapp");
        var queue = AwsSnsSqsNames.QueueFor("pt-", app, contract);
        var parking = AwsSnsSqsNames.ParkingQueueFor(queue);
        var sqs = localStack.Sqs();
        var sourceUrl = (await sqs.CreateQueueAsync(queue)).QueueUrl;
        var parkingUrl = (await sqs.CreateQueueAsync(parking)).QueueUrl;
        var ids = new[] { Guid.NewGuid().ToString(), Guid.NewGuid().ToString() };
        foreach (var id in ids)
        {
            await sqs.SendMessageAsync(new SendMessageRequest
            {
                QueueUrl = parkingUrl,
                MessageBody = "{\"n\":1}",
                MessageAttributes = new Dictionary<string, MessageAttributeValue>
                {
                    ["polytransit-headers"] = new() { DataType = "String", StringValue = JsonSerializer.Serialize(new Dictionary<string, string> { [MessageHeaders.MessageId] = id, [MessageHeaders.MessageType] = contract, [MessageHeaders.TraceParent] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" }) },
                    ["polytransit-parked-reason"] = new() { DataType = "String", StringValue = "fault" },
                },
            });
        }

        using var admin = new AwsFailedMessageAdmin(localStack.Options());
        var provider = new AwsSnsSqsFailedMessageProvider(new AwsSnsSqsFailedMessageClient(admin),
            new FailedMessageProviderOptions("it", [new FailedMessageDestination("d", MessageKind.Event, Contract: contract, Application: app)]));
        var scope = new FailedMessageScope("it");

        var listed = provider.ListDestinations(scope).Items.Single();
        Assert.Equal(parking, listed.NativeAddress);
        Assert.Equal(InspectionEffect.ReceiveAndRelease, listed.InspectionEffect);

        // SQS counts are eventually consistent.
        FailedMessageCountResult count;
        var deadline = DateTime.UtcNow.AddSeconds(30);
        do { count = await provider.CountAsync(scope, "d"); } while (count.Value < 2 && DateTime.UtcNow < deadline && await Delay());
        Assert.Equal((2L, CountQuality.Approximate), (count.Value, count.Quality));

        var inspected = await provider.InspectAsync(scope, "d", new FailedMessageSelection());
        Assert.Equal(ids.Order(), inspected.Records.Select(r => r.MessageId!).Order());
        Assert.All(inspected.Records, r =>
        {
            Assert.Null(r.Payload);
            Assert.Equal(PolyTransit.Transport.FailureStage.ConsumerProcessing, r.FailureStage);
            Assert.Null(r.Attempts);                                              // the receive count is a diagnostic, never attempts
            Assert.Equal(FieldQuality.Unavailable, r.Quality["Attempts"]);
            Assert.Equal("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", r.TraceParent);
        });

        var dry = await provider.ReplayAsync(scope, "d", new FailedMessageSelection([ids[0]]), dryRun: true);
        Assert.Equal(ReplayOutcome.WouldReplay, dry.Items.Single().Outcome);
        Assert.Equal(queue, dry.Items.Single().Target);
        Assert.Equal(0, await DepthAsync(sourceUrl));

        var live = await provider.ReplayAsync(scope, "d", new FailedMessageSelection([ids[0]]), dryRun: false);
        Assert.Equal((ids[0], ReplayOutcome.Replayed), (live.Items.Single().MessageId, live.Items.Single().Outcome));
        Assert.Equal(1, await DepthAsync(sourceUrl));                              // the source queue, not a topic
        var back = (await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = sourceUrl, MessageAttributeNames = ["All"], WaitTimeSeconds = 2 })).Messages.Single();
        Assert.Equal(ids[0], JsonSerializer.Deserialize<Dictionary<string, string>>(back.MessageAttributes["polytransit-headers"].StringValue)![MessageHeaders.MessageId]);
    }

    private static async Task<bool> Delay() { await Task.Delay(1000); return true; }

    private async Task<int> DepthAsync(string url)
    {
        await Task.Delay(1500);
        var a = (await localStack.Sqs().GetQueueAttributesAsync(url, ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])).Attributes;
        return int.Parse(a["ApproximateNumberOfMessages"]) + int.Parse(a["ApproximateNumberOfMessagesNotVisible"]);
    }

    [Fact]
    public async Task A_missing_parking_queue_is_reported_as_a_missing_resource()
    {
        using var admin = new AwsFailedMessageAdmin(localStack.Options());
        var provider = new AwsSnsSqsFailedMessageProvider(new AwsSnsSqsFailedMessageClient(admin),
            new FailedMessageProviderOptions("it", [new FailedMessageDestination("d", MessageKind.Event, Contract: Unique("dash.none."), Application: Unique("noapp"))]));
        var ex = await Assert.ThrowsAsync<FailedMessageProviderException>(() => provider.InspectAsync(new FailedMessageScope("it"), "d", new FailedMessageSelection()));
        Assert.Equal(ProviderFailureKind.ResourceMissing, ex.Kind);
    }
}
