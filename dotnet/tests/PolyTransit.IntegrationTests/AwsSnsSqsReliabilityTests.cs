using System.Text;
using System.Text.Json;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AwsSnsSqs;
using PolyTransit.Client.Configuration;
using PolyTransit.Inbox;
using PolyTransit.Messages;
using PolyTransit.Transport;
using PolyTransit.Transport.Conformance;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// Reliability behaviour that belongs to SQS itself (PT-808, docs/aws-sns-sqs.md): visibility expiry, native receive counting and redrive, parking diagnostics, outages, restarts, duplicates and the
/// parking-queue depth metric. Entities are created by the transport (LocalStack): queues hold a delivery for 5 seconds.
/// </summary>
[Collection("localstack")]
public sealed class AwsSnsSqsReliabilityTests(LocalStackFixture localStack)
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(60);

    private AwsSnsSqsTransport Transport(string app, Action<AwsSnsSqsOptions>? tune = null) =>
        new(new MessagingOptions { ApplicationName = app }, localStack.Options(tune), NullLogger<AwsSnsSqsTransport>.Instance);

    private static string Unique(string prefix) => prefix + Guid.NewGuid().ToString("N")[..8];

    private static ConsumerEndpoint Endpoint(string contract, IInboundMessageHandler handler, bool command = false) => new(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), handler, command);

    private static OutboundTransportMessage Event(string contract, Guid id, string? endpoint = null) => new(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string>
    {
        [MessageHeaders.MessageId] = id.ToString(), [MessageHeaders.CorrelationId] = "corr-" + id,
    }, endpoint);

    private async Task<Message?> UntilParkedAsync(string queueName, TimeSpan timeout)
    {
        using var sqs = localStack.Sqs();
        var url = (await sqs.GetQueueUrlAsync(AwsSnsSqsNames.ParkingQueueFor(queueName))).QueueUrl;
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var found = (await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = url, WaitTimeSeconds = 1, VisibilityTimeout = 0, MessageAttributeNames = ["All"] })).Messages?.FirstOrDefault();
            if (found is not null) return found;
        }
        return null;
    }

    private async Task WithAsync(AwsSnsSqsTransport consumer, string contract, IInboundMessageHandler handler, Func<AwsSnsSqsTransport, Task> body, AwsSnsSqsTransport? publisher = null)
    {
        publisher ??= Transport("awspub");
        await consumer.StartAsync(CancellationToken.None);
        await consumer.StartConsumingAsync([Endpoint(contract, handler)], CancellationToken.None);
        await publisher.StartAsync(CancellationToken.None);
        await publisher.EnsureEventRouteAsync(contract, CancellationToken.None);
        try { await body(publisher); }
        finally { await consumer.StopAsync(CancellationToken.None); await publisher.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task A_visibility_timeout_that_runs_out_mid_handler_delivers_the_same_message_again_and_loses_nothing()
    {
        var contract = Unique("aws.vis"); var app = Unique("visapp");
        var recorder = new Recorder();
        // Two slots, so the redelivered copy can be taken while the first handler still runs. Extension off and a handler longer than the 5 second visibility timeout: SQS makes the message visible again, as it does when an extension call fails.
        var handler = new ScriptedHandler(recorder, async (_, attempt, ct) => { if (attempt == 1) await Task.Delay(TimeSpan.FromSeconds(9), ct); return InboundResult.Ack; });
        var id = Guid.NewGuid();
        await WithAsync(Transport(app, o => { o.MaxVisibilityExtension = TimeSpan.Zero; o.MaxConcurrentCalls = 2; }), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, Wait));
            await Task.Delay(TimeSpan.FromSeconds(10));   // the first handler finishes (its delete may be refused or may succeed); nothing is lost either way
            Assert.All(recorder.Ids, got => Assert.Equal(id.ToString(), got));
            using var sqs = localStack.Sqs();
            var parkingUrl = (await sqs.GetQueueUrlAsync(AwsSnsSqsNames.ParkingQueueFor(AwsSnsSqsNames.QueueFor("pt-", app, contract)))).QueueUrl;
            Assert.Empty((await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = parkingUrl, WaitTimeSeconds = 1 })).Messages ?? []);   // the late settlement of the first handler parked nothing
        });
    }

    [Fact]
    public async Task A_handler_that_throws_is_given_back_paced_and_sqs_moves_it_to_the_parking_queue_at_max_receive_count()
    {
        var contract = Unique("aws.redrive"); var app = Unique("redriveapp");
        var recorder = new Recorder();
        var handler = new ScriptedHandler(recorder, (_, _, _) => throw new InvalidOperationException("dependency down"));   // an infrastructure failure, not a handler result
        var id = Guid.NewGuid();
        var started = DateTime.UtcNow;
        await WithAsync(Transport(app, o => o.MaxReceiveCount = 4), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            var parked = await UntilParkedAsync(AwsSnsSqsNames.QueueFor("pt-", app, contract), TimeSpan.FromSeconds(90));
            Assert.NotNull(parked);
            Assert.Equal("{\"n\":1}", parked!.Body);                                                   // the original body, untouched
            Assert.Equal(id.ToString(), JsonSerializer.Deserialize<Dictionary<string, string>>(parked.MessageAttributes[AwsSnsSqsTransport.HeadersAttribute].StringValue)![MessageHeaders.MessageId]);
            Assert.Equal(4, recorder.Count);                                                           // SQS's own receive count, not PolyTransit's retry count
            Assert.True(DateTime.UtcNow - started >= TimeSpan.FromSeconds(3), "each failed delivery pauses before it is given back, so a broken dependency cannot be hammered");
        });
    }

    [Theory]
    [InlineData(InboundDisposition.Fault)]
    [InlineData(InboundDisposition.Invalid)]
    public async Task A_parked_message_keeps_its_identity_the_reason_and_diagnostic_headers_and_is_never_redelivered(InboundDisposition disposition)
    {
        var contract = Unique("aws.park"); var app = Unique("parkapp");
        var recorder = new Recorder();
        var handler = new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(new InboundResult(disposition, "why it failed",
            disposition == InboundDisposition.Invalid ? [new PolyTransit.Contracts.ValidationError("$.n", "must be a string")] : null)));
        var id = Guid.NewGuid();
        await WithAsync(Transport(app), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            var parked = await UntilParkedAsync(AwsSnsSqsNames.QueueFor("pt-", app, contract), Wait);
            Assert.NotNull(parked);
            var fault = disposition == InboundDisposition.Fault;
            Assert.Equal(fault ? "fault" : "invalid", parked!.MessageAttributes[AwsSnsSqsTransport.ParkedReasonAttribute].StringValue);
            Assert.Equal("why it failed", parked.MessageAttributes[AwsSnsSqsTransport.ParkedDetailAttribute].StringValue);
            var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(parked.MessageAttributes[AwsSnsSqsTransport.HeadersAttribute].StringValue)!;
            Assert.Equal(id.ToString(), headers[MessageHeaders.MessageId]);
            Assert.Equal("corr-" + id, headers[MessageHeaders.CorrelationId]);
            Assert.Equal(app, headers[fault ? MessageHeaders.ErrorConsumer : MessageHeaders.InvalidConsumer]);
            Assert.True(DateTimeOffset.TryParse(headers[fault ? MessageHeaders.ErrorTimestamp : MessageHeaders.InvalidTimestamp], out var at) && at.Offset == TimeSpan.Zero, "diagnostic times are UTC");
            if (!fault) Assert.Contains("must be a string", headers[MessageHeaders.InvalidErrors]);
            Assert.Equal("{\"n\":1}", parked.Body);   // parked unchanged, so it can be replayed
            await Task.Delay(TimeSpan.FromSeconds(7));
            Assert.Equal(1, recorder.Count);
        });
    }

    [Fact]
    public async Task A_duplicate_event_is_recognised_by_the_inbox_and_the_handler_runs_once()
    {
        var contract = Unique("aws.evdup"); var app = Unique("evdupapp");
        var inbox = new PolyTransit.Client.Inbox.InMemoryInboxStore();
        var recorder = new Recorder();
        var ran = 0; var finished = 0;
        var handler = new ScriptedHandler(recorder, async (message, _, ct) =>
        {
            var key = message.Headers[MessageHeaders.MessageId];
            if ((await inbox.TryBeginAsync(app, key, TimeSpan.FromMinutes(1), ct)).Result == InboxBeginResult.Started)
            {
                Interlocked.Increment(ref ran);
                await inbox.CompleteAsync(app, key, ct);
            }
            Interlocked.Increment(ref finished);
            return InboundResult.Ack;
        });
        var id = Guid.NewGuid();
        await WithAsync(Transport(app), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);   // a publisher retry after an unknown outcome: the same message id, accepted twice
            var deadline = DateTime.UtcNow + Wait;
            while (Volatile.Read(ref finished) < 2 && DateTime.UtcNow < deadline) await Task.Delay(50);
            Assert.Equal(2, Volatile.Read(ref finished));
            Assert.Equal(1, Volatile.Read(ref ran));
        });
    }

    [Fact]
    public async Task A_message_published_while_the_consumer_is_down_is_handled_by_the_restarted_consumer()
    {
        var contract = Unique("aws.restart"); var app = Unique("restartapp");
        var first = Transport(app);
        var publisher = Transport("awspub");
        await first.StartAsync(CancellationToken.None);
        await first.StartConsumingAsync([Endpoint(contract, new ScriptedHandler(new Recorder()))], CancellationToken.None);   // creates the queue and subscription
        await first.StopAsync(CancellationToken.None);                                                                       // the worker goes away; the queue stays
        await publisher.StartAsync(CancellationToken.None);
        var id = Guid.NewGuid();
        try
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            var recorder = new Recorder();
            var second = Transport(app);
            await second.StartAsync(CancellationToken.None);
            await second.StartConsumingAsync([Endpoint(contract, new ScriptedHandler(recorder))], CancellationToken.None);
            try
            {
                Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, Wait));
                Assert.Equal(id.ToString(), Assert.Single(recorder.Ids));
            }
            finally { await second.StopAsync(CancellationToken.None); }
        }
        finally { await publisher.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task A_consumer_rides_out_an_aws_outage_and_the_message_published_afterwards_is_handled()
    {
        var contract = Unique("aws.outage"); var app = Unique("outageapp");
        var recorder = new Recorder();
        await WithAsync(Transport(app, o => { o.OperationTimeout = TimeSpan.FromSeconds(3); o.MaxRetries = 0; }), contract, new ScriptedHandler(recorder), async publisher =>
        {
            await localStack.DockerAsync("pause");
            try { await Task.Delay(TimeSpan.FromSeconds(8)); }   // receives and extensions fail meanwhile; the loop backs off instead of spinning
            finally { await localStack.DockerAsync("unpause"); }
            var id = Guid.NewGuid();
            var deadline = DateTime.UtcNow + Wait;
            while (true)
            {
                try { await publisher.PublishAsync(Event(contract, id), CancellationToken.None); break; }
                catch (Exception ex) when (ex is TransportUnavailableException && DateTime.UtcNow < deadline) { await Task.Delay(500); }
            }
            Assert.True(await recorder.WaitForAsync(r => r.Ids.Contains(id.ToString()), Wait));
        });
    }

    [Fact]
    public async Task The_parking_queue_depth_is_reported_for_monitoring()
    {
        var contract = Unique("aws.depth"); var app = Unique("depthapp");
        var handler = new ScriptedHandler(new Recorder(), (_, _, _) => Task.FromResult(new InboundResult(InboundDisposition.Fault, "monitor me")));
        var queue = AwsSnsSqsNames.QueueFor("pt-", app, contract);
        await WithAsync(Transport(app, o => o.ParkingDepthInterval = TimeSpan.FromSeconds(1)), contract, handler, async publisher =>
        {
            Assert.True(await WaitAsync(() => AwsSnsSqsTelemetry.ParkingDepth(queue) == 0), "monitored from the start, empty");
            await publisher.PublishAsync(Event(contract, Guid.NewGuid()), CancellationToken.None);
            Assert.True(await WaitAsync(() => AwsSnsSqsTelemetry.ParkingDepth(queue) == 1), "a parked message shows up in the metric");
        });
        Assert.Null(AwsSnsSqsTelemetry.ParkingDepth(queue));   // stopped: no stale reading is left behind
    }

    private static async Task<bool> WaitAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + Wait;
        while (DateTime.UtcNow < deadline) { if (condition()) return true; await Task.Delay(200); }
        return condition();
    }
}
