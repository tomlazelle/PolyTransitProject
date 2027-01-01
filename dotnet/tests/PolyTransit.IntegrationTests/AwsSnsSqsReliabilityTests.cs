using PolyTransit.AwsSnsSqs.Admin;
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

    private static OutboundTransportMessage Rich(string contract, Guid id) => new(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string>
    {
        [MessageHeaders.MessageId] = id.ToString(), [MessageHeaders.CorrelationId] = "corr-" + id, [MessageHeaders.CausationId] = "cause-" + id, [MessageHeaders.Source] = "billing",
        [MessageHeaders.TraceParent] = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
    });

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

    /// <summary>
    /// The identity policy (docs/transports.md): the canonical identity is <c>x-message-id</c> in <c>polytransit-headers</c>; the SQS message id is bookkeeping (always new on a send). A replay made with the
    /// recipe in docs/aws-sns-sqs.md keeps the canonical id, drops retry and failure state, goes to the failing application's queue only, and is handled with a full set of attempts.
    /// </summary>
    [Fact]
    public async Task A_replay_made_with_the_documented_recipe_keeps_the_canonical_id_drops_failure_state_and_reaches_only_the_failing_application()
    {
        var contract = Unique("aws.replay"); var app = Unique("failing"); var bystanderApp = Unique("bystander");
        var failing = new Recorder(); var bystander = new Recorder();
        var id = Guid.NewGuid();
        var handler = new ScriptedHandler(failing, (_, attempt, _) => Task.FromResult(attempt == 1 ? InboundResult.Faulted("dependency was down") : InboundResult.Ack));
        var other = Transport(bystanderApp);
        await other.StartAsync(CancellationToken.None);
        await other.StartConsumingAsync([Endpoint(contract, new ScriptedHandler(bystander))], CancellationToken.None);
        try
        {
            await WithAsync(Transport(app), contract, handler, async publisher =>
            {
                await publisher.PublishAsync(Rich(contract, id), CancellationToken.None);
                var peek = await UntilParkedAsync(AwsSnsSqsNames.QueueFor("pt-", app, contract), Wait);
                Assert.NotNull(peek);

                // The recipe, as documented.
                using var sqs = localStack.Sqs();
                var queue = AwsSnsSqsNames.QueueFor("pt-", app, contract);
                var parkingUrl = (await sqs.GetQueueUrlAsync(AwsSnsSqsNames.ParkingQueueFor(queue))).QueueUrl;
                var queueUrl = (await sqs.GetQueueUrlAsync(queue)).QueueUrl;
                var batch = (await sqs.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = parkingUrl, MaxNumberOfMessages = 10, WaitTimeSeconds = 5, MessageAttributeNames = ["All"] })).Messages;
                var parked = Assert.Single(batch);
                var headers = JsonSerializer.Deserialize<Dictionary<string, string>>(parked.MessageAttributes["polytransit-headers"].StringValue)!;
                Assert.Equal(id.ToString(), headers[MessageHeaders.MessageId]);
                foreach (var key in headers.Keys.Where(k => k.StartsWith("x-retry-") || k.StartsWith("x-error-") || k.StartsWith("x-invalid-")).ToList()) headers.Remove(key);
                var replays = headers.TryGetValue("x-replay-count", out var n) && int.TryParse(n, out var c) ? c : 0;
                headers["x-replay-count"] = (replays + 1).ToString();
                headers["x-replayed-at"] = DateTimeOffset.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'");
                headers["x-replayed-from"] = AwsSnsSqsNames.ParkingQueueFor(queue);
                await sqs.SendMessageAsync(new SendMessageRequest
                {
                    QueueUrl = queueUrl, MessageBody = parked.Body,
                    MessageAttributes = new Dictionary<string, MessageAttributeValue> { ["polytransit-headers"] = new MessageAttributeValue { DataType = "String", StringValue = JsonSerializer.Serialize(headers) } },
                });
                await sqs.DeleteMessageAsync(parkingUrl, parked.ReceiptHandle);

                Assert.True(await failing.WaitForAsync(r => r.Count >= 2, Wait), "the replay is delivered");
                Assert.All(failing.Ids, got => Assert.Equal(id.ToString(), got));                          // canonical identity: unchanged
                var replayed = failing.Messages.Last();
                Assert.False(replayed.Headers.ContainsKey(MessageHeaders.RetryCount));
                Assert.DoesNotContain(replayed.Headers.Keys, k => k.StartsWith("x-error-", StringComparison.OrdinalIgnoreCase));
                Assert.Equal("corr-" + id, replayed.Headers[MessageHeaders.CorrelationId]);
                Assert.Equal("cause-" + id, replayed.Headers[MessageHeaders.CausationId]);                 // identity, causation, trace and source survive a replay
                Assert.Equal("billing", replayed.Headers[MessageHeaders.Source]);
                Assert.Equal("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", replayed.Headers[MessageHeaders.TraceParent]);
                Assert.Equal("1", replayed.Headers[MessageHeaders.ReplayCount]);                            // the audit trail
                Assert.True(DateTimeOffset.TryParse(replayed.Headers[MessageHeaders.ReplayedAt], out var at) && at.Offset == TimeSpan.Zero, "replay time is UTC");
                await Task.Delay(TimeSpan.FromSeconds(3));
                Assert.Equal(1, bystander.Count);                                                        // the original publish only: a replay to the queue is not fanned out
            });
        }
        finally { await other.StopAsync(CancellationToken.None); }
    }

    [Theory]
    [InlineData("invalid")]
    [InlineData("fault")]
    [InlineData("max-receive-count")]
    public async Task The_admin_library_lists_failed_messages_with_the_native_reason_and_the_original_id_and_gives_them_back(string how)
    {
        var contract = Unique("aws.admin"); var app = Unique("adminapp");
        var recorder = new Recorder();
        var handler = new ScriptedHandler(recorder, (_, _, _) => how switch
        {
            "invalid" => Task.FromResult(new InboundResult(InboundDisposition.Invalid, "bad field", [new PolyTransit.Contracts.ValidationError("$.secret", "'hunter2' is not allowed")])),
            "fault" => Task.FromResult(new InboundResult(InboundDisposition.Fault, "dependency down")),
            _ => throw new InvalidOperationException("infrastructure failure"),
        });
        var id = Guid.NewGuid();
        var queue = AwsSnsSqsNames.QueueFor("pt-", app, contract);
        await WithAsync(Transport(app, o => o.MaxReceiveCount = 3), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Rich(contract, id), CancellationToken.None);
            Assert.NotNull(await UntilParkedAsync(queue, how == "max-receive-count" ? TimeSpan.FromSeconds(90) : Wait));
            using var admin = new AwsFailedMessageAdmin(localStack.Options());

            var first = Assert.Single(await admin.InspectEventsAsync(contract, app));
            var again = Assert.Single(await admin.InspectEventsAsync(contract, app));      // inspecting twice shows the same message
            Assert.Equal(first.MessageId, again.MessageId);
            Assert.NotNull(await UntilParkedAsync(queue, TimeSpan.FromSeconds(10)));         // and it is visible again at once: nothing was taken

            Assert.Equal(id.ToString(), first.MessageId);
            Assert.Equal("aws-sns-sqs", first.Provider);
            Assert.Equal(queue, first.OriginalDestination);
            Assert.Equal(AwsSnsSqsNames.ParkingQueueFor(queue), first.NativeAddress);
            Assert.Equal("corr-" + id, first.CorrelationId);
            Assert.Equal("cause-" + id, first.CausationId);
            Assert.Equal("billing", first.SourceApplication);
            Assert.Null(first.Payload);                                                    // hidden unless asked for
            Assert.Equal(7, first.SizeBytes);
            Assert.Null(first.Attempts);                                                   // SQS's receive count includes inspections: a diagnostic only
            Assert.Contains("sqs-approximate-receive-count=", first.Diagnostics);
            switch (how)
            {
                case "invalid":
                    Assert.Equal("invalid", first.NativeReason);
                    Assert.Equal(FailureStage.Validation, first.FailureStage);
                    Assert.Equal("bad field", first.NativeDescription);
                    Assert.Equal(app, first.ConsumerApplication);
                    Assert.DoesNotContain("hunter2", first.Diagnostics);
                    Assert.Contains("$.secret", first.Diagnostics);
                    break;
                case "fault":
                    Assert.Equal("fault", first.NativeReason);
                    Assert.Equal(FailureStage.ConsumerProcessing, first.FailureStage);
                    Assert.Equal("dependency down", first.NativeDescription);
                    break;
                default:
                    Assert.Null(first.NativeReason);                                       // SQS moved it: no PolyTransit reason attribute
                    Assert.Equal(FailureStage.ConsumerProcessing, first.FailureStage);
                    Assert.Null(first.ConsumerApplication);
                    break;
            }
            var shown = Assert.Single(await admin.InspectEventsAsync(contract, app, showPayload: true));
            Assert.Equal("{\"n\":1}", shown.Payload);
            var count = await admin.CountEventsAsync(contract, app);
            Assert.Equal(1, count.Count);
            Assert.False(count.Exact);                                                     // SQS only approximates
        });
    }

    [Fact]
    public async Task Inspecting_a_queue_that_does_not_exist_says_so_and_a_limit_out_of_range_is_refused()
    {
        using var admin = new AwsFailedMessageAdmin(localStack.Options());
        await Assert.ThrowsAsync<TransportResourceMissingException>(() => admin.InspectEventsAsync(Unique("aws.nothing"), Unique("noapp")));
        await Assert.ThrowsAsync<TransportResourceMissingException>(() => admin.CountCommandsAsync(Unique("noendpoint"), Unique("aws.nothing")));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.InspectEventsAsync("a", "b", limit: 0));
    }

    [Fact]
    public async Task The_admin_library_replays_selected_failed_messages_dry_run_changes_nothing_and_two_operators_never_replay_the_same_message_twice()
    {
        var contract = Unique("aws.adminreplay"); var app = Unique("replayapp");
        var recorder = new Recorder();
        var failing = true;
        var handler = new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(failing ? InboundResult.Faulted("dependency was down") : InboundResult.Ack));
        var ids = Enumerable.Range(0, 4).Select(_ => Guid.NewGuid()).ToArray();
        await WithAsync(Transport(app), contract, handler, async publisher =>
        {
            foreach (var id in ids) await publisher.PublishAsync(Rich(contract, id), CancellationToken.None);
            using var admin0 = new AwsFailedMessageAdmin(localStack.Options());
            var deadline = DateTime.UtcNow + Wait;
            while ((await admin0.CountEventsAsync(contract, app)).Count < ids.Length && DateTime.UtcNow < deadline) await Task.Delay(1000);
            Assert.Equal(ids.Length, (await admin0.InspectEventsAsync(contract, app, limit: 10)).Count);
            var before = recorder.Count;
            failing = false;
            var audit = new System.Collections.Concurrent.ConcurrentQueue<string>();
            using var admin = new AwsFailedMessageAdmin(localStack.Options(), audit.Enqueue);

            var dry = await admin.ReplayEventsAsync(contract, app, new ReplayOptions(Limit: 10, DryRun: true));
            Assert.True(dry.DryRun);
            Assert.Equal(ids.Length, dry.MessageIds.Count);
            Assert.Equal(ids.Length, (await admin0.InspectEventsAsync(contract, app, limit: 10)).Count);   // nothing sent, nothing deleted
            Assert.Equal(before, recorder.Count);

            var one = await admin.ReplayEventsAsync(contract, app, new ReplayOptions([ids[0].ToString()]));
            Assert.Equal([ids[0].ToString()], one.MessageIds);
            Assert.Null(one.Failure);
            Assert.True(await recorder.WaitForAsync(r => r.Ids.Contains(ids[0].ToString()) && r.Count > before, Wait), "the replay is delivered");
            Assert.Equal("1", recorder.Messages.Last().Headers[MessageHeaders.ReplayCount]);
            Assert.DoesNotContain(recorder.Messages.Last().Headers.Keys, k => k.StartsWith("x-error-", StringComparison.OrdinalIgnoreCase));
            Assert.Equal(ids.Length - 1, (await admin0.InspectEventsAsync(contract, app, limit: 10)).Count);
            Assert.Contains(audit, line => line.Contains(ids[0].ToString()) && line.StartsWith("replayed "));

            using var other = new AwsFailedMessageAdmin(localStack.Options());
            var both = await Task.WhenAll(admin.ReplayEventsAsync(contract, app, new ReplayOptions(Limit: 10)), other.ReplayEventsAsync(contract, app, new ReplayOptions(Limit: 10)));
            var all = both.SelectMany(r => r.MessageIds).ToList();
            Assert.Equal(ids.Length - 1, all.Count);                                       // each remaining message exactly once between them
            Assert.Equal(all.Count, all.Distinct().Count());
            Assert.Empty(await admin0.InspectEventsAsync(contract, app, limit: 10));
        });
    }

    [Fact]
    public async Task A_repair_is_delivered_as_a_new_message_with_the_new_content_and_the_original_leaves_the_parking_queue()
    {
        var contract = Unique("aws.adminrepair"); var app = Unique("repairapp");
        var recorder = new Recorder();
        var failing = true;
        var handler = new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(failing ? InboundResult.Faulted("dependency was down") : InboundResult.Ack));
        var original = Guid.NewGuid();
        await WithAsync(Transport(app), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Rich(contract, original), CancellationToken.None);
            using var admin = new AwsFailedMessageAdmin(localStack.Options());
            var deadline = DateTime.UtcNow + Wait;
            while ((await admin.CountEventsAsync(contract, app)).Count < 1 && DateTime.UtcNow < deadline) await Task.Delay(1000);
            Assert.Single(await admin.InspectEventsAsync(contract, app, limit: 10));
            var before = recorder.Count;
            failing = false;

            var newId = Guid.NewGuid().ToString();
            var report = await admin.ReplayEventsAsync(contract, app, new ReplayOptions([original.ToString()], Repair: new RepairSpec(newId, "2.0", "{\"repaired\":true}")));
            Assert.Equal([original.ToString()], report.MessageIds);
            Assert.Null(report.Failure);
            Assert.True(await recorder.WaitForAsync(r => r.Ids.Contains(newId) && r.Count > before, Wait), "the repaired message is delivered under its own id");
            Assert.Equal("2.0", recorder.Messages.Last().Headers[MessageHeaders.ContractVersion]);
            Assert.False(recorder.Messages.Last().Headers.ContainsKey(MessageHeaders.ReplayCount));
            Assert.Empty(await admin.InspectEventsAsync(contract, app, limit: 10));   // the original was settled
        });
    }

    [Fact]
    public async Task A_cancelled_replay_stops_between_messages_and_reports_what_it_replayed_as_incomplete()
    {
        var contract = Unique("aws.admincancel"); var app = Unique("cancelapp");
        var recorder = new Recorder();
        var handler = new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(InboundResult.Faulted("down")));
        var ids = Enumerable.Range(0, 4).Select(_ => Guid.NewGuid()).ToArray();
        await WithAsync(Transport(app), contract, handler, async publisher =>
        {
            foreach (var id in ids) await publisher.PublishAsync(Rich(contract, id), CancellationToken.None);
            using var admin0 = new AwsFailedMessageAdmin(localStack.Options());
            var deadline = DateTime.UtcNow + Wait;
            while ((await admin0.CountEventsAsync(contract, app)).Count < ids.Length && DateTime.UtcNow < deadline) await Task.Delay(1000);
            Assert.Equal(ids.Length, (await admin0.InspectEventsAsync(contract, app, limit: 10)).Count);

            using var cancel = new CancellationTokenSource();
            using var admin = new AwsFailedMessageAdmin(localStack.Options(), line => { if (line.StartsWith("replayed ", StringComparison.Ordinal)) cancel.Cancel(); });   // the operator cancels as soon as the first message is done
            var report = await admin.ReplayEventsAsync(contract, app, new ReplayOptions(Limit: 10), cancel.Token);
            Assert.Single(report.MessageIds);                  // the one that was done stays done and is reported
            Assert.True(report.Incomplete);                    // a cancelled run says it did not finish
            // The rest are still parked, not lost and not held (the replayed one may be parked again by this always-failing handler, so it is not counted).
            Assert.Equal(ids.Length - 1, (await admin0.InspectEventsAsync(contract, app, limit: 10)).Count(m => m.MessageId != report.MessageIds[0]));
        });
    }

    [Fact]
    public async Task Messages_that_are_not_polytransit_messages_stay_parked_and_a_gone_destination_is_reported_by_name()
    {
        var contract = Unique("aws.adminmissing"); var app = Unique("missingapp");
        var id = Guid.NewGuid();
        var queue = AwsSnsSqsNames.QueueFor("pt-", app, contract);
        var handler = new ScriptedHandler(new Recorder(), (_, _, _) => Task.FromResult(InboundResult.Faulted("down")));
        await WithAsync(Transport(app), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            Assert.NotNull(await UntilParkedAsync(queue, Wait));
            using var sqs = localStack.Sqs();
            var parkingUrl = (await sqs.GetQueueUrlAsync(AwsSnsSqsNames.ParkingQueueFor(queue))).QueueUrl;
            await sqs.SendMessageAsync(new SendMessageRequest { QueueUrl = parkingUrl, MessageBody = "not ours" });   // no polytransit-headers
            await sqs.SendMessageAsync(new SendMessageRequest { QueueUrl = parkingUrl, MessageBody = "foreign", MessageAttributes = new() { ["polytransit-headers"] = new MessageAttributeValue { DataType = "String", StringValue = "{\"x-foo\":\"1\"}" } } });   // headers but no x-message-id
            using var admin = new AwsFailedMessageAdmin(localStack.Options());

            var report = await admin.ReplayEventsAsync(contract, app, new ReplayOptions(Limit: 10, DryRun: true));
            Assert.Equal([id.ToString()], report.MessageIds);
            Assert.Equal(2, report.Unreplayable.Count);                                      // not PolyTransit messages: never replayed, they would only park again

            var real = await admin.ReplayEventsAsync(contract, app, new ReplayOptions(Limit: 10));
            Assert.Equal([id.ToString()], real.MessageIds);
            Assert.Equal(2, real.Unreplayable.Count);
            Assert.Equal(3, (await Task.Run(async () => { await Task.Delay(TimeSpan.FromSeconds(35)); return await admin.CountEventsAsync(contract, app); })).Count);   // the two foreign messages are still parked, plus the replayed one, which this always-failing handler parked again (and the run did not replay it a second time)

            await sqs.DeleteQueueAsync((await sqs.GetQueueUrlAsync(queue)).QueueUrl);        // the destination is gone
            var gone = await Assert.ThrowsAsync<TransportResourceMissingException>(() => admin.ReplayEventsAsync(contract, app));
            Assert.Contains("source queue", gone.Message);
        });
    }

    [Fact]
    public async Task A_message_SNS_cannot_deliver_lands_in_the_subscription_dead_letter_queue_and_inspect_reports_that_stage_not_a_consumer_failure()
    {
        var contract = Unique("aws.subdlq"); var app = Unique("subapp");
        var queue = AwsSnsSqsNames.QueueFor("pt-", app, contract);
        var recorder = new Recorder();
        var id = Guid.NewGuid();
        await WithAsync(Transport(app, o => o.SubscriptionDeadLetterQueue = true), contract, new ScriptedHandler(recorder), async publisher =>
        {
            using var sqs = localStack.Sqs();
            await sqs.DeleteQueueAsync((await sqs.GetQueueUrlAsync(queue)).QueueUrl);               // the destination of the subscription is gone: a delivery failure, not a consumer failure
            await publisher.PublishAsync(Rich(contract, id), CancellationToken.None);
            using var admin = new AwsFailedMessageAdmin(localStack.Options());
            var deadline = DateTime.UtcNow + Wait;
            while ((await admin.CountSubscriptionFailuresAsync(contract, app)).Count < 1 && DateTime.UtcNow < deadline) await Task.Delay(1000);

            var failed = Assert.Single(await admin.InspectSubscriptionFailuresAsync(contract, app));
            Assert.Equal(FailureStage.PublishToSubscription, failed.FailureStage);
            Assert.Equal(id.ToString(), failed.MessageId);
            Assert.Equal(AwsSnsSqsNames.SubscriptionDeadLetterQueueFor(queue), failed.NativeAddress);
            Assert.Equal(0, recorder.Count);                                                       // the consumer never saw it
        });
    }

    [Fact]
    public async Task Verifying_a_subscription_without_the_dead_letter_queue_or_redrive_says_precisely_what_is_missing_and_changes_nothing()
    {
        var contract = Unique("aws.subverify"); var app = Unique("verifyapp");
        var queue = AwsSnsSqsNames.QueueFor("pt-", app, contract);
        var plain = Transport(app);   // creates the topology WITHOUT a subscription dead-letter queue
        await plain.StartAsync(CancellationToken.None);
        await plain.StartConsumingAsync([Endpoint(contract, new ScriptedHandler(new Recorder()))], CancellationToken.None);
        await plain.StopAsync(CancellationToken.None);

        var verifying = Transport(app, o => { o.ProvisioningMode = TransportProvisioningMode.VerifyExisting; o.SubscriptionDeadLetterQueue = true; });
        await verifying.StartAsync(CancellationToken.None);
        var noQueue = await Assert.ThrowsAsync<TransportResourceMissingException>(() => verifying.StartConsumingAsync([Endpoint(contract, new ScriptedHandler(new Recorder()))], CancellationToken.None));
        Assert.Contains("subscription dead-letter queue", noQueue.Message);

        using var sqs = localStack.Sqs();
        await sqs.CreateQueueAsync(AwsSnsSqsNames.SubscriptionDeadLetterQueueFor(queue));        // the queue exists, the subscription still has no redrive policy
        var noRedrive = await Assert.ThrowsAsync<TransportResourceMissingException>(() => verifying.StartConsumingAsync([Endpoint(contract, new ScriptedHandler(new Recorder()))], CancellationToken.None));
        Assert.Contains("redrive policy", noRedrive.Message);
        Assert.Contains("Nothing was changed", noRedrive.Message);

        var creating = Transport(app, o => o.SubscriptionDeadLetterQueue = true);               // CreateIfMissing meets the same pre-existing subscription: it is not altered, and the start says so
        await creating.StartAsync(CancellationToken.None);
        var existing = await Assert.ThrowsAsync<TransportResourceMissingException>(() => creating.StartConsumingAsync([Endpoint(contract, new ScriptedHandler(new Recorder()))], CancellationToken.None));
        Assert.Contains("never altered", existing.Message);
        var off = Transport(app);                                                                // and turning the option off again is idempotent
        await off.StartAsync(CancellationToken.None);
        await off.StartConsumingAsync([Endpoint(contract, new ScriptedHandler(new Recorder()))], CancellationToken.None);
        await off.StopAsync(CancellationToken.None);
    }
}
