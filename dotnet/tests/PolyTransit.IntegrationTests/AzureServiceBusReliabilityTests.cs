using System.Text;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AzureServiceBus;
using PolyTransit.AzureServiceBus.Admin;
using PolyTransit.Client.Configuration;
using PolyTransit.Inbox;
using PolyTransit.Messages;
using PolyTransit.Transport;
using PolyTransit.Transport.Conformance;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// Reliability behaviour that belongs to Service Bus itself (PT-805, docs/azure-service-bus.md): lock loss, native delivery counting, the dead-letter queue's reason and diagnostics, and duplicate handling
/// with the inbox under at-least-once delivery. They run against the emulator's pre-created entities (locks of 5 seconds, max delivery count 10).
/// </summary>
[Collection("servicebus")]
public sealed class AzureServiceBusReliabilityTests(ServiceBusEmulatorFixture emulator)
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(60);
    private static string App => ServiceBusEmulatorFixture.Apps[0];

    private AzureServiceBusTransport Transport(string app, Action<AzureServiceBusOptions>? tune = null)
    {
        var bus = new AzureServiceBusOptions { ConnectionString = emulator.ConnectionString, ProvisioningMode = TransportProvisioningMode.VerifyExisting, UseManagementApi = false, ShutdownTimeout = TimeSpan.FromSeconds(5) };
        tune?.Invoke(bus);
        return new AzureServiceBusTransport(new MessagingOptions { ApplicationName = app }, bus, NullLogger<AzureServiceBusTransport>.Instance);
    }

    private const string TraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    private static OutboundTransportMessage Rich(string contract, Guid id) => new(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string>
    {
        [MessageHeaders.MessageId] = id.ToString(), [MessageHeaders.CorrelationId] = "corr-" + id, [MessageHeaders.CausationId] = "cause-" + id, [MessageHeaders.Source] = "billing", [MessageHeaders.TraceParent] = TraceParent,
    });

    private static OutboundTransportMessage Event(string contract, Guid id) => new(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string>
    {
        [MessageHeaders.MessageId] = id.ToString(),
        [MessageHeaders.CorrelationId] = "corr-" + id,
    });

    /// <summary>Starts <paramref name="consumer"/> on <paramref name="contract"/> and a publisher, runs <paramref name="body"/> with the publisher, and stops both.</summary>
    private async Task WithAsync(AzureServiceBusTransport consumer, string contract, IInboundMessageHandler handler, Func<AzureServiceBusTransport, Task> body)
    {
        var publisher = Transport("azpub");
        await consumer.StartAsync(CancellationToken.None);
        await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), handler)], CancellationToken.None);
        await publisher.StartAsync(CancellationToken.None);
        try { await body(publisher); }
        finally { await consumer.StopAsync(CancellationToken.None); await publisher.StopAsync(CancellationToken.None); }
    }

    private async Task<IReadOnlyList<ServiceBusReceivedMessage>> DeadLettersAsync(string topic, string subscription)
    {
        await using var client = new ServiceBusClient(emulator.ConnectionString);
        await using var receiver = client.CreateReceiver(topic, subscription, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        return await receiver.PeekMessagesAsync(100);
    }

    private async Task<IReadOnlyList<ServiceBusReceivedMessage>> UntilDeadLetteredAsync(string topic, string subscription, TimeSpan timeout)
    {
        await using var client = new ServiceBusClient(emulator.ConnectionString);
        await using var receiver = client.CreateReceiver(topic, subscription, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var found = await receiver.PeekMessagesAsync(100, fromSequenceNumber: 0);
            if (found.Count > 0) return found;
            await Task.Delay(300);
        }
        return [];
    }

    [Fact]
    public async Task A_lock_lost_mid_handler_delivers_the_same_message_again_and_loses_nothing()
    {
        var contract = emulator.NextTopic();
        var recorder = new Recorder();
        // Renewal off and a handler longer than the 5 second lock: the broker takes the message back, as it does when a renewal fails.
        var handler = new ScriptedHandler(recorder, async (_, attempt, ct) => { if (attempt == 1) await Task.Delay(TimeSpan.FromSeconds(9), ct); return InboundResult.Ack; });
        var id = Guid.NewGuid();
        await WithAsync(Transport(App, o => o.MaxAutoLockRenewalDuration = TimeSpan.Zero), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, Wait));
            await Task.Delay(TimeSpan.FromSeconds(12));   // the first handler finishes (its completion is refused: the lock is gone); the second one acknowledged
            Assert.All(recorder.Ids, got => Assert.Equal(id.ToString(), got));
            Assert.Empty(await DeadLettersAsync(contract, App));
        });
    }

    [Fact]
    public async Task A_handler_that_throws_is_given_back_without_a_hot_loop_and_the_broker_dead_letters_it_at_max_delivery_count()
    {
        var contract = emulator.NextTopic();
        var recorder = new Recorder();
        var handler = new ScriptedHandler(recorder, (_, _, _) => throw new InvalidOperationException("dependency down"));   // an infrastructure failure, not a handler result
        var id = Guid.NewGuid();
        var started = DateTime.UtcNow;
        await WithAsync(Transport(App), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            var dead = await UntilDeadLetteredAsync(contract, App, TimeSpan.FromSeconds(90));
            var message = Assert.Single(dead);
            Assert.Equal(id.ToString(), message.ApplicationProperties[MessageHeaders.MessageId]);   // nothing lost: the original, with its identity, is parked
            Assert.Equal("MaxDeliveryCountExceeded", message.DeadLetterReason);
            Assert.Equal(10, recorder.Count);                                                       // the broker's own delivery count, not PolyTransit's retry count
            Assert.True(DateTime.UtcNow - started >= TimeSpan.FromSeconds(8), "each failed delivery pauses before it is given back, so a broken dependency cannot be hammered");
        });
    }

    [Theory]
    [InlineData(InboundDisposition.Fault)]
    [InlineData(InboundDisposition.Invalid)]
    public async Task A_dead_lettered_message_keeps_its_identity_the_reason_and_diagnostic_properties(InboundDisposition disposition)
    {
        var contract = emulator.NextTopic();
        var recorder = new Recorder();
        var handler = new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(new InboundResult(disposition, "why it failed",
            disposition == InboundDisposition.Invalid ? [new PolyTransit.Contracts.ValidationError("$.n", "must be a string")] : null)));
        var id = Guid.NewGuid();
        await WithAsync(Transport(App), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            var message = Assert.Single(await UntilDeadLetteredAsync(contract, App, Wait));
            var fault = disposition == InboundDisposition.Fault;
            Assert.Equal(fault ? "fault" : "invalid", message.DeadLetterReason);
            Assert.Equal("why it failed", message.DeadLetterErrorDescription);
            Assert.Equal(id.ToString(), message.ApplicationProperties[MessageHeaders.MessageId]);
            Assert.Equal("corr-" + id, message.ApplicationProperties[MessageHeaders.CorrelationId]);
            Assert.Equal(App, message.ApplicationProperties[fault ? MessageHeaders.ErrorConsumer : MessageHeaders.InvalidConsumer]);
            Assert.True(DateTimeOffset.TryParse((string)message.ApplicationProperties[fault ? MessageHeaders.ErrorTimestamp : MessageHeaders.InvalidTimestamp], out var at) && at.Offset == TimeSpan.Zero, "diagnostic times are UTC");
            if (!fault) Assert.Contains("must be a string", (string)message.ApplicationProperties[MessageHeaders.InvalidErrors]);
            Assert.Equal("{\"n\":1}", message.Body.ToString());   // the body is parked unchanged, so it can be replayed
        });
    }

    private AzureFailedMessageAdmin Admin() => new(new AzureServiceBusOptions { ConnectionString = emulator.ConnectionString, UseManagementApi = false });

    /// <summary>
    /// PT-978 / docs/failed-messages-design.md: the admin library lists what PolyTransit parked, as normalized records, by peeking. The same record comes out of an <c>Invalid</c>, a <c>Fault</c> and a
    /// broker max-delivery dead-letter, each with its native reason and the original canonical id, and inspecting (twice) removes nothing.
    /// </summary>
    [Theory]
    [InlineData("invalid")]
    [InlineData("fault")]
    [InlineData("max-delivery")]
    public async Task The_admin_library_lists_failed_messages_with_the_native_reason_and_the_original_id_and_removes_nothing(string how)
    {
        var contract = emulator.NextTopic();
        var recorder = new Recorder();
        var handler = new ScriptedHandler(recorder, (_, _, _) => how switch
        {
            "invalid" => Task.FromResult(new InboundResult(InboundDisposition.Invalid, "bad field", [new PolyTransit.Contracts.ValidationError("$.secret", "'hunter2' is not allowed")])),
            "fault" => Task.FromResult(new InboundResult(InboundDisposition.Fault, "dependency down")),
            _ => throw new InvalidOperationException("infrastructure failure"),
        });
        var id = Guid.NewGuid();
        await WithAsync(Transport(App), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            await UntilDeadLetteredAsync(contract, App, how == "max-delivery" ? TimeSpan.FromSeconds(90) : Wait);
            await using var admin = Admin();

            var first = Assert.Single(await admin.InspectEventsAsync(contract, App));
            var again = Assert.Single(await admin.InspectEventsAsync(contract, App));      // peek: inspecting twice shows the same message
            Assert.Equal(first.MessageId, again.MessageId);
            Assert.Single(await DeadLettersAsync(contract, App));                         // and it is still dead-lettered

            Assert.Equal(id.ToString(), first.MessageId);                                 // the canonical id, never the broker's per-copy id
            Assert.Equal("azure-service-bus", first.Provider);
            Assert.Equal($"{contract}/Subscriptions/{App}", first.OriginalDestination);   // subscription dead-letter queue, not a queue's
            Assert.Equal($"{contract}/Subscriptions/{App}/$deadletterqueue", first.NativeAddress);
            Assert.Equal("corr-" + id, first.CorrelationId);
            Assert.True(first.PayloadRetrievable);
            Assert.Null(first.Payload);                                                   // hidden unless asked for
            Assert.Equal(7, first.SizeBytes);
            switch (how)
            {
                case "invalid":
                    Assert.Equal("invalid", first.NativeReason);
                    Assert.Equal(FailureStage.Validation, first.FailureStage);
                    Assert.Equal(App, first.ConsumerApplication);
                    Assert.DoesNotContain("hunter2", first.Diagnostics ?? "");           // the validation text can quote payload values
                    Assert.Contains("$.secret", first.Diagnostics);
                    break;
                case "fault":
                    Assert.Equal("fault", first.NativeReason);
                    Assert.Equal(FailureStage.ConsumerProcessing, first.FailureStage);
                    Assert.Equal(App, first.ConsumerApplication);
                    break;
                default:
                    Assert.Equal("MaxDeliveryCountExceeded", first.NativeReason);
                    Assert.Null(first.FailureStage);                                      // the broker moved it: where it failed is not known
                    Assert.Null(first.ConsumerApplication);
                    Assert.Equal(10, first.Attempts);
                    break;
            }

            var withPayload = Assert.Single(await admin.InspectEventsAsync(contract, App, showPayload: true));
            Assert.Equal("{\"n\":1}", withPayload.Payload);
            // The emulator cannot peek a transfer dead-letter queue (GeneralError), so FailedMessageSource.TransferDeadLetter is covered by the mapping unit test and verified only on a real namespace (#295).
            var count = await admin.CountEventsAsync(contract, App);                       // no management API on the emulator: counted by peeking, and it says so
            Assert.Equal(new FailedMessageCount(1, true, "peek"), count);
            Assert.Single(await DeadLettersAsync(contract, App));
        });
    }

    [Fact]
    public async Task Inspecting_an_entity_that_does_not_exist_says_so_and_a_limit_out_of_range_is_refused()
    {
        await using var admin = Admin();
        await Assert.ThrowsAsync<TransportResourceMissingException>(() => admin.InspectEventsAsync("no.such.topic", App));
        await Assert.ThrowsAsync<TransportResourceMissingException>(() => admin.CountEventsAsync("no.such.topic", App));   // counting by peeking says the same
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.InspectEventsAsync(emulator.NextTopic(), App, limit: 0));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.InspectEventsAsync(emulator.NextTopic(), App, limit: AzureFailedMessageAdmin.MaxLimit + 1));
    }

    [Fact]
    public async Task A_duplicate_delivery_is_recognised_by_the_inbox_and_the_handler_runs_once()
    {
        var contract = emulator.NextTopic();
        var inbox = new PolyTransit.Client.Inbox.InMemoryInboxStore();
        var recorder = new Recorder();
        var ran = 0; var finished = 0;
        // What the consumer pipeline does with an inbox: claim by (consumer, message id), run, complete; a duplicate is acknowledged without running.
        var handler = new ScriptedHandler(recorder, async (message, _, ct) =>
        {
            var key = message.Headers[MessageHeaders.MessageId];
            var claim = await inbox.TryBeginAsync(App, key, TimeSpan.FromMinutes(1), ct);
            if (claim.Result == InboxBeginResult.Started)
            {
                Interlocked.Increment(ref ran);
                await inbox.CompleteAsync(App, key, ct);
            }
            Interlocked.Increment(ref finished);
            return InboundResult.Ack;
        });
        var id = Guid.NewGuid();
        await WithAsync(Transport(App), contract, handler, async publisher =>
        {
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);
            await publisher.PublishAsync(Event(contract, id), CancellationToken.None);   // a publisher retry after an unknown outcome: the same message id, delivered twice
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, Wait));
            var deadline = DateTime.UtcNow + Wait;
            while (Volatile.Read(ref finished) < 2 && DateTime.UtcNow < deadline) await Task.Delay(50);   // both deliveries have been through the inbox
            Assert.Equal(2, Volatile.Read(ref finished));
            Assert.Equal(1, Volatile.Read(ref ran));
        });
    }

    /// <summary>
    /// The identity policy (docs/transports.md): the canonical identity is the <c>x-message-id</c> property; the broker's MessageId is bookkeeping. A replay made with the documented recipe in
    /// docs/azure-service-bus.md uses a fresh broker id, keeps the canonical one, drops retry and failure state, and reaches only the failing application.
    /// </summary>
    [Fact]
    public async Task A_replay_made_with_the_documented_recipe_keeps_the_canonical_id_uses_a_fresh_broker_id_and_reaches_only_the_failing_application()
    {
        var contract = emulator.NextTopic();
        var failing = new Recorder(); var bystander = new Recorder();
        var id = Guid.NewGuid();
        var handler = new ScriptedHandler(failing, (_, attempt, _) => Task.FromResult(attempt == 1 ? InboundResult.Faulted("dependency was down") : InboundResult.Ack));
        var other = Transport(ServiceBusEmulatorFixture.Apps[1]);
        await other.StartAsync(CancellationToken.None);
        await other.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(bystander))], CancellationToken.None);
        try
        {
            await WithAsync(Transport(App), contract, handler, async publisher =>
            {
                await publisher.PublishAsync(Rich(contract, id), CancellationToken.None);
                var parked = Assert.Single(await UntilDeadLetteredAsync(contract, App, Wait));
                Assert.Equal(id.ToString(), parked.ApplicationProperties[MessageHeaders.MessageId]);

                // The recipe, as documented.
                await using var client = new ServiceBusClient(emulator.ConnectionString);
                await using var dead = client.CreateReceiver(contract, App, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
                await using var sender = client.CreateSender(contract);
                var batch = await dead.ReceiveMessagesAsync(50, TimeSpan.FromSeconds(5));
                var original = Assert.Single(batch);
                var copy = new ServiceBusMessage(original.Body) { ContentType = original.ContentType, MessageId = Guid.NewGuid().ToString("N"), CorrelationId = original.CorrelationId };
                foreach (var (key, value) in original.ApplicationProperties)
                    if (key is not ("x-retry-count" or "x-retry-reason" or "x-retry-timestamp" or "DeadLetterReason" or "DeadLetterErrorDescription") && !key.StartsWith("x-error-") && !key.StartsWith("x-invalid-"))
                        copy.ApplicationProperties[key] = value;
                copy.ApplicationProperties["x-target-application"] = App;
                var replays = original.ApplicationProperties.TryGetValue("x-replay-count", out var n) && int.TryParse(n?.ToString(), out var c) ? c : 0;
                copy.ApplicationProperties["x-replay-count"] = (replays + 1).ToString();
                copy.ApplicationProperties["x-replayed-at"] = DateTimeOffset.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'");
                copy.ApplicationProperties["x-replayed-from"] = contract + "/Subscriptions/" + App + "/$deadletterqueue";
                await sender.SendMessageAsync(copy);
                await dead.CompleteMessageAsync(original);

                Assert.True(await failing.WaitForAsync(r => r.Count >= 2, Wait), "the replay is delivered");
                Assert.NotEqual(original.MessageId, copy.MessageId);                                   // broker identity: fresh, so duplicate detection cannot drop the replay
                Assert.All(failing.Ids, got => Assert.Equal(id.ToString(), got));                        // canonical identity: unchanged, so the inbox can suppress a message that was in fact processed
                var replayed = failing.Messages.Last();
                Assert.False(replayed.Headers.ContainsKey(MessageHeaders.RetryCount));
                Assert.DoesNotContain(replayed.Headers.Keys, k => k.StartsWith("x-error-", StringComparison.OrdinalIgnoreCase));
                Assert.Equal("corr-" + id, replayed.Headers[MessageHeaders.CorrelationId]);
                Assert.Equal("cause-" + id, replayed.Headers[MessageHeaders.CausationId]);               // identity, causation, trace and source survive a replay
                Assert.Equal("billing", replayed.Headers[MessageHeaders.Source]);
                Assert.Equal(TraceParent, replayed.Headers[MessageHeaders.TraceParent]);
                Assert.DoesNotContain(replayed.Headers.Keys, k => k.StartsWith("DeadLetter", StringComparison.OrdinalIgnoreCase));
                Assert.Equal("1", replayed.Headers[MessageHeaders.ReplayCount]);                          // the audit trail
                Assert.True(DateTimeOffset.TryParse(replayed.Headers[MessageHeaders.ReplayedAt], out var at) && at.Offset == TimeSpan.Zero, "replay time is UTC");
                Assert.Empty(await DeadLettersAsync(contract, App));
                await Task.Delay(TimeSpan.FromSeconds(2));
                Assert.Equal(1, bystander.Count);                                                      // the original publish only: the replay was addressed to the failing application
            });
        }
        finally { await other.StopAsync(CancellationToken.None); }
    }

    [Fact]
    public async Task The_admin_library_replays_selected_failed_messages_dry_run_changes_nothing_and_two_operators_never_replay_the_same_message_twice()
    {
        var contract = emulator.NextTopic();
        var recorder = new Recorder();
        var failing = true;
        var handler = new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(failing ? InboundResult.Faulted("dependency was down") : InboundResult.Ack));
        var ids = Enumerable.Range(0, 4).Select(_ => Guid.NewGuid()).ToArray();
        await WithAsync(Transport(App), contract, handler, async publisher =>
        {
            foreach (var id in ids) await publisher.PublishAsync(Rich(contract, id), CancellationToken.None);
            var deadline = DateTime.UtcNow + Wait;
            while ((await DeadLettersAsync(contract, App)).Count < ids.Length && DateTime.UtcNow < deadline) await Task.Delay(500);
            Assert.Equal(ids.Length, (await DeadLettersAsync(contract, App)).Count);
            var before = recorder.Count;
            failing = false;
            var audit = new System.Collections.Concurrent.ConcurrentQueue<string>();
            await using var admin = new AzureFailedMessageAdmin(new AzureServiceBusOptions { ConnectionString = emulator.ConnectionString, UseManagementApi = false }, audit.Enqueue);

            var dry = await admin.ReplayEventsAsync(contract, App, new ReplayOptions(Limit: 10, DryRun: true));
            Assert.True(dry.DryRun);
            Assert.Equal(ids.Length, dry.MessageIds.Count);
            Assert.Equal(ids.Length, (await DeadLettersAsync(contract, App)).Count);          // nothing sent, nothing settled
            Assert.Equal(before, recorder.Count);

            var one = await admin.ReplayEventsAsync(contract, App, new ReplayOptions([ids[0].ToString()]));
            Assert.Equal([ids[0].ToString()], one.MessageIds);
            Assert.Null(one.Failure);
            Assert.True(await recorder.WaitForAsync(r => r.Ids.Contains(ids[0].ToString()) && r.Count > before, Wait), "the replay is delivered");
            Assert.Equal(ids.Length - 1, (await DeadLettersAsync(contract, App)).Count);
            Assert.Contains(audit, line => line.Contains(ids[0].ToString()) && line.StartsWith("replayed "));

            await using var other = new AzureFailedMessageAdmin(new AzureServiceBusOptions { ConnectionString = emulator.ConnectionString, UseManagementApi = false });
            var both = await Task.WhenAll(admin.ReplayEventsAsync(contract, App, new ReplayOptions(Limit: 10)), other.ReplayEventsAsync(contract, App, new ReplayOptions(Limit: 10)));
            var all = both.SelectMany(r => r.MessageIds).ToList();
            Assert.Equal(ids.Length - 1, all.Count);                                          // each remaining message exactly once between them
            Assert.Equal(all.Count, all.Distinct().Count());
            Assert.Empty(await DeadLettersAsync(contract, App));
        });
    }
}
