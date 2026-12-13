using System.Text;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AzureServiceBus;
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
}
