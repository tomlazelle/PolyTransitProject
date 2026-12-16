using System.Text;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;
using PolyTransit.Messages;
using PolyTransit.Transport;
using PolyTransit.Transport.Conformance;

namespace PolyTransit.IntegrationTests;

/// <summary>A fact that runs only when <c>POLYTRANSIT_ASB_CONNECTION_STRING</c> names a real, disposable Service Bus namespace (Standard tier or above). CI has no credentials, so it skips there.</summary>
public sealed class RealServiceBusFactAttribute : FactAttribute
{
    public const string Variable = "POLYTRANSIT_ASB_CONNECTION_STRING";

    public RealServiceBusFactAttribute()
    {
        if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(Variable))) Skip = $"Set {Variable} to a Service Bus namespace connection string (with Manage rights) to run the real-namespace smoke test.";
    }
}

public class AzureServiceBusRealNamespaceTests
{
    [RealServiceBusFact]
    public async Task Create_if_missing_provisions_a_topic_and_subscription_and_an_event_flows_end_to_end()
    {
        var connectionString = Environment.GetEnvironmentVariable(RealServiceBusFactAttribute.Variable)!;
        var contract = "smoke.s" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke-" + Guid.NewGuid().ToString("N")[..8];
        var admin = new ServiceBusAdministrationClient(connectionString);
        var recorder = new Recorder();
        var options = new AzureServiceBusOptions { ConnectionString = connectionString, ProvisioningMode = TransportProvisioningMode.CreateIfMissing };
        var consumer = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AzureServiceBusTransport>.Instance);
        var publisher = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = "smoke-pub" }, options, NullLogger<AzureServiceBusTransport>.Instance);
        try
        {
            await consumer.StartAsync(CancellationToken.None);
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder))], CancellationToken.None);
            await publisher.StartAsync(CancellationToken.None);
            await publisher.EnsureEventRouteAsync(contract, CancellationToken.None);   // idempotent over the topic the consumer created
            var id = Guid.NewGuid().ToString();
            await publisher.PublishAsync(new OutboundTransportMessage(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string> { [MessageHeaders.MessageId] = id }), CancellationToken.None);
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, TimeSpan.FromSeconds(60)));
            Assert.Equal(id, Assert.Single(recorder.Ids));
        }
        finally
        {
            await consumer.StopAsync(CancellationToken.None);
            await publisher.StopAsync(CancellationToken.None);
            try { await admin.DeleteTopicAsync(contract); } catch (Azure.RequestFailedException) { /* already gone */ }
        }
    }

    [RealServiceBusFact]
    public async Task Commands_missing_endpoints_and_dead_lettering_work_on_a_real_namespace()
    {
        var connectionString = Environment.GetEnvironmentVariable(RealServiceBusFactAttribute.Variable)!;
        var contract = "smoke.c" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke-" + Guid.NewGuid().ToString("N")[..8];
        var admin = new ServiceBusAdministrationClient(connectionString);
        var recorder = new Recorder();
        var options = new AzureServiceBusOptions { ConnectionString = connectionString, ProvisioningMode = TransportProvisioningMode.CreateIfMissing };
        var consumer = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AzureServiceBusTransport>.Instance);
        var sender = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = "smoke-pub" }, options, NullLogger<AzureServiceBusTransport>.Instance);
        var queue = AzureServiceBusNames.CommandQueueFor(app, contract);
        OutboundTransportMessage Command(string endpoint, Guid id) => new(contract, Encoding.UTF8.GetBytes("{\"n\":1}"), new Dictionary<string, string> { [MessageHeaders.MessageId] = id.ToString() }, endpoint);
        try
        {
            await sender.StartAsync(CancellationToken.None);
            var missing = await Assert.ThrowsAsync<EndpointNotFoundException>(() => sender.PublishAsync(Command(app, Guid.NewGuid()), CancellationToken.None));   // nobody has created the queue yet
            Assert.Equal(PublishOutcome.Unroutable, PublishOutcomeClassifier.Classify(missing));

            await consumer.StartAsync(CancellationToken.None);
            await consumer.StartConsumingAsync([new ConsumerEndpoint(new PolyTransit.Contracts.ContractIdentity(contract, "1.0"), new ScriptedHandler(recorder, (_, _, _) => Task.FromResult(new InboundResult(InboundDisposition.Fault, "smoke fault"))), IsCommand: true)], CancellationToken.None);
            var id = Guid.NewGuid();
            var started = DateTime.UtcNow;
            while (true)   // a real namespace needs a moment before a just-created queue is found by a sender
            {
                try { await sender.PublishAsync(Command(app, id), CancellationToken.None); break; }
                catch (EndpointNotFoundException) when (DateTime.UtcNow - started < TimeSpan.FromSeconds(60)) { await Task.Delay(1000); }
            }
            Console.WriteLine($"command accepted {(DateTime.UtcNow - started).TotalSeconds:F1}s after the receiver started");
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 1, TimeSpan.FromSeconds(60)));

            await using var client = new ServiceBusClient(connectionString);
            await using var dead = client.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
            var parked = await dead.ReceiveMessageAsync(TimeSpan.FromSeconds(30));
            Assert.NotNull(parked);
            Assert.Equal("fault", parked!.DeadLetterReason);
            Assert.Equal(id.ToString(), parked.ApplicationProperties[MessageHeaders.MessageId]);
        }
        finally
        {
            try { await consumer.StopAsync(CancellationToken.None); }
            finally
            {
                try { await sender.StopAsync(CancellationToken.None); }
                finally { try { await admin.DeleteQueueAsync(queue); } catch (Azure.RequestFailedException) { /* already gone */ } }
            }
        }
    }

    [RealServiceBusFact]
    public async Task Outbox_dispatch_keeps_identity_and_trace_context_on_a_real_namespace()
    {
        var connectionString = Environment.GetEnvironmentVariable(RealServiceBusFactAttribute.Variable)!;
        var contract = "smoke.o" + Guid.NewGuid().ToString("N")[..10];
        var app = "smoke-" + Guid.NewGuid().ToString("N")[..8];
        var admin = new ServiceBusAdministrationClient(connectionString);
        var recorder = new Recorder();
        var options = new AzureServiceBusOptions { ConnectionString = connectionString, ProvisioningMode = TransportProvisioningMode.CreateIfMissing };
        var consumer = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = app }, options, NullLogger<AzureServiceBusTransport>.Instance);
        var publisher = new AzureServiceBusTransport(new MessagingOptions { ApplicationName = "smoke-pub" }, options, NullLogger<AzureServiceBusTransport>.Instance);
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
            await Assert.ThrowsAsync<IOException>(() => dispatcher.DispatchOnceAsync(CancellationToken.None));   // accepted by Service Bus, then "died" before recording it
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
            while (store.Count(OutboxState.Sent) < 1 && DateTime.UtcNow < deadline)
            {
                try { await dispatcher.DispatchOnceAsync(CancellationToken.None); } catch (Exception ex) when (ex is not OperationCanceledException) { /* a transient cloud error: the row stays pending and the next pass retries */ }
                await Task.Delay(500);
            }
            Assert.Equal(1, store.Count(OutboxState.Sent));
            Assert.True(await recorder.WaitForAsync(r => r.Count >= 2, TimeSpan.FromSeconds(60)), "at least once: published again after the lease expired");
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
                finally { try { await admin.DeleteTopicAsync(contract); } catch (Azure.RequestFailedException) { /* already gone */ } }
            }
        }
    }

    /// <summary>
    /// The workflow runs this last (always): it removes anything an interrupted smoke run left in the namespace. It deletes every <c>smoke.*</c> topic and <c>smoke-*</c> queue, so it needs the explicit
    /// opt-in <c>POLYTRANSIT_LIVE_SWEEP=1</c> and a namespace dedicated to these tests. A delete that fails for any reason but "not found" fails the sweep.
    /// </summary>
    [RealServiceBusSweepFact]
    [Trait("Category", "LiveSweep")]
    public async Task Sweep_entities_left_by_interrupted_smoke_runs()
    {
        var admin = new ServiceBusAdministrationClient(Environment.GetEnvironmentVariable(RealServiceBusFactAttribute.Variable)!);
        await foreach (var topic in admin.GetTopicsAsync())
            if (topic.Name.StartsWith("smoke.", StringComparison.Ordinal)) try { await admin.DeleteTopicAsync(topic.Name); } catch (Azure.RequestFailedException ex) when (ex.Status == 404) { }
        await foreach (var queue in admin.GetQueuesAsync())
            if (queue.Name.StartsWith("smoke-", StringComparison.Ordinal)) try { await admin.DeleteQueueAsync(queue.Name); } catch (Azure.RequestFailedException ex) when (ex.Status == 404) { }
    }
}

/// <summary>Like <see cref="RealServiceBusFactAttribute"/> but also needs <c>POLYTRANSIT_LIVE_SWEEP=1</c>, because it deletes by name pattern.</summary>
public sealed class RealServiceBusSweepFactAttribute : FactAttribute
{
    public RealServiceBusSweepFactAttribute()
    {
        if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(RealServiceBusFactAttribute.Variable)) || Environment.GetEnvironmentVariable("POLYTRANSIT_LIVE_SWEEP") != "1")
            Skip = "Set POLYTRANSIT_ASB_CONNECTION_STRING and POLYTRANSIT_LIVE_SWEEP=1 (a namespace dedicated to the smoke tests) to remove leftover smoke entities.";
    }
}
