using System.Text;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Configuration;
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
}
