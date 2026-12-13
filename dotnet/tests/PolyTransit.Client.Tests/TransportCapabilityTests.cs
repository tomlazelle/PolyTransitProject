using PolyTransit.Client.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Outbox;
using PolyTransit.Client.Runtime;
using PolyTransit.Contracts;
using PolyTransit.Outbox;
using PolyTransit.Transport;

namespace PolyTransit.Client.Tests;

/// <summary>
/// A configurable fake of a second broker (PT-801): it declares exactly the capabilities a test gives it, records what it is asked to do, and can simulate each
/// publish outcome. It carries no broker type, which is what the neutral contract promises.
/// </summary>
public sealed class CapabilityFakeTransport(string provider, TransportCapabilities declared)
    : IMessageTransport, ICommandTransport, ITransportCapabilities
{
    public string Provider { get; } = provider;

    public TransportCapabilities Capabilities { get; } = declared;

    public List<OutboundTransportMessage> Sent { get; } = [];

    public Exception? PublishFailure { get; set; }

    public Task StartAsync(CancellationToken ct) => Task.CompletedTask;

    public Task StopAsync(CancellationToken ct) => Task.CompletedTask;

    public Task PublishAsync(OutboundTransportMessage message, CancellationToken ct)
    {
        Sent.Add(message);                                   // handed to the "broker" first, so an unknown outcome really may have been delivered
        return PublishFailure is null ? Task.CompletedTask : Task.FromException(PublishFailure);
    }
}

public class TransportCapabilityTests
{
    private sealed class DeclaresCommandsWithoutImplementingThem : IMessageTransport, ITransportCapabilities
    {
        public string Provider => "liar";
        public TransportCapabilities Capabilities => TransportCapabilities.Commands;
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
        public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) => Task.CompletedTask;
    }

    private sealed class ColdStorage : IMessageTransport, ITransportCapabilities
    {
        public string Provider => "cold";
        public TransportCapabilities Capabilities => TransportCapabilities.DelayedDelivery | TransportCapabilities.PreprovisionedResources | TransportCapabilities.UnroutableDetection;
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
        public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) => Task.CompletedTask;
    }

    [Fact]
    public void A_transport_with_no_declaration_gets_its_capabilities_from_the_interfaces_it_implements()
    {
        Assert.Equal(TransportCapabilities.Events, new PublishOnlyTransport().GetCapabilities());
        var full = new FakeTransport().GetCapabilities();   // request + consumer + status
        Assert.Equal(TransportCapabilities.Events | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply, full);
        Assert.Equal("PublishOnlyTransport", new PublishOnlyTransport().ProviderName());
    }

    [Fact]
    public void A_declared_capability_is_added_and_an_interface_backed_one_that_is_not_implemented_is_an_error()
    {
        var cold = new ColdStorage();
        Assert.True(cold.Supports(TransportCapabilities.DelayedDelivery | TransportCapabilities.UnroutableDetection));
        Assert.False(cold.Supports(TransportCapabilities.Commands));
        Assert.Equal("cold", cold.ProviderName());

        var ex = Assert.Throws<UnsupportedTransportCapabilityException>(() => new DeclaresCommandsWithoutImplementingThem().GetCapabilities());
        Assert.Equal("liar", ex.Provider);
        Assert.Equal(TransportCapabilities.Commands, ex.Capability);
    }

    [Fact]
    public void A_missing_capability_is_refused_deterministically_naming_the_adapter_and_the_feature()
    {
        var ex = Assert.Throws<UnsupportedTransportCapabilityException>(() => new ColdStorage().Require(TransportCapabilities.RequestReply, "Request/response"));
        Assert.Contains("cold", ex.Message);
        Assert.Contains("Request/response", ex.Message);
        Assert.Equal(TransportCapabilities.RequestReply, ex.Capability);
        new ColdStorage().Require(TransportCapabilities.DelayedDelivery, "Delayed delivery");   // supported: no throw
    }

    [Fact]
    public void A_provisioning_mode_the_adapter_cannot_honour_is_refused_in_either_direction()
    {
        var preprovisionedOnly = new ColdStorage();
        preprovisionedOnly.RequireProvisioning(TransportProvisioningMode.VerifyExisting);
        Assert.Throws<UnsupportedTransportCapabilityException>(() => preprovisionedOnly.RequireProvisioning(TransportProvisioningMode.CreateIfMissing));

        var creatorOnly = new CreatorOnly();
        creatorOnly.RequireProvisioning(TransportProvisioningMode.CreateIfMissing);
        Assert.Throws<UnsupportedTransportCapabilityException>(() => creatorOnly.RequireProvisioning(TransportProvisioningMode.VerifyExisting));
    }

    private sealed class CreatorOnly : IMessageTransport, ITransportCapabilities
    {
        public string Provider => "creator";
        public TransportCapabilities Capabilities => TransportCapabilities.CreatesResources;
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
        public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) => Task.CompletedTask;
    }

    public static IEnumerable<object?[]> Outcomes() =>
    [
        [null, PublishOutcome.Accepted],
        [new ContractValidationException(new ContractIdentity("orders.order-submitted", "1.0"), null, []), PublishOutcome.NotSent],
        [new TransportUnavailableException("down"), PublishOutcome.NotSent],
        [new PublishOutcomeUnknownException("no confirm"), PublishOutcome.Unknown],   // a TransportUnavailableException subtype, but it may have been delivered
        [new TransportResourceMissingException("topic", "no such topic"), PublishOutcome.NotSent],
        [new PublishRejectedException("nack"), PublishOutcome.Rejected],
        [new UnroutableMessageException("nobody"), PublishOutcome.Unroutable],
        [new EndpointNotFoundException("billing", "no such endpoint"), PublishOutcome.Unroutable],
        [new OperationCanceledException(), PublishOutcome.Unknown],
        [new InvalidOperationException("provider bug"), PublishOutcome.Unknown],
    ];

    [Theory]
    [MemberData(nameof(Outcomes))]
    public void A_publish_result_is_classified_the_same_way_for_every_provider(Exception? failure, PublishOutcome expected) =>
        Assert.Equal(expected, PublishOutcomeClassifier.Classify(failure));

    private static MessagingRuntime Runtime(MessagingOptions options, IMessageTransport transport) =>
        new(options, new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted), NullLogger<MessagingRuntime>.Instance, transport);

    [Fact]
    public async Task Commands_on_a_transport_without_the_capability_stop_the_host_instead_of_being_fanned_out()
    {
        var options = new MessagingOptions { ApplicationName = "orders" };
        options.UseContractRegistry("http://registry").AddCommandSender<OrderSubmitted>();
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => Runtime(options, new PublishOnlyTransport()).StartAsync(default));
        Assert.Contains("point-to-point commands", ex.ToString());

        // The same registration is fine on a transport that has the capability.
        var ok = Runtime(options, new FakeTransport());
        await ok.StartAsync(default);
        await ok.StopAsync(default);
    }

    [Fact]
    public async Task A_transport_that_declares_a_capability_it_does_not_implement_is_reported_with_the_other_startup_failures()
    {
        var options = new MessagingOptions { ApplicationName = "orders" };
        options.UseContractRegistry("http://registry").AddCommandSender<OrderSubmitted>();
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(options, new DeclaresCommandsWithoutImplementingThem()).StartAsync(default));
        Assert.Contains(ex.Failures, f => f.Reason.Contains("liar") && f.Reason.Contains("declares"));
    }

    [Fact]
    public async Task The_outbox_refuses_to_publish_a_command_row_on_a_transport_without_the_capability_instead_of_publishing_it_as_an_event()
    {
        var provider = new FakeOutbox();
        var tx = provider.Begin();
        var id = Guid.NewGuid();
        await provider.WriteAsync(tx, new NewOutboxEntry(id, "orders.order-submitted", "billing", null, new Dictionary<string, string> { ["x-message-id"] = id.ToString() }, "{}"), default);
        tx.Commit();
        var transport = new PublishOnlyRecordingTransport();
        await new OutboxBatchPublisher(provider, transport, new OutboxOptions { MaxAttempts = 1 }, NullLogger<OutboxBatchPublisher>.Instance).DispatchOnceAsync(default);
        Assert.Empty(transport.Sent);                                   // nothing was published, as an event or otherwise
        Assert.Equal(1, provider.Count(OutboxState.Failed));           // poison with the capability error as the reason
    }

    private sealed class PublishOnlyRecordingTransport : IMessageTransport
    {
        public List<OutboundTransportMessage> Sent { get; } = [];
        public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
        public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
        public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) { Sent.Add(m); return Task.CompletedTask; }
    }

    [Fact]
    public async Task The_outbox_dispatcher_carries_events_and_commands_through_the_neutral_transport_and_an_unknown_outcome_retains_the_message_id()
    {
        var provider = new FakeOutbox();
        var tx = provider.Begin();
        var evt = Guid.NewGuid(); var cmd = Guid.NewGuid();
        await provider.WriteAsync(tx, new NewOutboxEntry(evt, "orders.order-submitted", null, null, new Dictionary<string, string> { ["x-message-id"] = evt.ToString() }, "{}"), default);
        await provider.WriteAsync(tx, new NewOutboxEntry(cmd, "orders.order-submitted", "billing", null, new Dictionary<string, string> { ["x-message-id"] = cmd.ToString() }, "{}"), default);
        tx.Commit();

        var transport = new CapabilityFakeTransport("fake-broker", TransportCapabilities.None) { PublishFailure = new PublishOutcomeUnknownException("confirm lost") };
        var options = new OutboxOptions { RetryInitialDelay = TimeSpan.FromMilliseconds(1), RetryMaxDelay = TimeSpan.FromMilliseconds(1) };
        var dispatcher = new OutboxBatchPublisher(provider, transport, options, NullLogger<OutboxBatchPublisher>.Instance);
        await dispatcher.DispatchOnceAsync(default);   // both are handed over, the broker's answer is lost: both stay pending
        Assert.Equal(2, provider.Count(OutboxState.Pending));

        transport.PublishFailure = null;
        for (var i = 0; i < 100 && provider.Count(OutboxState.Sent) < 2; i++)   // the retry delay is 1 ms; poll instead of sleeping a fixed time
        {
            await Task.Delay(20);
            await dispatcher.DispatchOnceAsync(default);   // redelivered with the same ids
        }
        Assert.Equal(2, provider.Count(OutboxState.Sent));
        Assert.Equal(new[] { evt.ToString(), cmd.ToString() }.Order(), transport.Sent.Select(m => m.Headers["x-message-id"]).Distinct().Order());
        Assert.Contains(transport.Sent, m => m.Endpoint == "billing");
        Assert.Contains(transport.Sent, m => m.Endpoint is null);
    }
}
