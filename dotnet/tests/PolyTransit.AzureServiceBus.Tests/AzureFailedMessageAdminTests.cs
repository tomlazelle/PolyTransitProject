using Azure.Messaging.ServiceBus;
using PolyTransit.AzureServiceBus;
using PolyTransit.AzureServiceBus.Admin;
using PolyTransit.Messages;
using PolyTransit.Transport;

namespace PolyTransit.AzureServiceBus.Tests;

/// <summary>The mapping from a dead-lettered Service Bus message to the normalized failed-message record (docs/failed-messages-design.md), without a broker.</summary>
public class AzureFailedMessageAdminTests
{
    // The broker keeps the dead-letter reason and description as application properties with these reserved names (what ServiceBusReceivedMessage.DeadLetterReason reads).
    private static ServiceBusReceivedMessage Message(string? reason, IDictionary<string, object>? properties = null, string body = "{\"a\":1}", int deliveryCount = 0)
    {
        var all = new Dictionary<string, object>(properties ?? new Dictionary<string, object>());
        if (reason is not null) { all["DeadLetterReason"] = reason; all["DeadLetterErrorDescription"] = "described"; }
        return ServiceBusModelFactory.ServiceBusReceivedMessage(body: BinaryData.FromString(body), messageId: "broker-id", deliveryCount: deliveryCount, properties: all);
    }

    [Fact]
    public void An_invalid_message_shows_the_failing_paths_but_not_the_values_unless_the_payload_is_asked_for()
    {
        var errors = "[{\"path\":\"$.card\",\"message\":\"'4111' is not allowed\"}]";
        var props = new Dictionary<string, object>
        {
            [MessageHeaders.MessageId] = "canonical", [MessageHeaders.MessageType] = "orders.order-submitted", [MessageHeaders.ContractVersion] = "1.0", [MessageHeaders.Source] = "billing",
            [MessageHeaders.InvalidErrors] = errors, [MessageHeaders.InvalidConsumer] = "shipping", [MessageHeaders.InvalidTimestamp] = "2026-12-17T10:00:00.000Z",
            [MessageHeaders.ReplayCount] = "2", [MessageHeaders.ReplayedAt] = "2026-12-16T09:00:00Z", [MessageHeaders.ReplayedFrom] = "t/Subscriptions/shipping/$deadletterqueue",
        };
        var hidden = AzureFailedMessageAdmin.Describe(Message("invalid", props), "orders.order-submitted/Subscriptions/shipping", "x/$deadletterqueue", FailedMessageSource.DeadLetter, showPayload: false);
        Assert.Equal("canonical", hidden.MessageId);                       // the canonical id, not "broker-id"
        Assert.Equal(("orders.order-submitted", "1.0", "billing", "shipping"), (hidden.Contract, hidden.ContractVersion, hidden.SourceApplication, hidden.ConsumerApplication));
        Assert.Equal(FailureStage.Validation, hidden.FailureStage);
        Assert.Equal("invalid", hidden.NativeReason);
        Assert.Equal("described", hidden.NativeDescription);
        Assert.Equal("[{\"path\":\"$.card\"}]", hidden.Diagnostics);
        Assert.Null(hidden.Payload);
        Assert.Equal(new DateTimeOffset(2026, 12, 17, 10, 0, 0, TimeSpan.Zero), hidden.LastFailedAt);
        Assert.Null(hidden.FirstFailedAt);                                 // Service Bus gives no first-failure time
        Assert.Equal((2, "t/Subscriptions/shipping/$deadletterqueue"), (hidden.ReplayCount, hidden.ReplayedFrom));
        Assert.Equal(new DateTimeOffset(2026, 12, 16, 9, 0, 0, TimeSpan.Zero), hidden.LastReplayedAt);

        var shown = AzureFailedMessageAdmin.Describe(Message("invalid", props), "o", "n", FailedMessageSource.DeadLetter, showPayload: true);
        Assert.Equal(errors, shown.Diagnostics);
        Assert.Equal("{\"a\":1}", shown.Payload);
    }

    [Fact]
    public void A_fault_a_broker_dead_letter_and_a_transfer_dead_letter_get_their_own_stage_and_nothing_is_invented()
    {
        var fault = AzureFailedMessageAdmin.Describe(Message("fault", new Dictionary<string, object> { [MessageHeaders.ErrorConsumer] = "shipping", [MessageHeaders.RetryCount] = "2" }), "o", "n", FailedMessageSource.DeadLetter, false);
        Assert.Equal((FailureStage.ConsumerProcessing, "shipping", 3), (fault.FailureStage, fault.ConsumerApplication, fault.Attempts));   // x-retry-count 2 means the third attempt failed

        var broker = AzureFailedMessageAdmin.Describe(Message("MaxDeliveryCountExceeded", deliveryCount: 10), "o", "n", FailedMessageSource.DeadLetter, false);
        Assert.Null(broker.FailureStage);                                  // the broker's own reasons do not say where the failure was
        Assert.Equal(("MaxDeliveryCountExceeded", 10), (broker.NativeReason, broker.Attempts));
        Assert.Null(broker.ConsumerApplication);
        Assert.Null(broker.LastFailedAt);
        Assert.Equal("broker-id", broker.MessageId);                       // no x-message-id: falls back to the broker's, and that is all there is
        Assert.Equal(0, broker.ReplayCount);

        // PolyTransit's own retries explain only its own dead-letters: a broker dead-letter reports the broker's deliveries.
        var retriedThenBroker = AzureFailedMessageAdmin.Describe(Message("MaxDeliveryCountExceeded", new Dictionary<string, object> { [MessageHeaders.RetryCount] = "2" }, deliveryCount: 10), "o", "n", FailedMessageSource.DeadLetter, false);
        Assert.Equal(10, retriedThenBroker.Attempts);

        var foreign = AzureFailedMessageAdmin.Describe(Message("invalid", new Dictionary<string, object> { [MessageHeaders.InvalidErrors] = "[{\"path\":5}]" }), "o", "n", FailedMessageSource.DeadLetter, false);
        Assert.Equal("[]", foreign.Diagnostics);                           // a foreign producer's odd header is skipped, not fatal

        var transfer = AzureFailedMessageAdmin.Describe(Message(null), "o", "n", FailedMessageSource.TransferDeadLetter, false);
        Assert.Equal(FailureStage.Forwarding, transfer.FailureStage);
        Assert.Null(transfer.NativeReason);
        Assert.Null(transfer.Attempts);
    }

    [Fact]
    public void The_transport_declares_inspect_count_and_replay_but_never_purge()
    {
        var caps = new AzureServiceBusTransport(new PolyTransit.Client.Configuration.MessagingOptions { ApplicationName = "app" },
            new AzureServiceBusOptions { ConnectionString = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=v" },
            Microsoft.Extensions.Logging.Abstractions.NullLogger<AzureServiceBusTransport>.Instance).Capabilities;
        Assert.True(caps.HasFlag(TransportCapabilities.FailedMessageInspect));
        Assert.True(caps.HasFlag(TransportCapabilities.FailedMessageCount));
        Assert.True(caps.HasFlag(TransportCapabilities.FailedMessageReplay));
        Assert.False(caps.HasFlag(TransportCapabilities.FailedMessagePurge));
    }

    [Fact]
    public void An_admin_needs_a_way_to_reach_the_namespace()
    {
        Assert.Throws<ArgumentException>(() => new AzureFailedMessageAdmin(new AzureServiceBusOptions()));
    }

    [Fact]
    public void A_replay_copy_keeps_the_identity_drops_failure_state_and_records_the_replay()
    {
        var props = new Dictionary<string, object>
        {
            [MessageHeaders.MessageId] = "canonical", [MessageHeaders.CorrelationId] = "corr", [MessageHeaders.CausationId] = "cause", [MessageHeaders.TraceParent] = "00-trace", [MessageHeaders.Source] = "billing",
            [MessageHeaders.RetryCount] = "3", [MessageHeaders.RetryReason] = "boom", [MessageHeaders.RetryTimestamp] = "t", ["x-error-reason"] = "boom", ["x-invalid-errors"] = "[]",
            [AzureServiceBusNames.TargetApplicationProperty] = "someone-else", [MessageHeaders.ReplayCount] = "1",
        };
        var copy = AzureFailedMessageAdmin.BuildCopy(Message("fault", props), "shipping", "t/Subscriptions/shipping");
        Assert.NotEqual("broker-id", copy.MessageId);                                                  // fresh broker id
        Assert.Equal("canonical", copy.ApplicationProperties[MessageHeaders.MessageId]);               // canonical id kept
        Assert.Equal("cause", copy.ApplicationProperties[MessageHeaders.CausationId]);
        Assert.Equal("00-trace", copy.ApplicationProperties[MessageHeaders.TraceParent]);
        Assert.Equal("billing", copy.ApplicationProperties[MessageHeaders.Source]);
        Assert.Equal("shipping", copy.ApplicationProperties[AzureServiceBusNames.TargetApplicationProperty]);
        Assert.Equal("2", copy.ApplicationProperties[MessageHeaders.ReplayCount]);
        Assert.Equal("t/Subscriptions/shipping/$deadletterqueue", copy.ApplicationProperties[MessageHeaders.ReplayedFrom]);
        Assert.True(copy.ApplicationProperties.ContainsKey(MessageHeaders.ReplayedAt));
        Assert.DoesNotContain(copy.ApplicationProperties.Keys, k => k.StartsWith("x-retry-") || k.StartsWith("x-error-") || k.StartsWith("x-invalid-") || k.StartsWith("DeadLetter"));
        Assert.DoesNotContain(AzureServiceBusNames.TargetApplicationProperty, AzureFailedMessageAdmin.BuildCopy(Message("fault", props), null, "q").ApplicationProperties.Keys);   // a command queue belongs to one endpoint
    }

    [Fact]
    public void A_repair_copy_is_a_new_message_with_the_new_body_only_for_the_failed_application_and_no_replay_bookkeeping()
    {
        var props = new Dictionary<string, object>
        {
            [MessageHeaders.MessageId] = "canonical", [MessageHeaders.CorrelationId] = "corr", [MessageHeaders.CausationId] = "cause", [MessageHeaders.TraceParent] = "00-trace", [MessageHeaders.Source] = "billing",
            [MessageHeaders.ContractVersion] = "1.0", [MessageHeaders.RetryCount] = "3", ["x-error-reason"] = "boom", [AzureServiceBusNames.TargetApplicationProperty] = "someone-else",
            [MessageHeaders.ReplayCount] = "1", [MessageHeaders.ReplayedAt] = "2026-12-30T10:00:00.000Z", [MessageHeaders.ReplayedFrom] = "q",
        };
        var copy = AzureFailedMessageAdmin.BuildCopy(Message("fault", props), "shipping", "t/Subscriptions/shipping", new RepairSpec("new-id", "2.0", "{\"fixed\":true}"));
        Assert.Equal("{\"fixed\":true}", copy.Body.ToString());                                       // the new content
        Assert.Equal("new-id", copy.ApplicationProperties[MessageHeaders.MessageId]);                  // a new message: not the original's id
        Assert.NotEqual("canonical", copy.MessageId);
        Assert.Equal("2.0", copy.ApplicationProperties[MessageHeaders.ContractVersion]);
        Assert.Equal("shipping", copy.ApplicationProperties[AzureServiceBusNames.TargetApplicationProperty]);   // only the failed application receives it
        Assert.Equal("cause", copy.ApplicationProperties[MessageHeaders.CausationId]);                  // causation is the original's; the original id lives in the audit record
        Assert.Equal("00-trace", copy.ApplicationProperties[MessageHeaders.TraceParent]);
        Assert.Equal("corr", copy.ApplicationProperties[MessageHeaders.CorrelationId]);
        Assert.DoesNotContain(copy.ApplicationProperties.Keys, k => k is MessageHeaders.ReplayCount or MessageHeaders.ReplayedAt or MessageHeaders.ReplayedFrom || k.StartsWith("x-retry-") || k.StartsWith("x-error-"));
    }

    [Fact]
    public async Task A_repair_names_exactly_one_message_and_is_never_a_dry_run()
    {
        var admin = new AzureFailedMessageAdmin(new AzureServiceBusOptions { ConnectionString = "Endpoint=sb://x.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=s" });
        var repair = new RepairSpec("n", "1.0", "{}");
        await Assert.ThrowsAsync<ArgumentException>(() => admin.ReplayEventsAsync("c", "a", new ReplayOptions(null, 1, false, repair)));
        await Assert.ThrowsAsync<ArgumentException>(() => admin.ReplayEventsAsync("c", "a", new ReplayOptions(["a", "b"], 2, false, repair)));
        await Assert.ThrowsAsync<ArgumentException>(() => admin.ReplayEventsAsync("c", "a", new ReplayOptions(["a"], 1, true, repair)));
    }
}
