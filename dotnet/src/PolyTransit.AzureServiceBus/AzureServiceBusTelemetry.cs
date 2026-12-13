using System.Diagnostics.Metrics;

namespace PolyTransit.AzureServiceBus;

/// <summary>Metrics of the Azure Service Bus transport (meter <c>PolyTransit.AzureServiceBus</c>).</summary>
public static class AzureServiceBusTelemetry
{
    public const string MeterName = "PolyTransit.AzureServiceBus";

    private static readonly Meter Meter = new(MeterName);

    /// <summary>Messages the broker accepted. Tag: topic.</summary>
    public static readonly Counter<long> Published = Meter.CreateCounter<long>("polytransit.asb.published");

    /// <summary>Publishes that did not end in acceptance. Tags: topic, outcome (not_sent, rejected, unknown).</summary>
    public static readonly Counter<long> PublishFailed = Meter.CreateCounter<long>("polytransit.asb.publish_failed");

    /// <summary>Deliveries settled. Tags: subscription, disposition.</summary>
    public static readonly Counter<long> Settled = Meter.CreateCounter<long>("polytransit.asb.settled");

    /// <summary>Deliveries given back to the broker unsettled (shutdown, infrastructure failure, lost lock). Tag: subscription.</summary>
    public static readonly Counter<long> Abandoned = Meter.CreateCounter<long>("polytransit.asb.abandoned");

    /// <summary>Deliveries whose lock was lost while the handler ran (the message will be delivered again). Tag: subscription.</summary>
    public static readonly Counter<long> LockLost = Meter.CreateCounter<long>("polytransit.asb.lock_lost");
}
