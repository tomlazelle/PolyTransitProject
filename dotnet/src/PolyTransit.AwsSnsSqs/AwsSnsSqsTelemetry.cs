using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace PolyTransit.AwsSnsSqs;

/// <summary>Metrics of the AWS SNS/SQS transport (meter <c>PolyTransit.AwsSnsSqs</c>).</summary>
public static class AwsSnsSqsTelemetry
{
    public const string MeterName = "PolyTransit.AwsSnsSqs";

    private static readonly Meter Meter = new(MeterName);

    /// <summary>Messages SNS accepted. Tag: topic.</summary>
    public static readonly Counter<long> Published = Meter.CreateCounter<long>("polytransit.aws.published");

    /// <summary>Publishes that did not end in acceptance. Tags: topic, outcome (not_sent, rejected, unknown).</summary>
    public static readonly Counter<long> PublishFailed = Meter.CreateCounter<long>("polytransit.aws.publish_failed");

    /// <summary>Deliveries settled. Tags: queue, disposition.</summary>
    public static readonly Counter<long> Settled = Meter.CreateCounter<long>("polytransit.aws.settled");

    /// <summary>Deliveries given back unsettled (shutdown, infrastructure failure). Tag: queue.</summary>
    public static readonly Counter<long> Abandoned = Meter.CreateCounter<long>("polytransit.aws.abandoned");

    /// <summary>Extensions of a delivery's visibility timeout while its handler ran. Tag: queue.</summary>
    public static readonly Counter<long> VisibilityExtended = Meter.CreateCounter<long>("polytransit.aws.visibility_extended");

    /// <summary>Messages that did not carry PolyTransit's headers and were parked instead of handled. Tag: queue.</summary>
    public static readonly Counter<long> Unrecognized = Meter.CreateCounter<long>("polytransit.aws.unrecognized");

    private static readonly ConcurrentDictionary<string, long> ParkingDepths = new();

    /// <summary>
    /// Messages waiting in each consumed queue's parking queue (the last value polled, see <see cref="AwsSnsSqsOptions.ParkingDepthInterval"/>). Alert on any value above zero: it is a message nobody handled.
    /// Tag: queue.
    /// </summary>
    public static readonly ObservableGauge<long> ParkingQueueDepth = Meter.CreateObservableGauge("polytransit.aws.parking_depth",
        () => ParkingDepths.Select(d => new Measurement<long>(d.Value, new KeyValuePair<string, object?>("queue", d.Key))));

    internal static void SetParkingDepth(string queue, long depth) => ParkingDepths[queue] = depth;

    internal static void ClearParkingDepth(string queue) => ParkingDepths.TryRemove(queue, out _);

    /// <summary>The last polled depth of <paramref name="queue"/>'s parking queue, or null when it is not being monitored.</summary>
    public static long? ParkingDepth(string queue) => ParkingDepths.TryGetValue(queue, out var depth) ? depth : null;
}
