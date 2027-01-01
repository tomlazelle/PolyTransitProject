using PolyTransit.Dashboard.Api.Configuration;

namespace PolyTransit.Dashboard.Api.Metrics;

/// <summary>A failure destination a metric is wanted for: which provider it belongs to, its id, and the broker's own name for it (a RabbitMQ queue, an Azure entity, an SQS queue name).</summary>
public sealed record MetricTarget(string Provider, string DestinationId, string Entity);

/// <summary>
/// What a monitoring source reported about one queue at <see cref="AsOf"/> (the time of the data point, not of the request). A value the source does not give is null: there is no zero to show.
/// These are advisory figures from the broker's monitoring and are never added to, or compared with, the failed-message counts.
/// </summary>
public sealed record QueueMetric(string Provider, string DestinationId, string Entity, long? Depth, long? InFlight, double? RatePerSecond, DateTimeOffset AsOf);

/// <summary>Why a source gave nothing. The kind is a fixed code; the wording is fixed too, so what a broker or an identity service said never reaches a response.</summary>
public enum MetricFailureKind
{
    Timeout,
    Unreachable,
    Unauthorized,
    CertificateNotTrusted,
    Unexpected,
}

public sealed class MetricSourceException(MetricFailureKind kind, Exception? inner = null) : Exception("A metric source failed.", inner)
{
    public MetricFailureKind Kind { get; } = kind;
}

/// <summary>One configured monitoring source. It is read-only by construction: the interface has no operation that changes anything.</summary>
public interface IMetricSource
{
    string Name { get; }

    string Type { get; }

    TimeSpan FreshnessLimit { get; }

    /// <summary>The provider names (as the failed-message facade reports them) this source has figures for.</summary>
    string Provider { get; }

    Task<IReadOnlyList<QueueMetric>> ReadAsync(IReadOnlyList<MetricTarget> targets, CancellationToken cancellationToken);
}

/// <summary>Builds the source for a configured entry. Tests replace it so no monitoring service is needed.</summary>
public interface IMetricSourceFactory
{
    IMetricSource Create(DashboardMetricSourceConfig config);
}
