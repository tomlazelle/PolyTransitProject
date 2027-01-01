using Amazon.CloudWatch;
using Amazon.CloudWatch.Model;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Metrics;

/// <summary>One CloudWatch data point: the latest value of one metric of one queue.</summary>
public sealed record CloudWatchPoint(string Queue, string Metric, double Value, DateTimeOffset At);

/// <summary>The only thing the dashboard asks CloudWatch: the latest values of SQS metrics. The interface exists so the source can be tested without AWS.</summary>
public interface ICloudWatchReader
{
    Task<IReadOnlyList<CloudWatchPoint>> LatestAsync(IReadOnlyList<string> queues, IReadOnlyList<string> metrics, TimeSpan window, CancellationToken cancellationToken);
}

/// <summary>The real reader. It calls <c>cloudwatch:GetMetricData</c> and nothing else.</summary>
public sealed class AmazonCloudWatchReader(IAmazonCloudWatch client) : ICloudWatchReader, IDisposable
{
    public async Task<IReadOnlyList<CloudWatchPoint>> LatestAsync(IReadOnlyList<string> queues, IReadOnlyList<string> metrics, TimeSpan window, CancellationToken cancellationToken)
    {
        var queries = new List<MetricDataQuery>();
        var index = new Dictionary<string, (string Queue, string Metric)>(StringComparer.Ordinal);
        foreach (var queue in queues)
        {
            foreach (var metric in metrics)
            {
                var id = $"q{index.Count}";
                index[id] = (queue, metric);
                queries.Add(new MetricDataQuery
                {
                    Id = id,
                    MetricStat = new MetricStat
                    {
                        Metric = new Amazon.CloudWatch.Model.Metric { Namespace = "AWS/SQS", MetricName = metric, Dimensions = [new Dimension { Name = "QueueName", Value = queue }] },
                        Period = 60,
                        Stat = "Maximum",
                    },
                    ReturnData = true,
                });
            }
        }
        var now = DateTime.UtcNow;
        var points = new List<CloudWatchPoint>();
        foreach (var chunk in queries.Chunk(400))
        {
            var response = await client.GetMetricDataAsync(new GetMetricDataRequest
            {
                MetricDataQueries = [.. chunk], StartTime = now - window, EndTime = now, ScanBy = ScanBy.TimestampDescending, MaxDatapoints = 5000,
            }, cancellationToken);
            foreach (var result in response.MetricDataResults ?? [])
            {
                if (!index.TryGetValue(result.Id, out var named) || result.Values is not { Count: > 0 } values || result.Timestamps is not { Count: > 0 } stamps) continue;
                points.Add(new CloudWatchPoint(named.Queue, named.Metric, values[0], new DateTimeOffset(DateTime.SpecifyKind(stamps[0], DateTimeKind.Utc))));
            }
        }
        return points;
    }

    public void Dispose() => client.Dispose();
}

/// <summary>
/// Queue depth of the SQS parking queues from CloudWatch (<c>ApproximateNumberOfMessagesVisible</c> and <c>...NotVisible</c>, the latest one-minute maximum). The identity needs
/// <c>cloudwatch:GetMetricData</c> (and nothing on SQS): it cannot send, receive or delete, and it is not the identity that replays. CloudWatch publishes SQS metrics with a delay of a few minutes,
/// so each figure carries the time of its own data point.
/// </summary>
public sealed class CloudWatchSource(DashboardMetricSourceConfig config, ICloudWatchReader reader) : IMetricSource, IDisposable
{
    public void Dispose() => (reader as IDisposable)?.Dispose();

    private const int MaxQueues = 100;

    public string Name => config.Name;

    public string Type => config.Type;

    public TimeSpan FreshnessLimit => config.FreshnessLimit;

    public string Provider => AwsSnsSqsFailedMessageProvider.ProviderName;

    public async Task<IReadOnlyList<QueueMetric>> ReadAsync(IReadOnlyList<MetricTarget> targets, CancellationToken cancellationToken)
    {
        var chosen = targets.Where(t => t.Entity.Length is > 0 and <= 80).Take(MaxQueues).ToList();
        if (chosen.Count == 0) return [];
        IReadOnlyList<CloudWatchPoint> points;
        try { points = await reader.LatestAsync([.. chosen.Select(t => t.Entity).Distinct(StringComparer.Ordinal)], ["ApproximateNumberOfMessagesVisible", "ApproximateNumberOfMessagesNotVisible"], TimeSpan.FromMinutes(30), cancellationToken); }
        catch (OperationCanceledException) { throw; }
        catch (MetricSourceException) { throw; }
        catch (AmazonCloudWatchException ex) when (ex.StatusCode is System.Net.HttpStatusCode.Forbidden or System.Net.HttpStatusCode.Unauthorized || ex.ErrorCode is "AccessDenied" or "AccessDeniedException" or "InvalidClientTokenId" or "UnrecognizedClientException" or "ExpiredToken")
        { throw new MetricSourceException(MetricFailureKind.Unauthorized, ex); }
        catch (Exception ex) when (ex is Amazon.Runtime.AmazonServiceException or HttpRequestException or TimeoutException) { throw new MetricSourceException(MetricFailureKind.Unreachable, ex); }

        var results = new List<QueueMetric>();
        foreach (var target in chosen)
        {
            var visible = points.FirstOrDefault(p => p.Queue == target.Entity && p.Metric == "ApproximateNumberOfMessagesVisible");
            var inFlight = points.FirstOrDefault(p => p.Queue == target.Entity && p.Metric == "ApproximateNumberOfMessagesNotVisible");
            if (visible is null && inFlight is null) continue;   // nothing published yet: no figure, not a zero
            var at = new[] { visible?.At, inFlight?.At }.Where(a => a is not null).Min()!.Value;   // the older of the two: the figure is not newer than its oldest part
            results.Add(new QueueMetric(target.Provider, target.DestinationId, target.Entity, visible is null ? null : (long)Math.Round(visible.Value), inFlight is null ? null : (long)Math.Round(inFlight.Value), null, at));
        }
        return results;
    }
}
