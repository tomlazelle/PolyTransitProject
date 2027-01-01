using System.Reflection;
using System.Text;
using Amazon.CloudWatch;
using Amazon.CloudWatch.Model;
using Amazon.Runtime;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Metrics;
using RabbitMQ.Client;
using Testcontainers.RabbitMq;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>The real sources against real services: the RabbitMQ management API of a broker, and CloudWatch as LocalStack serves it.</summary>
public sealed class RabbitMqManagementLiveTests : IAsyncLifetime
{
    private readonly RabbitMqContainer _rabbit = new RabbitMqBuilder("rabbitmq:4-management-alpine").WithUsername("metrics").WithPassword("metrics-pass").WithPortBinding(15672, true).Build();

    public Task InitializeAsync() => _rabbit.StartAsync();
    public Task DisposeAsync() => _rabbit.DisposeAsync().AsTask();

    private DashboardMetricSourceConfig Config(string password = "metrics-pass") => new("live", DashboardMetricSourceConfig.RabbitMqManagement, TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(10),
        new Uri($"http://{_rabbit.Hostname}:{_rabbit.GetMappedPublicPort(15672)}/"), "metrics", password);

    [Fact]
    public async Task The_management_api_reports_the_depth_of_a_real_queue_and_a_wrong_password_is_unauthorized()
    {
        var factory = new ConnectionFactory { Uri = new Uri(_rabbit.GetConnectionString()) };
        await using (var connection = await factory.CreateConnectionAsync())
        await using (var channel = await connection.CreateChannelAsync())
        {
            await channel.QueueDeclareAsync("billing.OrderPlaced._error", durable: true, exclusive: false, autoDelete: false);
            for (var i = 0; i < 3; i++) await channel.BasicPublishAsync(string.Empty, "billing.OrderPlaced._error", Encoding.UTF8.GetBytes("{}"));
        }

        using var source = new RabbitMqManagementSource(Config(), TimeProvider.System);
        var target = new MetricTarget("rabbitmq", "orders-error", "billing.OrderPlaced._error");
        IReadOnlyList<QueueMetric> metrics = [];
        // The management statistics are sampled every few seconds.
        for (var attempt = 0; attempt < 30 && metrics.SingleOrDefault()?.Depth != 3; attempt++)
        {
            metrics = await source.ReadAsync([target], CancellationToken.None);
            if (metrics.SingleOrDefault()?.Depth != 3) await Task.Delay(1000);
        }
        var m = Assert.Single(metrics);
        Assert.Equal(3, m.Depth);
        Assert.Empty(await source.ReadAsync([target with { Entity = "no.such.queue" }], CancellationToken.None));   // a queue that is not there has no figure

        using var wrong = new RabbitMqManagementSource(Config("wrong-password"), TimeProvider.System);
        Assert.Equal(MetricFailureKind.Unauthorized, (await Assert.ThrowsAsync<MetricSourceException>(() => wrong.ReadAsync([target], CancellationToken.None))).Kind);
    }
}

/// <summary>
/// The AWS SDK's current CloudWatch client speaks a protocol (CBOR) that the LocalStack versions usable without a licence do not serve, so the real reader is tested against a stand-in for the SDK client:
/// what it asks (namespace, dimension, statistic, period) and how it reads the answer. The call itself is <c>GetMetricData</c>, documented by AWS.
/// </summary>
public sealed class CloudWatchReaderTests
{
    private class Proxy : DispatchProxy
    {
        public GetMetricDataRequest? Request;
        public Func<GetMetricDataRequest, GetMetricDataResponse> Answer = _ => new();
        public List<string> Calls = [];

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            Calls.Add(targetMethod!.Name);
            if (targetMethod.Name == nameof(IAmazonCloudWatch.GetMetricDataAsync))
            {
                Request = (GetMetricDataRequest)args![0]!;
                return Task.FromResult(Answer(Request));
            }
            if (targetMethod.Name == nameof(IDisposable.Dispose)) return null;
            throw new NotSupportedException(targetMethod.Name);   // the reader may call nothing else
        }
    }

    [Fact]
    public async Task The_reader_asks_for_sqs_depth_metrics_only_and_takes_the_newest_point_of_each()
    {
        var proxy = DispatchProxy.Create<IAmazonCloudWatch, Proxy>();
        var state = (Proxy)(object)proxy;
        var newest = DateTime.UtcNow.AddMinutes(-2);
        state.Answer = request => new GetMetricDataResponse
        {
            MetricDataResults = [.. request.MetricDataQueries.Select(q => new MetricDataResult
            {
                Id = q.Id, Timestamps = [newest, newest.AddMinutes(-1)], Values = [q.MetricStat.Metric.MetricName.EndsWith("NotVisible") ? 2 : 9, 1], StatusCode = StatusCode.Complete,
            })],
        };
        var reader = new AmazonCloudWatchReader(proxy);
        var points = await reader.LatestAsync(["pt-a__dlq"], ["ApproximateNumberOfMessagesVisible", "ApproximateNumberOfMessagesNotVisible"], TimeSpan.FromMinutes(30), CancellationToken.None);

        Assert.Equal(["GetMetricDataAsync"], state.Calls);
        Assert.All(state.Request!.MetricDataQueries, q =>
        {
            Assert.Equal("AWS/SQS", q.MetricStat.Metric.Namespace);
            Assert.Equal("QueueName", Assert.Single(q.MetricStat.Metric.Dimensions).Name);
            Assert.Equal("pt-a__dlq", q.MetricStat.Metric.Dimensions[0].Value);
            Assert.Equal("Maximum", q.MetricStat.Stat);
            Assert.Equal(60, q.MetricStat.Period);
        });
        Assert.Equal(ScanBy.TimestampDescending, state.Request.ScanBy);
        Assert.Equal([9.0, 2.0], points.OrderByDescending(p => p.Value).Select(p => p.Value));   // the newest point, not the older
        Assert.All(points, p => Assert.Equal(newest.Ticks, p.At.UtcTicks, TimeSpan.TicksPerSecond));
    }

    [Fact]
    public async Task A_series_with_no_points_gives_no_point()
    {
        var proxy = DispatchProxy.Create<IAmazonCloudWatch, Proxy>();
        ((Proxy)(object)proxy).Answer = request => new GetMetricDataResponse { MetricDataResults = [.. request.MetricDataQueries.Select(q => new MetricDataResult { Id = q.Id, Timestamps = [], Values = [] })] };
        Assert.Empty(await new AmazonCloudWatchReader(proxy).LatestAsync(["q"], ["ApproximateNumberOfMessagesVisible"], TimeSpan.FromMinutes(30), CancellationToken.None));
    }
}
