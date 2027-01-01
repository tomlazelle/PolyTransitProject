using Amazon.CloudWatch;
using Azure.Identity;
using PolyTransit.Dashboard.Api.Audit;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Endpoints;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Api.Security;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Metrics;

/// <summary>The real factory: each source gets its own read-only identity from its own configuration.</summary>
public sealed class MetricSourceFactory(TimeProvider clock) : IMetricSourceFactory
{
    public IMetricSource Create(DashboardMetricSourceConfig config) => config.Type switch
    {
        DashboardMetricSourceConfig.RabbitMqManagement => new RabbitMqManagementSource(config, clock),
        DashboardMetricSourceConfig.AzureMonitor => new AzureMonitorSource(config, new DefaultAzureCredential(), clock),
        DashboardMetricSourceConfig.CloudWatch => new CloudWatchSource(config, new AmazonCloudWatchReader(new AmazonCloudWatchClient(
            new AmazonCloudWatchConfig { RegionEndpoint = config.Region is { Length: > 0 } r ? Amazon.RegionEndpoint.GetBySystemName(r) : null, ServiceURL = config.ServiceUrl, Timeout = config.Timeout, MaxErrorRetry = 1 }))),
        _ => throw new InvalidOperationException("Unknown metric source type."),
    };
}

/// <summary>Stands in for a source that could not be created (for example a malformed region): it reports itself unavailable every time.</summary>
internal sealed class BrokenSource(DashboardMetricSourceConfig config) : IMetricSource
{
    public string Name => config.Name;

    public string Type => config.Type;

    public TimeSpan FreshnessLimit => config.FreshnessLimit;

    public string Provider => config.Type switch
    {
        DashboardMetricSourceConfig.RabbitMqManagement => RabbitMqFailedMessageProvider.ProviderName,
        DashboardMetricSourceConfig.AzureMonitor => AzureServiceBusFailedMessageProvider.ProviderName,
        _ => AwsSnsSqsFailedMessageProvider.ProviderName,
    };

    public Task<IReadOnlyList<QueueMetric>> ReadAsync(IReadOnlyList<MetricTarget> targets, CancellationToken cancellationToken) => throw new MetricSourceException(MetricFailureKind.Unexpected);
}

/// <summary>One queue figure as it is served. <see cref="Stale"/> says it is older than its source's freshness limit.</summary>
public sealed record MetricView(string Provider, string Destination, string Entity, long? Depth, long? InFlight, double? RatePerSecond, DateTimeOffset AsOf, bool Stale);

public sealed record MetricSourceError(string Kind, string Message);

/// <summary><c>Status</c> is <c>ok</c> or <c>unavailable</c>; a source that is not configured does not appear at all.</summary>
public sealed record MetricSourceView(string Name, string Type, string Status, int FreshnessLimitSeconds, DateTimeOffset? AsOf, MetricSourceError? Error, IReadOnlyList<MetricView> Metrics);

public sealed record EnvironmentMetrics(string Environment, DateTimeOffset GeneratedAt, IReadOnlyList<MetricSourceView> Sources);

/// <summary>
/// Queue metrics from the optional monitoring sources of an environment (US-015). The answer is shared for a short time so many readers do not multiply calls to a monitoring service, each source is bounded by
/// its own timeout and contained (one that fails shows as unavailable and touches nothing else), and the service never reads or changes a failed message. Metrics are advisory: no action waits for them or is gated by them.
/// </summary>
public sealed class MetricsService(DashboardOptions options, IMetricSourceFactory factory, TimeProvider clock, ILogger<MetricsService> log) : IDisposable
{
    private static readonly TimeSpan KeepFor = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan RefreshAfter = TimeSpan.FromSeconds(10);

    private readonly object _gate = new();
    private readonly Dictionary<string, (DateTimeOffset At, Task<EnvironmentMetrics> Result)> _cache = new(StringComparer.Ordinal);
    private readonly Dictionary<string, IReadOnlyList<IMetricSource>> _sources = new(StringComparer.Ordinal);

    public Task<EnvironmentMetrics> GetAsync(EnvironmentEntry environment, bool refresh = false)
    {
        lock (_gate)
        {
            var now = clock.GetUtcNow();
            if (_cache.TryGetValue(environment.Name, out var hit) && (!hit.Result.IsCompleted || (now - hit.At < (refresh ? RefreshAfter : KeepFor) && !hit.Result.IsFaulted))) return hit.Result;
            var sources = SourcesOf(environment.Name);
            var result = Task.Run(() => BuildAsync(environment, sources));
            _cache[environment.Name] = (now, result);
            return result;
        }
    }

    private IReadOnlyList<IMetricSource> SourcesOf(string environment)
    {
        if (_sources.TryGetValue(environment, out var existing)) return existing;
        var configured = options.Environments.FirstOrDefault(e => e.Name == environment)?.Metrics ?? [];
        var built = new List<IMetricSource>();
        foreach (var config in configured)
        {
            try { built.Add(factory.Create(config)); }
            catch (Exception ex)
            {
                // A source that cannot be built is still a configured source: it shows as unavailable instead of disappearing into "not configured".
                log.LogWarning("Metrics: source {Source} of {Environment} could not be created ({Type}).", config.Name, environment, ex.GetType().Name);
                built.Add(new BrokenSource(config));
            }
        }
        _sources[environment] = built;
        return built;
    }

    private async Task<EnvironmentMetrics> BuildAsync(EnvironmentEntry environment, IReadOnlyList<IMetricSource> sources)
    {
        if (sources.Count == 0) return new EnvironmentMetrics(environment.Name, clock.GetUtcNow(), []);
        var targets = await TargetsAsync(environment);
        var views = await Task.WhenAll(sources.Select(s => ReadAsync(environment.Name, s, targets.Where(t => t.Provider == s.Provider).ToList())));
        return new EnvironmentMetrics(environment.Name, clock.GetUtcNow(), views);
    }

    /// <summary>The failure destinations of the environment, from configuration: no broker is asked.</summary>
    private static async Task<IReadOnlyList<MetricTarget>> TargetsAsync(EnvironmentEntry environment)
    {
        var scope = new FailedMessageScope(environment.Name);
        var targets = new List<MetricTarget>();
        foreach (var provider in environment.Providers)
        {
            try
            {
                await Task.Run(() =>
                {
                    string? next = null;
                    do
                    {
                        var page = provider.ListDestinations(scope, pageSize: 200, continuation: next);
                        targets.AddRange(page.Items.Select(d => new MetricTarget(provider.Provider, d.Destination.Id, d.NativeAddress)));
                        next = page.Continuation;
                    } while (next is not null);
                });
            }
            catch (Exception) { /* a provider that cannot list its destinations has nothing to measure; the Overview says why */ }
        }
        return targets;
    }

    private async Task<MetricSourceView> ReadAsync(string environment, IMetricSource source, IReadOnlyList<MetricTarget> targets)
    {
        var limit = (int)source.FreshnessLimit.TotalSeconds;
        var timeout = options.Environments.First(e => e.Name == environment).Metrics?.FirstOrDefault(m => m.Name == source.Name)?.Timeout ?? TimeSpan.FromSeconds(10);
        using var cts = new CancellationTokenSource(timeout, clock);
        try
        {
            var metrics = await source.ReadAsync(targets, cts.Token).WaitAsync(timeout, clock, CancellationToken.None);
            var now = clock.GetUtcNow();
            var views = metrics.Select(m => new MetricView(m.Provider, m.DestinationId, m.Entity, m.Depth, m.InFlight, m.RatePerSecond, m.AsOf, now - m.AsOf > source.FreshnessLimit)).ToList();
            return new MetricSourceView(source.Name, source.Type, "ok", limit, views.Count == 0 ? null : views.Min(v => v.AsOf), null, views);
        }
        catch (Exception ex) when (ex is TimeoutException or OperationCanceledException)
        {
            log.LogWarning("Metrics: {Source} in {Environment} did not answer within {Seconds}s.", source.Name, environment, timeout.TotalSeconds);
            return Unavailable(source, limit, MetricFailureKind.Timeout);
        }
        catch (Exception ex)
        {
            // Only the type is logged: what a monitoring service says can quote an address or an identity.
            log.LogWarning("Metrics: {Source} in {Environment} failed ({Type}).", source.Name, environment, (ex as MetricSourceException)?.Kind.ToString() ?? ex.GetType().Name);
            return Unavailable(source, limit, ex is MetricSourceException m ? m.Kind : MetricFailureKind.Unexpected);
        }
    }

    private static MetricSourceView Unavailable(IMetricSource source, int limit, MetricFailureKind kind) =>
        new(source.Name, source.Type, "unavailable", limit, null, new MetricSourceError(kind.ToString().ToLowerInvariant(), kind switch
        {
            MetricFailureKind.Timeout => "The metric source did not answer in time.",
            MetricFailureKind.Unauthorized => "The metric source refused the dashboard's read-only identity.",
            MetricFailureKind.CertificateNotTrusted => "The metric source's certificate is not trusted. Validation is never turned off: fix the certificate or the trust store.",
            MetricFailureKind.Unreachable => "The metric source could not be reached.",
            _ => "The metric source gave an answer the dashboard does not understand.",
        }), []);

    public void Dispose()
    {
        foreach (var s in _sources.Values.SelectMany(x => x)) (s as IDisposable)?.Dispose();
    }
}

/// <summary>GET the metrics of an environment. Reading is enough (the policy that lets a person see the failed messages): the figures reveal no message.</summary>
public sealed class MetricsEndpoints : IDashboardEndpointModule
{
    public static void AddServices(IServiceCollection services)
    {
        services.AddSingleton<IMetricSourceFactory>(sp => new MetricSourceFactory(sp.GetRequiredService<TimeProvider>()));
        services.AddSingleton(sp => new MetricsService(sp.GetRequiredService<DashboardOptions>(), sp.GetRequiredService<IMetricSourceFactory>(), sp.GetRequiredService<TimeProvider>(), sp.GetRequiredService<ILogger<MetricsService>>()));
        services.AddSingleton<IDashboardEndpointModule, MetricsEndpoints>();
    }

    public void Map(IEndpointRouteBuilder app) =>
        app.MapGet("/api/environments/{environment}/metrics", async (string environment, bool? refresh, HttpContext context, EnvironmentCatalog catalog, MetricsService metrics) =>
        {
            var entry = System.Text.RegularExpressions.Regex.IsMatch(environment, "^[a-z0-9][a-z0-9-]{0,62}$") ? catalog.Find(environment, SessionIdentity.RolesOf(context.User)) : null;
            return entry is null ? Results.NotFound() : Results.Ok(await metrics.GetAsync(entry, refresh ?? false));
        }).RequireAuthorization(DashboardPolicies.Read);
}
