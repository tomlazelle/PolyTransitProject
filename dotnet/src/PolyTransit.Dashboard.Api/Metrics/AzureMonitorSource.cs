using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Azure.Core;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Metrics;

/// <summary>
/// Dead-letter queue depth of Service Bus entities from Azure Monitor (<c>DeadletteredMessages</c> of the namespace, one figure per queue or subscription). The identity needs the built-in
/// <b>Monitoring Reader</b> role on the namespace (read of metrics only: no data-plane role, so it cannot send, receive or delete), and is not the identity that replays.
/// Azure Monitor metrics lag by about a minute, so the figure is the latest one-minute data point and is shown with its own time. A transfer dead-letter queue has no separate metric and gets no figure.
/// </summary>
public sealed partial class AzureMonitorSource : IMetricSource, IDisposable
{
    private const int MaxResponseBytes = 1024 * 1024;
    private const int MaxEntities = 50;

    private readonly DashboardMetricSourceConfig _config;
    private readonly TokenCredential _credential;
    private readonly HttpClient _http;
    private readonly TimeProvider _clock;

    public AzureMonitorSource(DashboardMetricSourceConfig config, TokenCredential credential, TimeProvider clock, HttpMessageHandler? handler = null)
    {
        _config = config;
        _credential = credential;
        _clock = clock;
        _http = handler is null
            ? new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false }, disposeHandler: true)
            : new HttpClient(handler, disposeHandler: false);
        _http.Timeout = Timeout.InfiniteTimeSpan;
    }

    public string Name => _config.Name;

    public string Type => _config.Type;

    public TimeSpan FreshnessLimit => _config.FreshnessLimit;

    public string Provider => AzureServiceBusFailedMessageProvider.ProviderName;

    [GeneratedRegex(@"^[A-Za-z0-9][A-Za-z0-9._\-/|]{0,259}$")]
    private static partial Regex SafeName();

    /// <summary>
    /// The value of Azure Monitor's <c>EntityName</c> dimension for a dead-letter address: <c>topic|subscription</c> for an event subscription (the subscription name alone would add up every topic an application subscribes to),
    /// and the queue's own name for a command queue or a plain queue. Null for anything it has no metric for (a transfer dead-letter queue).
    /// </summary>
    public static string? EntityNameOf(string nativeAddress)
    {
        const string suffix = "/$deadletterqueue";
        if (!nativeAddress.EndsWith(suffix, StringComparison.Ordinal) || nativeAddress.Contains("/$Transfer/", StringComparison.Ordinal)) return null;
        var entity = nativeAddress[..^suffix.Length];
        var parts = entity.Split('/');
        var name = parts.Length == 3 && parts[1] == "Subscriptions" ? $"{parts[0]}|{parts[2]}" : parts.Length is 1 or 2 && parts[^1] != "Subscriptions" ? entity : null;
        return name is not null && SafeName().IsMatch(name) ? name : null;
    }

    public async Task<IReadOnlyList<QueueMetric>> ReadAsync(IReadOnlyList<MetricTarget> targets, CancellationToken cancellationToken)
    {
        var token = await TokenAsync(cancellationToken);
        var results = new List<QueueMetric>();
        foreach (var (target, entity) in targets.Select(t => (Target: t, Entity: EntityNameOf(t.Entity))).Where(x => x.Entity is not null).Take(MaxEntities))
        {
            if (await ReadOneAsync(target, entity!, token, cancellationToken) is { } metric) results.Add(metric);
        }
        return results;
    }

    private async Task<string> TokenAsync(CancellationToken ct)
    {
        try { return (await _credential.GetTokenAsync(new TokenRequestContext([$"{_config.BaseUrl!.GetLeftPart(UriPartial.Authority)}/.default"]), ct)).Token; }   // the audience follows the cloud the address is in
        catch (OperationCanceledException) { throw; }
        catch (Exception ex) { throw new MetricSourceException(MetricFailureKind.Unauthorized, ex); }   // whatever the identity service said is not shown
    }

    private async Task<QueueMetric?> ReadOneAsync(MetricTarget target, string entity, string token, CancellationToken ct)
    {
        var now = _clock.GetUtcNow();
        var timespan = $"{(now - TimeSpan.FromMinutes(15)).UtcDateTime:yyyy-MM-ddTHH:mm:ssZ}/{now.UtcDateTime:yyyy-MM-ddTHH:mm:ssZ}";
        var filter = Uri.EscapeDataString($"EntityName eq '{entity}'");
        var uri = new Uri(_config.BaseUrl!, $"{_config.ResourceId!.TrimStart('/')}/providers/microsoft.insights/metrics?api-version=2023-10-01&metricnames=DeadletteredMessages&aggregation=Average&interval=PT1M&timespan={Uri.EscapeDataString(timespan)}&$filter={filter}");
        using var request = new HttpRequestMessage(HttpMethod.Get, uri);
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        try
        {
            using var response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
            if (response.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden) throw new MetricSourceException(MetricFailureKind.Unauthorized);
            if (!response.IsSuccessStatusCode) throw new MetricSourceException(MetricFailureKind.Unexpected);
            await using var stream = await response.Content.ReadAsStreamAsync(ct);
            var buffer = new byte[MaxResponseBytes + 1];
            var total = 0;
            int read;
            while (total < buffer.Length && (read = await stream.ReadAsync(buffer.AsMemory(total), ct)) > 0) total += read;
            if (total > MaxResponseBytes) throw new MetricSourceException(MetricFailureKind.Unexpected);
            using var document = JsonDocument.Parse(Encoding.UTF8.GetString(buffer, 0, total));
            return Latest(document.RootElement, target);
        }
        catch (MetricSourceException) { throw; }
        catch (OperationCanceledException) { throw; }
        catch (HttpRequestException ex) when (ex.InnerException is System.Security.Authentication.AuthenticationException) { throw new MetricSourceException(MetricFailureKind.CertificateNotTrusted, ex); }
        catch (HttpRequestException ex) { throw new MetricSourceException(MetricFailureKind.Unreachable, ex); }
        catch (JsonException ex) { throw new MetricSourceException(MetricFailureKind.Unexpected, ex); }
    }

    /// <summary>The latest data point that has a value. A window with no value at all gives no figure (never a zero).</summary>
    private static QueueMetric? Latest(JsonElement root, MetricTarget target)
    {
        if (root.ValueKind != JsonValueKind.Object || !root.TryGetProperty("value", out var metrics) || metrics.ValueKind != JsonValueKind.Array) throw new MetricSourceException(MetricFailureKind.Unexpected);
        DateTimeOffset? at = null;
        double? value = null;
        foreach (var metric in metrics.EnumerateArray())
        {
            if (!metric.TryGetProperty("timeseries", out var series) || series.ValueKind != JsonValueKind.Array) continue;
            foreach (var one in series.EnumerateArray())
            {
                if (!one.TryGetProperty("data", out var data) || data.ValueKind != JsonValueKind.Array) continue;
                foreach (var point in data.EnumerateArray())
                {
                    if (!point.TryGetProperty("average", out var avg) || avg.ValueKind != JsonValueKind.Number || !avg.TryGetDouble(out var v) || v < 0 || !double.IsFinite(v)) continue;
                    if (!point.TryGetProperty("timeStamp", out var ts) || ts.ValueKind != JsonValueKind.String
                        || !DateTimeOffset.TryParse(ts.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out var when)) continue;
                    if (at is null || when > at) { at = when; value = v; }
                }
            }
        }
        return at is null ? null : new QueueMetric(target.Provider, target.DestinationId, target.Entity, (long)Math.Round(value!.Value), null, null, at.Value);
    }

    public void Dispose()
    {
        _http.Dispose();
        (_credential as IDisposable)?.Dispose();
    }
}
