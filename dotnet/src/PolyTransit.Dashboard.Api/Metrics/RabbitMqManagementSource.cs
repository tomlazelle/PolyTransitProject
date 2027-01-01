using System.Net;
using System.Net.Http.Headers;
using System.Security.Authentication;
using System.Text;
using System.Text.Json;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Metrics;

/// <summary>
/// Queue depth and rates from the RabbitMQ management API (<c>GET /api/queues/{vhost}/{name}</c>). The identity needs the <c>monitoring</c> tag and read permission on the queues, and nothing else
/// (no configure or write permission): it is not the identity that replays. The management API gives no sample time, so a figure's time is the time it was read; one queue that cannot be read fails the whole source (never a partial list). Certificates are always validated: an untrusted one is reported as such, never skipped. A redirect is never followed (the credential would go with it).
/// </summary>
public sealed class RabbitMqManagementSource : IMetricSource, IDisposable
{
    private const int MaxResponseBytes = 1024 * 1024;
    private const int MaxQueues = 100;

    private readonly DashboardMetricSourceConfig _config;
    private readonly HttpClient _http;
    private readonly TimeProvider _clock;
    private readonly string _authorization;

    public RabbitMqManagementSource(DashboardMetricSourceConfig config, TimeProvider clock, HttpMessageHandler? handler = null)
    {
        _config = config;
        _clock = clock;
        _http = handler is null
            ? new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false, UseProxy = false }, disposeHandler: true)
            : new HttpClient(handler, disposeHandler: false);
        _http.Timeout = Timeout.InfiniteTimeSpan;   // bounded by the caller's token
        _authorization = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{config.Username}:{config.Password}"));
    }

    public string Name => _config.Name;

    public string Type => _config.Type;

    public TimeSpan FreshnessLimit => _config.FreshnessLimit;

    public string Provider => RabbitMqFailedMessageProvider.ProviderName;

    public async Task<IReadOnlyList<QueueMetric>> ReadAsync(IReadOnlyList<MetricTarget> targets, CancellationToken cancellationToken)
    {
        var results = new List<QueueMetric>();
        foreach (var target in targets.Take(MaxQueues))
        {
            if (await ReadOneAsync(target, cancellationToken) is { } metric) results.Add(metric);
        }
        return results;
    }

    private async Task<QueueMetric?> ReadOneAsync(MetricTarget target, CancellationToken ct)
    {
        var uri = new Uri(_config.BaseUrl!, $"api/queues/{Uri.EscapeDataString(_config.Vhost)}/{Uri.EscapeDataString(target.Entity)}");
        using var request = new HttpRequestMessage(HttpMethod.Get, uri);
        request.Headers.Authorization = new AuthenticationHeaderValue("Basic", _authorization);
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        try
        {
            using var response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct);
            if (response.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden) throw new MetricSourceException(MetricFailureKind.Unauthorized);
            if (response.StatusCode == HttpStatusCode.NotFound) return null;   // the queue is not there (yet): no figure, not a zero
            if (!response.IsSuccessStatusCode) throw new MetricSourceException(MetricFailureKind.Unexpected);
            var text = await ReadLimitedAsync(response, ct);
            using var document = JsonDocument.Parse(text);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object) throw new MetricSourceException(MetricFailureKind.Unexpected);
            return new QueueMetric(target.Provider, target.DestinationId, target.Entity,
                Count(root, "messages_ready"), Count(root, "messages_unacknowledged"), Rate(root), _clock.GetUtcNow());
        }
        catch (MetricSourceException) { throw; }
        catch (OperationCanceledException) { throw; }
        catch (HttpRequestException ex) when (ex.InnerException is AuthenticationException) { throw new MetricSourceException(MetricFailureKind.CertificateNotTrusted, ex); }
        catch (HttpRequestException ex) { throw new MetricSourceException(MetricFailureKind.Unreachable, ex); }
        catch (JsonException ex) { throw new MetricSourceException(MetricFailureKind.Unexpected, ex); }
    }

    private static async Task<string> ReadLimitedAsync(HttpResponseMessage response, CancellationToken ct)
    {
        await using var stream = await response.Content.ReadAsStreamAsync(ct);
        var buffer = new byte[MaxResponseBytes + 1];
        var total = 0;
        int read;
        while (total < buffer.Length && (read = await stream.ReadAsync(buffer.AsMemory(total), ct)) > 0) total += read;
        if (total > MaxResponseBytes) throw new MetricSourceException(MetricFailureKind.Unexpected);
        return Encoding.UTF8.GetString(buffer, 0, total);
    }

    private static long? Count(JsonElement root, string name) =>
        root.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out var n) && n >= 0 ? n : null;

    /// <summary>Messages published per second, as the management API's own sampled rate.</summary>
    private static double? Rate(JsonElement root) =>
        root.TryGetProperty("message_stats", out var stats) && stats.ValueKind == JsonValueKind.Object
        && stats.TryGetProperty("publish_details", out var details) && details.ValueKind == JsonValueKind.Object
        && details.TryGetProperty("rate", out var rate) && rate.ValueKind == JsonValueKind.Number && rate.TryGetDouble(out var r) && double.IsFinite(r) && r >= 0 ? r : null;

    public void Dispose() => _http.Dispose();
}
