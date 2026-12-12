using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Scheduling;

namespace PolyTransit.Client.Scheduling;

/// <summary>
/// Metrics for the scheduled-body store, on the meter <see cref="MeterName"/> (add it to your OpenTelemetry <c>AddMeter</c>):
/// <c>polytransit.scheduling.body_store.operations</c> (tags <c>store</c>, <c>operation</c> = write|read|delete|list, <c>outcome</c> = ok|missing|error, or incomplete for a listing that did not run to its end),
/// <c>polytransit.scheduling.body_store.duration</c> (seconds, same tags), <c>polytransit.scheduling.body_store.bytes</c> (tags <c>store</c>, <c>direction</c> = written|read)
/// and <c>polytransit.scheduling.body_store.swept</c> (bodies the sweeper removed). Body contents and keys are never recorded.
/// </summary>
public static class ScheduledBodyStoreTelemetry
{
    public const string MeterName = "PolyTransit.Scheduling";
    internal static readonly Meter Meter = new(MeterName);
    internal static readonly Counter<long> Operations = Meter.CreateCounter<long>("polytransit.scheduling.body_store.operations", description: "Body store operations by outcome.");
    internal static readonly Histogram<double> Duration = Meter.CreateHistogram<double>("polytransit.scheduling.body_store.duration", "s", "Body store operation duration.");
    internal static readonly Counter<long> Bytes = Meter.CreateCounter<long>("polytransit.scheduling.body_store.bytes", "By", "Body bytes written to and read from the store.");
    internal static readonly Counter<long> Swept = Meter.CreateCounter<long>("polytransit.scheduling.body_store.swept", description: "Stored bodies removed by the sweeper.");
}

/// <summary>Wraps a body store to record metrics. Behaviour is unchanged.</summary>
internal sealed class MeteredBodyStore(IScheduledBodyStore inner) : IScheduledBodyStore, IDisposable, IAsyncDisposable
{
    /// <summary>The wrapped store, for the readiness probe, which must not show up as traffic.</summary>
    public IScheduledBodyStore Inner => inner;

    public string Type => inner.Type;

    public Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken cancellationToken) =>
        Measure("write", async () =>
        {
            await inner.WriteAsync(key, body, cancellationToken);
            ScheduledBodyStoreTelemetry.Bytes.Add(body.Length, new KeyValuePair<string, object?>("store", Type), new KeyValuePair<string, object?>("direction", "written"));
            return "ok";
        });

    public async Task<byte[]?> ReadAsync(string key, CancellationToken cancellationToken)
    {
        byte[]? result = null;
        await Measure("read", async () =>
        {
            result = await inner.ReadAsync(key, cancellationToken);
            if (result is not null) ScheduledBodyStoreTelemetry.Bytes.Add(result.Length, new KeyValuePair<string, object?>("store", Type), new KeyValuePair<string, object?>("direction", "read"));
            return result is null ? "missing" : "ok";
        });
        return result;
    }

    public Task DeleteAsync(string key, CancellationToken cancellationToken) =>
        Measure("delete", async () => { await inner.DeleteAsync(key, cancellationToken); return "ok"; });

    public async IAsyncEnumerable<StoredBodyInfo> ListAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        var completed = false;
        try
        {
            await foreach (var item in inner.ListAsync(cancellationToken)) yield return item;
            completed = true;
        }
        finally
        {
            Record("list", completed ? "ok" : "incomplete", started);   // failed, cancelled or abandoned before the end
        }
    }

    private async Task Measure(string operation, Func<Task<string>> action)
    {
        var started = Stopwatch.GetTimestamp();
        var outcome = "error";
        try { outcome = await action(); }
        finally { Record(operation, outcome, started); }
    }

    private void Record(string operation, string outcome, long started)
    {
        var tags = new TagList { { "store", Type }, { "operation", operation }, { "outcome", outcome } };
        ScheduledBodyStoreTelemetry.Operations.Add(1, tags);
        ScheduledBodyStoreTelemetry.Duration.Record(Stopwatch.GetElapsedTime(started).TotalSeconds, tags);
    }

    public void Dispose() => (inner as IDisposable)?.Dispose();

    public ValueTask DisposeAsync()
    {
        if (inner is IAsyncDisposable async) return async.DisposeAsync();
        (inner as IDisposable)?.Dispose();
        return ValueTask.CompletedTask;
    }
}

/// <summary>
/// Readiness of the body store: writes, reads back and deletes a small probe body. Unhealthy when any step fails, takes longer than <see cref="Timeout"/>, or the
/// bytes do not match. The result is cached for <see cref="CacheDuration"/> so frequent probes do not become frequent (billable) storage calls, and the probe
/// is not counted in the store metrics.
/// </summary>
public sealed class ScheduledBodyStoreHealthCheck(IScheduledBodyStore store, TimeProvider? timeProvider = null) : IHealthCheck
{
    private readonly IScheduledBodyStore _store = store is MeteredBodyStore metered ? metered.Inner : store;
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private HealthCheckResult _last;
    private DateTimeOffset _validUntil;

    /// <summary>How long a result is reused. Default 30 seconds; zero checks on every call.</summary>
    public TimeSpan CacheDuration { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>How long the probe may take before the store counts as unavailable. Default 10 seconds.</summary>
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(10);

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            if (_time.GetUtcNow() < _validUntil) return _last;
            _last = await ProbeAsync(cancellationToken);
            _validUntil = _time.GetUtcNow() + CacheDuration;
            return _last;
        }
        finally { _gate.Release(); }
    }

    private async Task<HealthCheckResult> ProbeAsync(CancellationToken cancellationToken)
    {
        var key = "healthcheck-" + Guid.NewGuid().ToString("N");   // not a schedule key, so the sweeper never touches it
        var probe = new byte[] { 0x50, 0x54 };
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(Timeout);
        try
        {
            await _store.WriteAsync(key, probe, limit.Token);
            var read = await _store.ReadAsync(key, limit.Token);
            if (read is null || !read.AsSpan().SequenceEqual(probe)) return HealthCheckResult.Unhealthy($"The '{_store.Type}' body store did not return what was written.");
            return HealthCheckResult.Healthy($"The '{_store.Type}' body store accepts writes and reads.");
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch (OperationCanceledException ex) { return HealthCheckResult.Unhealthy($"The '{_store.Type}' body store did not answer within {Timeout.TotalSeconds:0} seconds.", ex); }
        catch (Exception ex) { return HealthCheckResult.Unhealthy($"The '{_store.Type}' body store failed: {ex.GetType().Name}.", ex); }
        finally
        {
            try { await _store.DeleteAsync(key, CancellationToken.None); } catch (Exception) { /* a leftover probe is harmless */ }
        }
    }
}

public static class ScheduledBodyStoreHealthChecksExtensions
{
    /// <summary>Adds the body store readiness check (requires <c>AddScheduledBodyStore</c> or a store-specific <c>Add…BodyStore</c> in the same process).</summary>
    public static IHealthChecksBuilder AddScheduledBodyStoreCheck(this IHealthChecksBuilder builder, string name = "scheduled-body-store", HealthStatus? failureStatus = null, IEnumerable<string>? tags = null)
    {
        builder.Services.TryAddSingleton(sp => new ScheduledBodyStoreHealthCheck(sp.GetRequiredService<IScheduledBodyStore>(), sp.GetService<TimeProvider>()));
        return builder.AddScheduledBodyStoreRegistration(name, failureStatus, tags);
    }

    private static IHealthChecksBuilder AddScheduledBodyStoreRegistration(this IHealthChecksBuilder builder, string name, HealthStatus? failureStatus, IEnumerable<string>? tags) =>
        builder.Add(new HealthCheckRegistration(name, sp => sp.GetRequiredService<ScheduledBodyStoreHealthCheck>(), failureStatus, tags));   // one instance, so its cache is shared
}
