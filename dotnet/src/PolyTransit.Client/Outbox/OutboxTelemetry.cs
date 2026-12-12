using System.Diagnostics.Metrics;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Client.Runtime;

namespace PolyTransit.Client.Outbox;

/// <summary>Metrics of the outbox dispatcher on the <c>PolyTransit.Outbox</c> meter, tagged with the outbox scope (docs/outbox.md).</summary>
public static class OutboxTelemetry
{
    public const string MeterName = "PolyTransit.Outbox";

    private static readonly Meter Meter = new(MeterName);

    /// <summary>Messages the broker confirmed (counted once per confirm; a redelivery after a lost mark-sent counts again).</summary>
    public static readonly Counter<long> Published = Meter.CreateCounter<long>("polytransit.outbox.published", "{message}", "Messages published and confirmed by the broker");

    /// <summary>Publish attempts that failed and were scheduled for a retry.</summary>
    public static readonly Counter<long> Retried = Meter.CreateCounter<long>("polytransit.outbox.retried", "{message}", "Failed publish attempts scheduled for retry");

    /// <summary>Messages that became poison (kept, blocking their ordering key, waiting for an operator).</summary>
    public static readonly Counter<long> Poisoned = Meter.CreateCounter<long>("polytransit.outbox.poisoned", "{message}", "Messages that became poison");

    /// <summary>Results that could not be recorded because the lease had expired and another dispatcher holds the row.</summary>
    public static readonly Counter<long> ClaimsLost = Meter.CreateCounter<long>("polytransit.outbox.claims_lost", "{message}", "Results recorded after the claim was lost");

    /// <summary>Dispatch rounds that failed because the outbox storage was unavailable.</summary>
    public static readonly Counter<long> RoundErrors = Meter.CreateCounter<long>("polytransit.outbox.round_errors", "{round}", "Dispatch rounds that failed on the storage");
}

/// <summary>What the dispatcher loop last did, for the health check. Thread-safe.</summary>
public sealed class OutboxDispatcherStatus(TimeProvider? timeProvider = null)
{
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private long _lastRoundTicks;
    private int _lastRoundFailed;
    private string? _lastError;

    internal void RoundSucceeded()
    {
        Volatile.Write(ref _lastRoundTicks, _time.GetUtcNow().UtcTicks);
        Volatile.Write(ref _lastRoundFailed, 0);
    }

    /// <summary>The loop is alive but had nothing to do (messaging not ready): refresh the time without touching the last result.</summary>
    internal void Touch() => Volatile.Write(ref _lastRoundTicks, _time.GetUtcNow().UtcTicks);

    internal void RoundFailed(Exception ex)
    {
        Volatile.Write(ref _lastRoundTicks, _time.GetUtcNow().UtcTicks);
        _lastError = ex.Message;
        Volatile.Write(ref _lastRoundFailed, 1);
    }

    public DateTimeOffset? LastRoundAt => Volatile.Read(ref _lastRoundTicks) is var t and not 0 ? new DateTimeOffset(t, TimeSpan.Zero) : null;

    public bool LastRoundFailed => Volatile.Read(ref _lastRoundFailed) == 1;

    public string? LastError => _lastError;

    internal DateTimeOffset Now => _time.GetUtcNow();
}

/// <summary>
/// Readiness of the outbox dispatcher: unhealthy when its last round could not reach the storage, or when no round has finished for a long time while the
/// runtime is ready (the loop is stuck). Healthy before the first round, so a starting worker is not restarted. Add with <c>AddOutboxDispatcherCheck()</c>.
/// </summary>
public sealed class OutboxDispatcherHealthCheck(OutboxDispatcherStatus status, MessagingRuntime runtime, OutboxOptions options) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        if (status.LastRoundFailed) return Task.FromResult(HealthCheckResult.Unhealthy($"The last dispatch round failed: {status.LastError}"));
        var stale = TimeSpan.FromSeconds(Math.Max(30, (options.PollInterval + options.Lease).TotalSeconds * 2));
        if (runtime.State == MessagingRuntimeState.Ready && status.LastRoundAt is { } last && status.Now - last > stale)
            return Task.FromResult(HealthCheckResult.Unhealthy($"No dispatch round has finished for {status.Now - last:g} (limit {stale:g})."));
        return Task.FromResult(HealthCheckResult.Healthy());
    }
}

public static class OutboxHealthCheckExtensions
{
    /// <summary>Adds the outbox dispatcher check (a dispatching mode must be configured, or resolving it fails).</summary>
    public static IHealthChecksBuilder AddOutboxDispatcherCheck(this IHealthChecksBuilder builder, string name = "outbox-dispatcher", HealthStatus? failureStatus = null, IEnumerable<string>? tags = null) =>
        builder.AddCheck<OutboxDispatcherHealthCheck>(name, failureStatus, tags ?? []);
}
