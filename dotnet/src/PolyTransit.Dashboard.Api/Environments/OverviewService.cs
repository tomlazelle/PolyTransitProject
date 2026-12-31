using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Environments;

/// <summary>How a stage of one provider is doing. <c>Unsupported</c> and <c>NotConfigured</c> are never a zero: there is no number to show.</summary>
public enum StageStatus
{
    Ok,
    Unsupported,
    NotConfigured,
    Error,
}

/// <summary>Whether the provider answered: <c>Unknown</c> when nothing could be asked of it (every stage unsupported or not configured).</summary>
public enum ProviderHealth
{
    Ok,
    Degraded,
    Unavailable,
    Unknown,
}

/// <summary>The sum over a stage's destinations. <see cref="Quality"/> is the weakest of them and <see cref="SampledAt"/> the oldest, so the figure never claims more than its parts do.</summary>
public sealed record StageCount(long Value, CountQuality Quality, string Method, DateTimeOffset SampledAt);

/// <summary>A fixed code and fixed text. Never a broker's own words, which can quote an address or a credential.</summary>
public sealed record StageError(string Kind, string Message);

public sealed record StageOverview(FailureSource Source, StageStatus Status, int DestinationCount, StageCount? Failed, string? Reason, StageError? Error);

public sealed record ProviderOverview(string Provider, ProviderHealth Health, IReadOnlyList<StageOverview> Stages);

public sealed record EnvironmentOverview(string Environment, DateTimeOffset GeneratedAt, IReadOnlyList<ProviderOverview> Providers);

/// <summary>
/// Counts failed messages per environment, provider and failure stage for the Overview (US-010). It reuses the facade's count and capabilities and adds no broker logic.
/// The result of one environment is kept for a short time and shared by every reader, so many browsers cannot multiply broker calls; a provider that does not answer is bounded by a timeout
/// and shows as an error without holding up the others.
/// </summary>
public sealed class OverviewService
{
    private static readonly FailureSource[] Stages = [FailureSource.ConsumerParking, FailureSource.TransferDeadLetter, FailureSource.SubscriptionDeliveryDeadLetter];
    private static readonly TimeSpan RefreshAfter = TimeSpan.FromSeconds(5);

    private readonly TimeProvider _clock;
    private readonly ILogger<OverviewService> _log;
    private readonly TimeSpan _countTimeout;
    private readonly TimeSpan _keepFor;
    private readonly int _maxCountsPerProvider;
    private readonly object _gate = new();
    private readonly Dictionary<string, (DateTimeOffset At, Task<EnvironmentOverview> Result)> _cache = new(StringComparer.Ordinal);
    // One limit per provider, shared by every build: a count that is still running after its timeout keeps its slot, so a hung broker cannot collect an ever-growing pile of calls,
    // and it cannot use up the slots of any other provider.
    private readonly System.Runtime.CompilerServices.ConditionalWeakTable<IFailedMessageProvider, SemaphoreSlim> _slots = new();

    public OverviewService(TimeProvider clock, ILogger<OverviewService> log) : this(clock, log, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(15), 4) { }

    public OverviewService(TimeProvider clock, ILogger<OverviewService> log, TimeSpan countTimeout, TimeSpan keepFor, int maxCountsPerProvider)
    {
        _clock = clock;
        _log = log;
        _countTimeout = countTimeout;
        _keepFor = keepFor;
        _maxCountsPerProvider = maxCountsPerProvider;
    }

    /// <summary>
    /// The answer for an environment, shared for a short time. <paramref name="refresh"/> asks for a new one and is honoured when the shared answer is older than five seconds,
    /// so a person who has just acted can see the effect while a stream of refreshes still cannot multiply broker calls.
    /// </summary>
    public Task<EnvironmentOverview> GetAsync(EnvironmentEntry environment, bool refresh = false)
    {
        lock (_gate)
        {
            var now = _clock.GetUtcNow();
            var keep = refresh ? RefreshAfter : _keepFor;
            // A build still running is shared by everyone who asks, however long it takes: a slow broker must not collect one build per reader.
            if (_cache.TryGetValue(environment.Name, out var hit) && (!hit.Result.IsCompleted || (now - hit.At < keep && !hit.Result.IsFaulted))) return hit.Result;
            var result = Task.Run(() => BuildAsync(environment));
            _cache[environment.Name] = (now, result);
            return result;
        }
    }

    private async Task<EnvironmentOverview> BuildAsync(EnvironmentEntry environment)
    {
        var providers = await Task.WhenAll(environment.Providers.Select(p => OverviewOfAsync(environment.Name, p)));
        return new EnvironmentOverview(environment.Name, _clock.GetUtcNow(), providers);
    }

    private async Task<ProviderOverview> OverviewOfAsync(string environment, IFailedMessageProvider provider)
    {
        var scope = new FailedMessageScope(environment);
        FailedMessageCapabilities capabilities;
        var destinations = new List<DestinationInfo>();
        try
        {
            // Configuration only, no broker call: but a provider that cannot even say what it has must not hide the others, so it is bounded and contained like a count.
            (capabilities, destinations) = await Task.Run(() =>
            {
                var caps = provider.GetCapabilities(scope);
                var found = new List<DestinationInfo>();
                string? next = null;
                do
                {
                    var page = provider.ListDestinations(scope, pageSize: 200, continuation: next);
                    found.AddRange(page.Items);
                    next = page.Continuation;
                } while (next is not null);
                return (caps, found);
            }).WaitAsync(_countTimeout, _clock, CancellationToken.None);
        }
        catch (Exception ex)
        {
            _log.LogWarning("Overview: {Provider} in {Environment} could not list its destinations ({Type}).", provider.Provider, environment, ex.GetType().Name);
            var error = new StageError("unavailable", "The provider could not be reached.");
            return new ProviderOverview(provider.Provider, ProviderHealth.Unavailable, Stages.Select(source => new StageOverview(source, StageStatus.Error, 0, null, null, error)).ToList());
        }

        var limit = _slots.GetValue(provider, _ => new SemaphoreSlim(_maxCountsPerProvider));
        var stages = await Task.WhenAll(Stages.Select(source => StageOfAsync(environment, provider, scope, capabilities, destinations.Where(d => d.Destination.Source == source).ToList(), source, limit)));
        var asked = stages.Where(s => s.Status is StageStatus.Ok or StageStatus.Error).ToList();
        var health = asked.Count == 0 ? ProviderHealth.Unknown
            : asked.All(s => s.Status == StageStatus.Error) ? ProviderHealth.Unavailable
            : asked.Any(s => s.Status == StageStatus.Error) ? ProviderHealth.Degraded
            : ProviderHealth.Ok;
        return new ProviderOverview(provider.Provider, health, stages);
    }

    private async Task<StageOverview> StageOfAsync(string environment, IFailedMessageProvider provider, FailedMessageScope scope, FailedMessageCapabilities capabilities,
        List<DestinationInfo> destinations, FailureSource source, SemaphoreSlim limit)
    {
        // A stage the provider cannot see at all is unsupported even when nothing is configured for it: that is the answer an operator needs.
        var stageCapability = source switch
        {
            FailureSource.TransferDeadLetter => capabilities.TransferDeadLetter,
            FailureSource.SubscriptionDeliveryDeadLetter => capabilities.SubscriptionDeliveryDeadLetter,
            _ => Capability.Yes,
        };
        if (!stageCapability.Allowed) return new StageOverview(source, StageStatus.Unsupported, destinations.Count, null, stageCapability.Reason, null);
        if (destinations.Count == 0) return new StageOverview(source, StageStatus.NotConfigured, 0, null, "No destination of this kind is configured for this provider.", null);
        // A destination's count permission follows from its failure source and the provider's identity, so every destination of a stage agrees; if one ever did not, the stage says so rather than showing a sum of some.
        if (destinations.FirstOrDefault(d => !d.Capabilities.Count.Allowed) is { } refused)
            return new StageOverview(source, StageStatus.Unsupported, destinations.Count, null, refused.Capabilities.Count.Reason, null);

        // The 10 seconds bound a count once it has started. Waiting for a free slot is allowed as many of them as the stage needs rounds (40 queues through 4 slots is 10 rounds),
        // so a healthy provider with many destinations is not called slow just because its counts queue; a hung one still fails fast because it holds every slot and nothing ever frees.
        var queueBudget = _countTimeout * Math.Ceiling(destinations.Count / (double)_maxCountsPerProvider);
        var results = await Task.WhenAll(destinations.Select(d => CountOneAsync(environment, provider, scope, d.Destination.Id, limit, queueBudget)));

        var failed = results.FirstOrDefault(r => r.Error is not null);
        if (failed.Error is not null) return new StageOverview(source, StageStatus.Error, destinations.Count, null, null, failed.Error);   // never a partial sum
        var counts = results.Select(r => r.Count!).ToList();
        var total = new StageCount(
            counts.Sum(c => c.Value),
            counts.Max(c => c.Quality),   // Exact < Approximate < BoundedScan: the weakest wins
            string.Join("; ", counts.Select(c => c.Method).Distinct(StringComparer.Ordinal)),
            counts.Min(c => c.SampledAt));
        return new StageOverview(source, StageStatus.Ok, destinations.Count, total, null, null);
    }

    private async Task<(StageCount? Count, StageError? Error)> CountOneAsync(string environment, IFailedMessageProvider provider, FailedMessageScope scope, string destinationId, SemaphoreSlim limit, TimeSpan queueBudget)
    {
        // All of this provider's slots are held by counts that have not ended (a hung broker): do not pile another call onto it.
        if (!await TryTakeSlotAsync(limit, queueBudget))
        {
            _log.LogWarning("Overview: {Provider} in {Environment} still has unfinished counts, so a new one was not started.", provider.Provider, environment);
            return (null, new StageError("timeout", "The provider did not answer in time."));
        }
        using var cts = new CancellationTokenSource();
        Task<FailedMessageCountResult> task;
        try { task = provider.CountAsync(scope, destinationId, cts.Token); }
        catch (Exception ex) { limit.Release(); return (null, ErrorOf(ex, provider, environment)); }
        // The slot goes back when the count really ends, not when we stop waiting for it; an abandoned count's failure is observed here, so it is never unobserved.
        _ = task.ContinueWith(t => { _ = t.Exception; limit.Release(); }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        try
        {
            var r = await task.WaitAsync(_countTimeout, _clock, CancellationToken.None);   // bounded even if the provider ignores the token
            return (new StageCount(r.Value, r.Quality, r.Method, r.SampledAt), null);
        }
        catch (TimeoutException)
        {
            await cts.CancelAsync();
            _log.LogWarning("Overview: {Provider} in {Environment} did not answer within {Seconds}s.", provider.Provider, environment, _countTimeout.TotalSeconds);
            return (null, new StageError("timeout", "The provider did not answer in time."));
        }
        catch (Exception ex)
        {
            return (null, ErrorOf(ex, provider, environment));
        }
    }

    private async Task<bool> TryTakeSlotAsync(SemaphoreSlim limit, TimeSpan budget)
    {
        using var cts = new CancellationTokenSource(budget, _clock);   // the injected clock, like every other wait here
        try { await limit.WaitAsync(cts.Token); return true; }
        catch (OperationCanceledException) { return false; }
    }

    private StageError ErrorOf(Exception ex, IFailedMessageProvider provider, string environment)
    {
        switch (ex)
        {
            case FailedMessageProviderException { Kind: ProviderFailureKind.PermissionDenied }:
                return new StageError("permission-denied", "The dashboard's identity may not read this.");
            case FailedMessageProviderException { Kind: ProviderFailureKind.ResourceMissing }:
                return new StageError("resource-missing", "A broker entity this destination needs does not exist.");
            default:
                // The type only: the message can quote an address or a credential.
                _log.LogWarning("Overview: {Provider} in {Environment} failed ({Type}).", provider.Provider, environment, ex.GetType().Name);
                return new StageError("unavailable", "The provider could not be reached.");
        }
    }
}
