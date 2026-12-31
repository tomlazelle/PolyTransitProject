using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>A provider whose destinations and answers a test scripts, so the Overview is tested without a broker.</summary>
public sealed class ScriptedProvider(string provider, string environment, FailedMessageCapabilities capabilities) : IFailedMessageProvider
{
    private readonly List<DestinationInfo> _destinations = [];

    public Dictionary<string, Func<CancellationToken, Task<FailedMessageCountResult>>> Counts { get; } = new();

    public int CountCalls;

    public Exception? ListFails { get; set; }

    public string Provider => provider;

    public string Environment => environment;

    public static FailedMessageCapabilities Caps(Capability? transfer = null, Capability? subscription = null) => new(
        Capability.Yes, Capability.Yes, Capability.No("read-only"), Capability.No("not implemented"),
        transfer ?? Capability.No("Transfer dead-letter queues are an Azure Service Bus concept."),
        subscription ?? Capability.No("Subscription-delivery dead-letter queues are an AWS SNS/SQS concept."));

    public ScriptedProvider Add(string id, FailureSource source, Func<CancellationToken, Task<FailedMessageCountResult>> count, Capability? countCapability = null)
    {
        var caps = capabilities with { Count = countCapability ?? Capability.Yes };
        _destinations.Add(new DestinationInfo(provider, environment, new FailedMessageDestination(id, MessageKind.Event, source, "OrderPlaced", "billing"), "native-" + id, caps, InspectionEffect.None));
        Counts[id] = count;
        return this;
    }

    public ScriptedProvider Add(string id, FailureSource source, long value, CountQuality quality = CountQuality.Exact, string method = "management-api") =>
        Add(id, source, _ => Task.FromResult(new FailedMessageCountResult(value, quality, method, DateTimeOffset.Parse("2026-12-31T10:00:00Z"))));

    public FailedMessageCapabilities GetCapabilities(FailedMessageScope scope) => capabilities;

    public DestinationPage ListDestinations(FailedMessageScope scope, DestinationFilter? filter = null, int pageSize = 50, string? continuation = null) => ListFails is { } failure ? throw failure : new(_destinations, null);

    public Task<FailedMessageCountResult> CountAsync(FailedMessageScope scope, string destinationId, CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref CountCalls);
        return Counts[destinationId](cancellationToken);
    }

    public Task<InspectResult> InspectAsync(FailedMessageScope scope, string destinationId, FailedMessageSelection selection, bool includePayload = false, CancellationToken cancellationToken = default) => throw new NotSupportedException();

    public Task<FailedMessageReplayReport> ReplayAsync(FailedMessageScope scope, string destinationId, FailedMessageSelection selection, bool dryRun, CancellationToken cancellationToken = default) => throw new NotSupportedException();

    public Task RepairAndSendAsync(FailedMessageScope scope, string destinationId, string originalMessageId, string contractVersion, string editedPayload, string idempotencyKey, CancellationToken cancellationToken = default) => throw new NotSupportedException();
}

/// <summary>Hands out the scripted providers for an environment, in the order they are configured.</summary>
public sealed class ScriptedProviderFactory(Func<string, int, IFailedMessageProvider> make) : IFailedMessageProviderFactory
{
    private readonly Dictionary<string, int> _next = new();

    public (IFailedMessageProvider Provider, IDisposable? Owned, IAsyncDisposable? OwnedAsync) Create(string environment, DashboardProviderConfig config)
    {
        _next.TryGetValue(environment, out var index);
        _next[environment] = index + 1;
        return (make(environment, index), null, null);
    }
}
