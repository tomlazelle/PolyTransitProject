using PolyTransit.Dashboard.Providers;
using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>A provider whose destinations and messages a test scripts, and which records every inspection (what was asked for, and whether the payload was).</summary>
public sealed class InspectableProvider(string provider, string environment, InspectionEffect effect = InspectionEffect.None) : IFailedMessageProvider
{
    public sealed record Call(string Destination, IReadOnlyCollection<string>? Ids, int Limit, bool IncludePayload);

    private readonly List<DestinationInfo> _destinations = [];
    private readonly Dictionary<string, List<DashboardFailedMessage>> _messages = new();
    private readonly object _gate = new();
    private readonly List<Call> _calls = [];

    public Dictionary<string, Exception> Failures { get; } = new();

    /// <summary>When set, listing destinations throws it.</summary>
    public Exception? ListFailure { get; set; }

    public IReadOnlyList<Call> Calls { get { lock (_gate) return [.. _calls]; } }

    public string Provider => provider;
    public string Environment => environment;

    public InspectableProvider Add(string id, FailureSource source = FailureSource.ConsumerParking, string? contract = "OrderPlaced", string? application = "billing", Capability? inspect = null, params DashboardFailedMessage[] messages)
    {
        var caps = new FailedMessageCapabilities(inspect ?? Capability.Yes, Capability.Yes, Capability.No("read-only"), Capability.No("not implemented"), Capability.No("n/a"), Capability.No("n/a"));
        _destinations.Add(new DestinationInfo(provider, environment, new FailedMessageDestination(id, MessageKind.Event, source, contract, application), "native-" + id, caps, effect));
        _messages[id] = [.. messages];
        return this;
    }

    public InspectableProvider Fill(string id, int count, string prefix, DateTimeOffset? at = null)
    {
        for (var i = 0; i < count; i++) _messages[id].Add(Msg(provider, environment, id, $"{prefix}-{i:D4}", at: (at ?? DateTimeOffset.Parse("2026-12-31T10:00:00Z")).AddSeconds(-i)));
        return this;
    }

    public static DashboardFailedMessage Msg(string provider, string environment, string destination, string? id, string? payload = "{\"orderId\":\"o-1\"}", FailureStage? stage = FailureStage.ConsumerProcessing,
        string? contract = "orders.order-submitted", string? version = "1.0", DateTimeOffset? at = null, string? diagnostics = null, bool retrievable = true, string? reason = "handler threw",
        string? consumer = "billing", InspectionEffect effect = InspectionEffect.None) =>
        new(provider, environment, destination, "native-" + destination, "orders.OrderPlaced", id, contract, version, MessageKind.Event, "orders", consumer, stage, FailureSource.ConsumerParking, reason, "description of " + reason, diagnostics,
            at, at, 3, "corr-1", "cause-1", null, 0, null, null, retrievable, payload?.Length ?? 0, effect, new Dictionary<string, FieldQuality> { ["MessageId"] = id is null ? FieldQuality.Unavailable : FieldQuality.Exact }, payload);

    public FailedMessageCapabilities GetCapabilities(FailedMessageScope scope) => _destinations.Count == 0 ? throw new InvalidOperationException() : _destinations[0].Capabilities;

    public DestinationPage ListDestinations(FailedMessageScope scope, DestinationFilter? filter = null, int pageSize = 50, string? continuation = null) => ListFailure is { } f ? throw f : new(_destinations, null);

    public Task<FailedMessageCountResult> CountAsync(FailedMessageScope scope, string destinationId, CancellationToken cancellationToken = default) => throw new NotSupportedException();

    public Task<InspectResult> InspectAsync(FailedMessageScope scope, string destinationId, FailedMessageSelection selection, bool includePayload = false, CancellationToken cancellationToken = default)
    {
        lock (_gate) _calls.Add(new Call(destinationId, selection.MessageIds, selection.Limit, includePayload));
        if (Failures.TryGetValue(destinationId, out var failure)) throw failure;
        var all = _messages[destinationId];
        var found = selection.MessageIds is { } ids ? all.Where(m => m.MessageId is not null && ids.Contains(m.MessageId)).ToList() : all.Take(selection.Limit).ToList();
        var source = _destinations.Single(d => d.Destination.Id == destinationId).Destination.Source;
        var shaped = found.Select(m => m with { FailureSource = source, InspectionEffect = effect, Payload = includePayload ? m.Payload : null }).ToList();
        return Task.FromResult(new InspectResult(shaped, null, selection.MessageIds is null && all.Count >= selection.Limit));
    }

    public Task<FailedMessageReplayReport> ReplayAsync(FailedMessageScope scope, string destinationId, FailedMessageSelection selection, bool dryRun, CancellationToken cancellationToken = default) => throw new NotSupportedException();

    public Task RepairAndSendAsync(FailedMessageScope scope, string destinationId, string originalMessageId, string contractVersion, string editedPayload, string idempotencyKey, CancellationToken cancellationToken = default) => throw new NotSupportedException();
}
