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

    public sealed record ReplayCall(string Destination, IReadOnlyCollection<string> Ids, bool DryRun);

    private readonly List<ReplayCall> _replays = [];

    /// <summary>Whether destinations added from now on can be replayed.</summary>
    public Capability ReplayCapability { get; set; } = Capability.Yes;

    public IReadOnlyList<ReplayCall> Replays { get { lock (_gate) return [.. _replays]; } }

    /// <summary>What a live replay does with each id (default: replayed and gone from the destination).</summary>
    public Func<string, ReplayOutcome> ReplayOutcomeFor { get; set; } = _ => ReplayOutcome.Replayed;

    /// <summary>When set, a replay throws it instead of reporting.</summary>
    public Exception? ReplayFailure { get; set; }

    /// <summary>When set, a live replay waits for it (or for cancellation) before it reports, so a test can cancel a run that is in progress.</summary>
    public TaskCompletionSource? ReplayGate { get; set; }

    /// <summary>On cancellation a real admin stops between messages and reports: true reports every id as not reached, false throws like an admin with nothing done yet.</summary>
    public bool CancelReportsIncomplete { get; set; } = true;

    /// <summary>A cancel that arrives when the admin has already handled everything: it carries on and reports all the messages as handled.</summary>
    public bool CancelChangesNothing { get; set; }

    /// <summary>The report has a null entry, which the host cannot map: as an unforeseen bug would break it after the provider returned.</summary>
    public bool ReplayReportIsBroken { get; set; }

    /// <summary>Like the cloud admins: the first message after the first is not accepted and the run stops with a failure. <see cref="StopUnknown"/> makes that send a timeout.</summary>
    public bool StopAfterFirst { get; set; }
    public bool StopUnknown { get; set; }

    /// <summary>When set, listing destinations throws it.</summary>
    public Exception? ListFailure { get; set; }

    public IReadOnlyList<Call> Calls { get { lock (_gate) return [.. _calls]; } }

    public string Provider => provider;
    public string Environment => environment;

    public InspectableProvider Add(string id, FailureSource source = FailureSource.ConsumerParking, string? contract = "OrderPlaced", string? application = "billing", Capability? inspect = null, params DashboardFailedMessage[] messages)
    {
        var caps = new FailedMessageCapabilities(inspect ?? Capability.Yes, Capability.Yes, ReplayCapability, RepairCapability, Capability.No("n/a"), Capability.No("n/a"));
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

    public async Task<FailedMessageReplayReport> ReplayAsync(FailedMessageScope scope, string destinationId, FailedMessageSelection selection, bool dryRun, CancellationToken cancellationToken = default)
    {
        var ids = selection.MessageIds ?? throw new InvalidOperationException("The dashboard names ids.");
        lock (_gate) _replays.Add(new ReplayCall(destinationId, ids, dryRun));
        if (ReplayFailure is { } failure) throw failure;
        if (!dryRun && ReplayGate is { } gate)
        {
            try { await gate.Task.WaitAsync(cancellationToken); }
            catch (OperationCanceledException) when (CancelChangesNothing) { }
            catch (OperationCanceledException) when (CancelReportsIncomplete && !CancelChangesNothing)
            {
                return new FailedMessageReplayReport(false, [.. ids.Select(id => new ReplayItem(id, ReplayOutcome.Incomplete, null, "stopped"))], true, null);
            }
        }
        var items = new List<ReplayItem>();
        foreach (var id in ids)
        {
            bool present;
            lock (_gate) present = _messages[destinationId].Any(m => m.MessageId == id);
            if (!present) { items.Add(new ReplayItem(id, ReplayOutcome.NotFound, null)); continue; }
            var outcome = dryRun ? ReplayOutcome.WouldReplay : ReplayOutcomeFor(id);
            items.Add(new ReplayItem(id, outcome, "application billing", outcome == ReplayOutcome.Incomplete ? ReplayDetails.NotReportedPrefix + " why (missing, held, or not reached)." : null));
            if (outcome == ReplayOutcome.Replayed) lock (_gate) _messages[destinationId].RemoveAll(m => m.MessageId == id);
        }
        if (StopAfterFirst && !dryRun && items.Count > 1)
        {
            items[1] = new ReplayItem(items[1].MessageId, StopUnknown ? ReplayOutcome.Unknown : ReplayOutcome.Failed, "application billing", "stopped");
            for (var i = 2; i < items.Count; i++) items[i] = new ReplayItem(items[i].MessageId, ReplayOutcome.Incomplete, null, "stopped");
            return new FailedMessageReplayReport(false, items, true, "the copy was not accepted");
        }
        if (ReplayReportIsBroken) items.Add(null!);
        return new FailedMessageReplayReport(dryRun, items, items.Any(i => i?.Outcome == ReplayOutcome.Incomplete), null);
    }

    public sealed record RepairCall(string Destination, string OriginalId, RepairInstruction Instruction);

    private readonly List<RepairCall> _repairs = [];

    /// <summary>Whether destinations added from now on can be repaired.</summary>
    public Capability RepairCapability { get; set; } = Capability.Yes;

    public IReadOnlyList<RepairCall> Repairs { get { lock (_gate) return [.. _repairs]; } }

    /// <summary>What a repair reports (default: accepted, and the original leaves the destination).</summary>
    public RepairOutcome RepairOutcomeIs { get; set; } = RepairOutcome.Accepted;

    /// <summary>Whether the original could be removed after the copy was accepted.</summary>
    public bool RepairSettles { get; set; } = true;

    /// <summary>When set, a repair throws it instead of reporting.</summary>
    public Exception? RepairFailure { get; set; }

    /// <summary>When set, a repair waits for it before it reports, so a test can send the same submission twice while the first runs.</summary>
    public TaskCompletionSource? RepairGate { get; set; }

    public async Task<FailedMessageRepairReport> RepairAndSendAsync(FailedMessageScope scope, string destinationId, string originalMessageId, RepairInstruction repair, CancellationToken cancellationToken = default)
    {
        lock (_gate) _repairs.Add(new RepairCall(destinationId, originalMessageId, repair));
        if (RepairFailure is { } failure) throw failure;
        if (RepairGate is { } gate) await gate.Task.WaitAsync(cancellationToken);
        if (RepairOutcomeIs == RepairOutcome.Accepted) lock (_gate) _messages[destinationId].RemoveAll(m => m.MessageId == originalMessageId);
        return new FailedMessageRepairReport(RepairOutcomeIs, "application billing", "scripted", RepairSettles);
    }
}
