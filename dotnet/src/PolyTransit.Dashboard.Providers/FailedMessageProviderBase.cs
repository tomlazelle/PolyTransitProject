using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Providers;

/// <summary>Configuration of one provider in one environment: its name, the destinations an operator may look at, and whether the configured identity may replay.</summary>
public sealed record FailedMessageProviderOptions(string Environment, IReadOnlyList<FailedMessageDestination> Destinations, bool AllowReplay = true, string? ReplayDeniedReason = null);

/// <summary>
/// Shared rules for every provider: one environment, an allowlist of destinations (never an address from the caller), capability checks before anything is touched, bounded limits,
/// and translation of the SDK's refusals into <see cref="FailedMessageProviderException"/>. A provider supplies only what is broker-specific.
/// </summary>
public abstract class FailedMessageProviderBase : IFailedMessageProvider
{
    /// <summary>The most messages one request may inspect or replay (the admins' own cap).</summary>
    public const int MaxLimit = 1000;

    private readonly Dictionary<string, FailedMessageDestination> _destinations;
    private readonly TimeProvider _clock;

    protected FailedMessageProviderBase(string provider, FailedMessageProviderOptions options, TimeProvider? clock = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(provider);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.Environment);
        Provider = provider;
        Environment = options.Environment;
        Options = options;
        _clock = clock ?? TimeProvider.System;
        _destinations = new Dictionary<string, FailedMessageDestination>(StringComparer.Ordinal);
        foreach (var d in options.Destinations)
        {
            if (string.IsNullOrWhiteSpace(d.Id)) throw new ArgumentException("A destination needs an id.", nameof(options));
            if (!_destinations.TryAdd(d.Id, d)) throw new ArgumentException($"Destination id '{d.Id}' is configured twice.", nameof(options));
        }
    }

    public string Provider { get; }

    public string Environment { get; }

    protected FailedMessageProviderOptions Options { get; }

    protected abstract InspectionEffect Effect { get; }

    /// <summary>Called once per destination by <see cref="Validate"/>: throw <see cref="ArgumentException"/> when it does not fit this provider.</summary>
    protected abstract void ValidateDestination(FailedMessageDestination destination);

    protected abstract string NativeAddressOf(FailedMessageDestination destination);

    /// <summary>The place a replayed message is sent, for previews.</summary>
    protected abstract string TargetOf(FailedMessageDestination destination);

    protected abstract FailedMessageCapabilities ProviderCapabilities();

    protected abstract Task<(long Value, CountQuality Quality, string Method)> CountCoreAsync(FailedMessageDestination destination, CancellationToken ct);

    protected abstract Task<(IReadOnlyList<DashboardFailedMessage> Records, bool Incomplete)> InspectCoreAsync(FailedMessageDestination destination, int limit, bool includePayload, CancellationToken ct);

    /// <param name="repair">Set for a repair (one id, not a dry run): the copy carries this content as a new message.</param>
    protected abstract Task<FailedMessageReplayReport> ReplayCoreAsync(FailedMessageDestination destination, IReadOnlyCollection<string>? ids, int limit, bool dryRun, RepairInstruction? repair, CancellationToken ct);

    /// <summary>True when the exception means the broker did not answer in time (the outcome of a send is then unknown).</summary>
    protected virtual bool IsTimeout(Exception exception, CancellationToken ct) => exception is TimeoutException;

    /// <summary>Call at the end of a derived constructor: checks every configured destination against the provider.</summary>
    protected void Validate()
    {
        foreach (var d in _destinations.Values) ValidateDestination(d);
    }

    public FailedMessageCapabilities GetCapabilities(FailedMessageScope scope)
    {
        CheckScope(scope);
        return ProviderCapabilities();
    }

    public DestinationPage ListDestinations(FailedMessageScope scope, DestinationFilter? filter = null, int pageSize = 50, string? continuation = null)
    {
        CheckScope(scope);
        if (pageSize is < 1 or > 200) throw new FailedMessageProviderException(ProviderFailureKind.NotFound, "pageSize must be between 1 and 200.");
        var start = 0;
        if (continuation is not null && (!int.TryParse(continuation, out start) || start < 0))
            throw new FailedMessageProviderException(ProviderFailureKind.NotFound, "The continuation token is not valid.");
        var matching = _destinations.Values
            .Where(d => filter is null
                || ((filter.Kind is null || d.Kind == filter.Kind)
                    && (filter.Source is null || d.Source == filter.Source)
                    && (filter.Contract is null || string.Equals(d.Contract, filter.Contract, StringComparison.Ordinal))
                    && (filter.Application is null || string.Equals(d.Application, filter.Application, StringComparison.Ordinal))))
            .OrderBy(d => d.Id, StringComparer.Ordinal)
            .ToList();
        var page = matching.Skip(start).Take(pageSize).Select(Describe).ToList();
        return new DestinationPage(page, matching.Count - start > pageSize ? (start + pageSize).ToString() : null);
    }

    public async Task<FailedMessageCountResult> CountAsync(FailedMessageScope scope, string destinationId, CancellationToken cancellationToken = default)
    {
        var destination = Find(scope, destinationId);
        Require(CapabilitiesOf(destination).Count, "count");
        try
        {
            var (value, quality, method) = await CountCoreAsync(destination, cancellationToken);
            return new FailedMessageCountResult(value, quality, method, _clock.GetUtcNow());
        }
        catch (Exception ex) when (Translate(ex) is { } translated) { throw translated; }
    }

    public async Task<InspectResult> InspectAsync(FailedMessageScope scope, string destinationId, FailedMessageSelection selection, bool includePayload = false, CancellationToken cancellationToken = default)
    {
        var destination = Find(scope, destinationId);
        Require(CapabilitiesOf(destination).Inspect, "inspect");
        var (ids, limit) = CheckSelection(selection);
        try
        {
            // Naming ids cannot be pushed down to the broker: look as far as the cap and keep the matches.
            if (ids is null)
            {
                var (found, more) = await InspectCoreAsync(destination, limit, includePayload, cancellationToken);
                return new InspectResult(found, null, more);
            }
            // Look without payloads (no body is downloaded for messages that are not wanted); read the bodies of the matches only when asked, in a second pass.
            var (scanned, incomplete) = await InspectCoreAsync(destination, MaxLimit, false, cancellationToken);
            var records = scanned.Where(r => r.MessageId is not null && ids.Contains(r.MessageId)).ToList();
            if (includePayload && records.Count > 0)
            {
                var (withBodies, _) = await InspectCoreAsync(destination, MaxLimit, true, cancellationToken);
                records = withBodies.Where(r => r.MessageId is not null && ids.Contains(r.MessageId)).ToList();
            }
            return new InspectResult(records, null, incomplete);
        }
        catch (Exception ex) when (Translate(ex) is { } translated) { throw translated; }
    }

    public async Task<FailedMessageReplayReport> ReplayAsync(FailedMessageScope scope, string destinationId, FailedMessageSelection selection, bool dryRun, CancellationToken cancellationToken = default)
    {
        var destination = Find(scope, destinationId);
        Require(CapabilitiesOf(destination).Replay, "replay");
        var (ids, limit) = CheckSelection(selection);
        try
        {
            return await ReplayCoreAsync(destination, ids, limit, dryRun, null, cancellationToken);
        }
        catch (Exception ex) when (!dryRun && IsTimeout(ex, cancellationToken))
        {
            // The send may or may not have been accepted: say so, settle nothing, and do not claim it was not sent.
            var detail = "The broker did not answer in time. The message being sent when it stopped may or may not have been accepted, so a duplicate is possible (consumers deduplicate by message id). Messages handled earlier in this request may already have been replayed and settled: check the failure destination before retrying.";
            var items = ids is { Count: > 0 }
                ? ids.Order(StringComparer.Ordinal).Select(id => new ReplayItem(id, ReplayOutcome.Unknown, TargetOf(destination), detail)).ToList()
                : [new ReplayItem(null, ReplayOutcome.Unknown, TargetOf(destination), detail)];
            return new FailedMessageReplayReport(false, items, true, ex.Message);
        }
        catch (Exception ex) when (Translate(ex) is { } translated) { throw translated; }
    }

    public async Task<FailedMessageRepairReport> RepairAndSendAsync(FailedMessageScope scope, string destinationId, string originalMessageId, RepairInstruction repair, CancellationToken cancellationToken = default)
    {
        var destination = Find(scope, destinationId);
        Require(CapabilitiesOf(destination).RepairAndSend, "repair and send");
        ArgumentException.ThrowIfNullOrWhiteSpace(originalMessageId);
        ArgumentNullException.ThrowIfNull(repair);
        ArgumentException.ThrowIfNullOrWhiteSpace(repair.NewMessageId);
        if (string.Equals(repair.NewMessageId, originalMessageId, StringComparison.Ordinal)) throw new ArgumentException("A repaired message never reuses the original's id.", nameof(repair));
        var target = TargetOf(destination);
        try
        {
            var report = await ReplayCoreAsync(destination, [originalMessageId], 1, false, repair, cancellationToken);
            var item = report.Items.FirstOrDefault(i => string.Equals(i?.MessageId, originalMessageId, StringComparison.Ordinal));
            return item?.Outcome switch
            {
                // The copy was accepted. If the run also stopped on a failure, the original may not have been removed (the admins report that as a failure after the id): say so instead of claiming it was.
                ReplayOutcome.Replayed => new FailedMessageRepairReport(RepairOutcome.Accepted, item.Target ?? target, OriginalSettled: report.Failure is null),
                ReplayOutcome.Failed => new FailedMessageRepairReport(RepairOutcome.Rejected, item.Target ?? target, item.Detail),
                ReplayOutcome.Unknown => new FailedMessageRepairReport(RepairOutcome.Unknown, item.Target ?? target, item.Detail),
                ReplayOutcome.SkippedLocked => new FailedMessageRepairReport(RepairOutcome.NotDone, target, "Another operator or consumer holds the original."),
                ReplayOutcome.Unreplayable => new FailedMessageRepairReport(RepairOutcome.NotDone, target, "The original carries no source to send to."),
                _ => new FailedMessageRepairReport(RepairOutcome.NotDone, target, "The original is not in the failure destination."),
            };
        }
        catch (Exception ex) when (IsTimeout(ex, cancellationToken))
        {
            // The send may or may not have been accepted: the original was not settled and the new message may exist.
            return new FailedMessageRepairReport(RepairOutcome.Unknown, target, "The broker did not answer in time.");
        }
        catch (Exception ex) when (Translate(ex) is { } translated) { throw translated; }
    }

    /// <summary>Capabilities for one destination: the provider's, narrowed by the destination's failure source and by the environment's identity.</summary>
    protected FailedMessageCapabilities CapabilitiesOf(FailedMessageDestination destination)
    {
        var all = ProviderCapabilities();
        var replay = all.Replay;
        if (destination.Source != FailureSource.ConsumerParking && replay.Allowed)
            replay = Capability.No($"Replay is only offered for consumer parking queues, not for {destination.Source}: fix the cause and re-publish from the producer.");
        var repair = all.RepairAndSend;
        if (destination.Source != FailureSource.ConsumerParking && repair.Allowed)
            repair = Capability.No($"Repair is only offered for consumer parking queues, not for {destination.Source}: fix the cause and re-publish from the producer.");
        var inspect = all.Inspect;
        var count = all.Count;
        if (destination.Source == FailureSource.TransferDeadLetter && !all.TransferDeadLetter.Allowed)
        {
            inspect = count = all.TransferDeadLetter;
            replay = repair = all.TransferDeadLetter;
        }
        if (destination.Source == FailureSource.SubscriptionDeliveryDeadLetter && !all.SubscriptionDeliveryDeadLetter.Allowed)
        {
            inspect = count = all.SubscriptionDeliveryDeadLetter;
            replay = repair = all.SubscriptionDeliveryDeadLetter;
        }
        return all with { Inspect = inspect, Count = count, Replay = replay, RepairAndSend = repair };
    }

    /// <summary>The identity-based replay capability every provider reports, from configuration.</summary>
    protected Capability ReplayFromIdentity() =>
        Options.AllowReplay ? Capability.Yes : Capability.No(Options.ReplayDeniedReason ?? "This environment is configured with a read-only identity.");

    /// <summary>Repair sends with the same broker identity as replay, so the same setting allows it.</summary>
    protected Capability RepairFromIdentity() =>
        Options.AllowReplay ? Capability.Yes : Capability.No(Options.ReplayDeniedReason ?? "This environment is configured with a read-only identity.");

    internal DashboardFailedMessage Normalize(FailedMessageDestination destination, DashboardFailedMessageFields f) => f.ToMessage(Provider, Environment, destination, NativeAddressOf(destination), Effect);

    private DestinationInfo Describe(FailedMessageDestination d) => new(Provider, Environment, d, NativeAddressOf(d), CapabilitiesOf(d), Effect, TargetOf(d));

    private void CheckScope(FailedMessageScope scope)
    {
        ArgumentNullException.ThrowIfNull(scope);
        // Same answer whether the environment exists elsewhere or not: this provider only knows its own.
        if (!string.Equals(scope.Environment, Environment, StringComparison.Ordinal))
            throw new FailedMessageProviderException(ProviderFailureKind.NotFound, "Unknown environment.");
    }

    private FailedMessageDestination Find(FailedMessageScope scope, string destinationId)
    {
        CheckScope(scope);
        if (destinationId is null || !_destinations.TryGetValue(destinationId, out var destination))
            throw new FailedMessageProviderException(ProviderFailureKind.NotFound, "Unknown destination.");
        return destination;
    }

    private static void Require(Capability capability, string operation)
    {
        if (capability.Allowed) return;
        throw new FailedMessageProviderException(ProviderFailureKind.Unsupported, $"Cannot {operation}: {capability.Reason}");
    }

    private static (HashSet<string>? Ids, int Limit) CheckSelection(FailedMessageSelection selection)
    {
        ArgumentNullException.ThrowIfNull(selection);
        // An empty list is a selection of nothing, never "the first few": refuse it rather than touch unselected messages.
        if (selection.MessageIds is { Count: 0 }) throw new FailedMessageProviderException(ProviderFailureKind.NotFound, "No message ids were selected.");
        if (selection.MessageIds is { Count: > 0 } ids)
        {
            if (ids.Any(string.IsNullOrWhiteSpace)) throw new FailedMessageProviderException(ProviderFailureKind.NotFound, "A message id must not be empty.");
            if (ids.Count > MaxLimit) throw new FailedMessageProviderException(ProviderFailureKind.Unsupported, $"At most {MaxLimit} message ids may be named in one request.");
            return (new HashSet<string>(ids, StringComparer.Ordinal), ids.Count);
        }
        if (selection.Limit is < 1 or > MaxLimit) throw new FailedMessageProviderException(ProviderFailureKind.Unsupported, $"The limit must be between 1 and {MaxLimit}.");
        return (null, selection.Limit);
    }

    /// <summary>A broker's own "this entity does not exist" error, which the admins do not always translate. Null when the exception is not one.</summary>
    protected virtual bool IsMissingEntity(Exception exception) => false;

    /// <summary>
    /// Turns what a provider call throws into the facade's one exception type. The admins use <see cref="UnsupportedTransportCapabilityException"/> for a refused permission, so it means
    /// <c>PermissionDenied</c> here. An error nobody recognises becomes <c>Failed</c> with a generic message (the original is kept as the inner exception, not shown to the caller), so broker text never reaches a response.
    /// Cancellation by the caller propagates unchanged.
    /// </summary>
    private FailedMessageProviderException? Translate(Exception ex) => ex switch
    {
        FailedMessageProviderException => null,
        OperationCanceledException => null,
        UnsupportedTransportCapabilityException u => new FailedMessageProviderException(ProviderFailureKind.PermissionDenied, u.Message, u),
        TransportResourceMissingException m => new FailedMessageProviderException(ProviderFailureKind.ResourceMissing, m.Message, m),
        EndpointNotFoundException e => new FailedMessageProviderException(ProviderFailureKind.ResourceMissing, e.Message, e),
        _ when IsMissingEntity(ex) => new FailedMessageProviderException(ProviderFailureKind.ResourceMissing, "A broker entity this destination needs does not exist.", ex),
        _ => new FailedMessageProviderException(ProviderFailureKind.Failed, "The provider call failed.", ex),
    };
}
