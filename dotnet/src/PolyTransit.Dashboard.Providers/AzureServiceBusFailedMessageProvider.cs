using Azure.Messaging.ServiceBus;
using PolyTransit.AzureServiceBus;
using PolyTransit.AzureServiceBus.Admin;
using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Providers;

/// <summary>What the Azure provider needs from the admin. The real one delegates to <see cref="AzureFailedMessageAdmin"/>; tests use a fake.</summary>
public interface IAzureFailedMessageClient
{
    Task<IReadOnlyList<FailedMessageRecord>> InspectEventsAsync(string contract, string application, int limit, bool showPayload, FailedMessageSource source, CancellationToken ct);

    Task<IReadOnlyList<FailedMessageRecord>> InspectCommandsAsync(string endpoint, string contract, int limit, bool showPayload, FailedMessageSource source, CancellationToken ct);

    Task<FailedMessageCount> CountEventsAsync(string contract, string application, FailedMessageSource source, CancellationToken ct);

    Task<FailedMessageCount> CountCommandsAsync(string endpoint, string contract, FailedMessageSource source, CancellationToken ct);

    Task<ReplayReport> ReplayEventsAsync(string contract, string application, ReplayOptions options, CancellationToken ct);

    Task<ReplayReport> ReplayCommandsAsync(string endpoint, string contract, ReplayOptions options, CancellationToken ct);
}

public sealed class AzureServiceBusFailedMessageClient(AzureFailedMessageAdmin admin) : IAzureFailedMessageClient
{
    public Task<IReadOnlyList<FailedMessageRecord>> InspectEventsAsync(string contract, string application, int limit, bool showPayload, FailedMessageSource source, CancellationToken ct) =>
        admin.InspectEventsAsync(contract, application, limit, showPayload, source, ct);

    public Task<IReadOnlyList<FailedMessageRecord>> InspectCommandsAsync(string endpoint, string contract, int limit, bool showPayload, FailedMessageSource source, CancellationToken ct) =>
        admin.InspectCommandsAsync(endpoint, contract, limit, showPayload, source, ct);

    public Task<FailedMessageCount> CountEventsAsync(string contract, string application, FailedMessageSource source, CancellationToken ct) => admin.CountEventsAsync(contract, application, source, ct);

    public Task<FailedMessageCount> CountCommandsAsync(string endpoint, string contract, FailedMessageSource source, CancellationToken ct) => admin.CountCommandsAsync(endpoint, contract, source, ct);

    public Task<ReplayReport> ReplayEventsAsync(string contract, string application, ReplayOptions options, CancellationToken ct) => admin.ReplayEventsAsync(contract, application, options, ct);

    public Task<ReplayReport> ReplayCommandsAsync(string endpoint, string contract, ReplayOptions options, CancellationToken ct) => admin.ReplayCommandsAsync(endpoint, contract, options, ct);
}

/// <summary>
/// Azure Service Bus failed messages: the dead-letter queue of a subscription (events) or command queue (commands), and, separately, the transfer dead-letter queue.
/// Inspection peeks (no lock, nothing changes). An event is replayed to the topic addressed to the failing application only; a command goes back to its queue.
/// </summary>
public sealed class AzureServiceBusFailedMessageProvider : FailedMessageProviderBase
{
    public const string ProviderName = AzureFailedMessageAdmin.Provider;

    private readonly IAzureFailedMessageClient _client;

    public AzureServiceBusFailedMessageProvider(IAzureFailedMessageClient client, FailedMessageProviderOptions options, TimeProvider? clock = null)
        : base(ProviderName, options, clock)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        Validate();
    }

    protected override InspectionEffect Effect => InspectionEffect.None;

    protected override void ValidateDestination(FailedMessageDestination d)
    {
        if (d.Source == FailureSource.SubscriptionDeliveryDeadLetter) throw new ArgumentException($"Destination '{d.Id}': a subscription-delivery dead-letter queue is an AWS SNS/SQS concept.");
        if (string.IsNullOrWhiteSpace(d.Contract)) throw new ArgumentException($"Destination '{d.Id}' needs a Contract.");
        if (string.IsNullOrWhiteSpace(d.Application)) throw new ArgumentException($"Destination '{d.Id}' needs an Application (events) or endpoint (commands).");
    }

    protected override string NativeAddressOf(FailedMessageDestination d)
    {
        var entity = d.Kind == MessageKind.Event
            ? $"{AzureServiceBusNames.TopicFor(d.Contract!)}/Subscriptions/{AzureServiceBusNames.SubscriptionFor(d.Application!)}"
            : AzureServiceBusNames.CommandQueueFor(d.Application!, d.Contract!);
        return d.Source == FailureSource.TransferDeadLetter ? entity + "/$Transfer/$deadletterqueue" : entity + "/$deadletterqueue";
    }

    protected override string TargetOf(FailedMessageDestination d) => d.Kind == MessageKind.Event
        ? $"{AzureServiceBusNames.TopicFor(d.Contract!)} (addressed to application '{d.Application}' only)"
        : AzureServiceBusNames.CommandQueueFor(d.Application!, d.Contract!);

    protected override FailedMessageCapabilities ProviderCapabilities() => new(
        Inspect: Capability.Yes,
        Count: Capability.Yes,
        Replay: ReplayFromIdentity(),
        RepairAndSend: RepairFromIdentity(),
        TransferDeadLetter: Capability.Yes,
        SubscriptionDeliveryDeadLetter: Capability.No("Subscription-delivery dead-letter queues are an AWS SNS/SQS concept."));

    protected override bool IsMissingEntity(Exception ex) => ex is ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound };

    protected override bool IsTimeout(Exception ex, CancellationToken ct) =>
        ex is TimeoutException || ex is ServiceBusException { Reason: ServiceBusFailureReason.ServiceTimeout };

    private static FailedMessageSource SourceOf(FailedMessageDestination d) => d.Source == FailureSource.TransferDeadLetter ? FailedMessageSource.TransferDeadLetter : FailedMessageSource.DeadLetter;

    protected override async Task<(long Value, CountQuality Quality, string Method)> CountCoreAsync(FailedMessageDestination d, CancellationToken ct)
    {
        var c = d.Kind == MessageKind.Event
            ? await _client.CountEventsAsync(d.Contract!, d.Application!, SourceOf(d), ct)
            : await _client.CountCommandsAsync(d.Application!, d.Contract!, SourceOf(d), ct);
        return (c.Count, CountQualityOf(c), c.Method);
    }

    /// <summary>The management API is exact; a complete peek is exact; a peek that hit its scan limit is only a lower bound.</summary>
    internal static CountQuality CountQualityOf(FailedMessageCount c) =>
        c.Exact ? CountQuality.Exact : c.Method.StartsWith("peek", StringComparison.Ordinal) ? CountQuality.BoundedScan : CountQuality.Approximate;

    protected override async Task<(IReadOnlyList<DashboardFailedMessage> Records, bool Incomplete)> InspectCoreAsync(FailedMessageDestination d, int limit, bool includePayload, CancellationToken ct)
    {
        var found = d.Kind == MessageKind.Event
            ? await _client.InspectEventsAsync(d.Contract!, d.Application!, limit, includePayload, SourceOf(d), ct)
            : await _client.InspectCommandsAsync(d.Application!, d.Contract!, limit, includePayload, SourceOf(d), ct);
        return (found.Select(r => Normalize(d, DashboardFailedMessageFields.From(r))).ToList(), found.Count >= limit);
    }

    protected override async Task<FailedMessageReplayReport> ReplayCoreAsync(FailedMessageDestination d, IReadOnlyCollection<string>? ids, int limit, bool dryRun, RepairInstruction? repair, CancellationToken ct)
    {
        var options = new ReplayOptions(ids, limit, dryRun, repair is null ? null : new RepairSpec(repair.NewMessageId, repair.ContractVersion, repair.Payload));
        var r = d.Kind == MessageKind.Event
            ? await _client.ReplayEventsAsync(d.Contract!, d.Application!, options, ct)
            : await _client.ReplayCommandsAsync(d.Application!, d.Contract!, options, ct);
        var target = TargetOf(d);
        return ReplayMapping.Build(r.DryRun, ids, r.MessageIds.Select(id => ((string?)id, target)), null, null, r.FailedMessageId is { } failedId ? (failedId, target, r.Failure ?? "", r.OutcomeUnknown) : null, r.Incomplete, r.Failure,
            r.Failure ?? "The replay stopped before this message was reached.");
    }
}
