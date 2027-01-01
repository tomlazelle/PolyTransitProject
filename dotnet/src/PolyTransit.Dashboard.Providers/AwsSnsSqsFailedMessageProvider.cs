using Amazon.SQS.Model;
using PolyTransit.AwsSnsSqs;
using PolyTransit.AwsSnsSqs.Admin;
using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Providers;

/// <summary>What the AWS provider needs from the admin. The real one delegates to <see cref="AwsFailedMessageAdmin"/>; tests use a fake.</summary>
public interface IAwsFailedMessageClient
{
    Task<IReadOnlyList<FailedMessageRecord>> InspectEventsAsync(string contract, string application, int limit, bool showPayload, CancellationToken ct);

    Task<IReadOnlyList<FailedMessageRecord>> InspectCommandsAsync(string endpoint, string contract, int limit, bool showPayload, CancellationToken ct);

    Task<IReadOnlyList<FailedMessageRecord>> InspectSubscriptionFailuresAsync(string contract, string application, int limit, bool showPayload, CancellationToken ct);

    Task<FailedMessageCount> CountEventsAsync(string contract, string application, CancellationToken ct);

    Task<FailedMessageCount> CountCommandsAsync(string endpoint, string contract, CancellationToken ct);

    Task<FailedMessageCount> CountSubscriptionFailuresAsync(string contract, string application, CancellationToken ct);

    Task<ReplayReport> ReplayEventsAsync(string contract, string application, ReplayOptions options, CancellationToken ct);

    Task<ReplayReport> ReplayCommandsAsync(string endpoint, string contract, ReplayOptions options, CancellationToken ct);
}

public sealed class AwsSnsSqsFailedMessageClient(AwsFailedMessageAdmin admin) : IAwsFailedMessageClient
{
    public Task<IReadOnlyList<FailedMessageRecord>> InspectEventsAsync(string contract, string application, int limit, bool showPayload, CancellationToken ct) => admin.InspectEventsAsync(contract, application, limit, showPayload, ct);

    public Task<IReadOnlyList<FailedMessageRecord>> InspectCommandsAsync(string endpoint, string contract, int limit, bool showPayload, CancellationToken ct) => admin.InspectCommandsAsync(endpoint, contract, limit, showPayload, ct);

    public Task<IReadOnlyList<FailedMessageRecord>> InspectSubscriptionFailuresAsync(string contract, string application, int limit, bool showPayload, CancellationToken ct) => admin.InspectSubscriptionFailuresAsync(contract, application, limit, showPayload, ct);

    public Task<FailedMessageCount> CountEventsAsync(string contract, string application, CancellationToken ct) => admin.CountEventsAsync(contract, application, ct);

    public Task<FailedMessageCount> CountCommandsAsync(string endpoint, string contract, CancellationToken ct) => admin.CountCommandsAsync(endpoint, contract, ct);

    public Task<FailedMessageCount> CountSubscriptionFailuresAsync(string contract, string application, CancellationToken ct) => admin.CountSubscriptionFailuresAsync(contract, application, ct);

    public Task<ReplayReport> ReplayEventsAsync(string contract, string application, ReplayOptions options, CancellationToken ct) => admin.ReplayEventsAsync(contract, application, options, ct);

    public Task<ReplayReport> ReplayCommandsAsync(string endpoint, string contract, ReplayOptions options, CancellationToken ct) => admin.ReplayCommandsAsync(endpoint, contract, options, ct);
}

/// <summary>
/// AWS SNS/SQS failed messages: the parking queue <c>&lt;queue&gt;__dlq</c> and, only where configured, the subscription-delivery DLQ <c>&lt;queue&gt;__sdl</c> (events; a different failure stage).
/// SQS has no peek: inspection receives and releases, which raises the receive count and briefly hides the message. Counts are approximate. A replay goes to the source queue, never the SNS topic.
/// </summary>
public sealed class AwsSnsSqsFailedMessageProvider : FailedMessageProviderBase
{
    public const string ProviderName = AwsFailedMessageAdmin.Provider;

    private readonly IAwsFailedMessageClient _client;
    private readonly string _prefix;
    private readonly bool _subscriptionDeadLetterQueue;

    /// <param name="namePrefix">The transport's <c>NamePrefix</c>, used only to show the native queue names.</param>
    /// <param name="subscriptionDeadLetterQueue">Whether the deployment created subscription-delivery DLQs (<c>AwsSnsSqsOptions.SubscriptionDeadLetterQueue</c>); when false that source is reported unsupported.</param>
    public AwsSnsSqsFailedMessageProvider(IAwsFailedMessageClient client, FailedMessageProviderOptions options, string namePrefix = "pt-", bool subscriptionDeadLetterQueue = false, TimeProvider? clock = null)
        : base(ProviderName, options, clock)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _prefix = namePrefix ?? throw new ArgumentNullException(nameof(namePrefix));
        _subscriptionDeadLetterQueue = subscriptionDeadLetterQueue;
        Validate();
    }

    protected override InspectionEffect Effect => InspectionEffect.ReceiveAndRelease;

    protected override void ValidateDestination(FailedMessageDestination d)
    {
        if (d.Source == FailureSource.TransferDeadLetter) throw new ArgumentException($"Destination '{d.Id}': a transfer dead-letter queue is an Azure Service Bus concept.");
        if (d.Source == FailureSource.SubscriptionDeliveryDeadLetter && d.Kind != MessageKind.Event) throw new ArgumentException($"Destination '{d.Id}': only events have a subscription-delivery dead-letter queue.");
        if (string.IsNullOrWhiteSpace(d.Contract)) throw new ArgumentException($"Destination '{d.Id}' needs a Contract.");
        if (string.IsNullOrWhiteSpace(d.Application)) throw new ArgumentException($"Destination '{d.Id}' needs an Application (events) or endpoint (commands).");
    }

    private string SourceQueueOf(FailedMessageDestination d) => d.Kind == MessageKind.Event
        ? AwsSnsSqsNames.QueueFor(_prefix, d.Application!, d.Contract!)
        : AwsSnsSqsNames.CommandQueueFor(_prefix, d.Application!, d.Contract!);

    protected override string NativeAddressOf(FailedMessageDestination d) => d.Source == FailureSource.SubscriptionDeliveryDeadLetter
        ? AwsSnsSqsNames.SubscriptionDeadLetterQueueFor(SourceQueueOf(d))
        : AwsSnsSqsNames.ParkingQueueFor(SourceQueueOf(d));

    protected override string TargetOf(FailedMessageDestination d) => SourceQueueOf(d);

    protected override FailedMessageCapabilities ProviderCapabilities() => new(
        Inspect: Capability.Yes,
        Count: Capability.Yes,
        Replay: ReplayFromIdentity(),
        RepairAndSend: RepairFromIdentity(),
        TransferDeadLetter: Capability.No("Transfer dead-letter queues are an Azure Service Bus concept."),
        SubscriptionDeliveryDeadLetter: _subscriptionDeadLetterQueue
            ? Capability.Yes
            : Capability.No("Subscription-delivery dead-letter queues are not enabled for this deployment (AwsSnsSqsOptions.SubscriptionDeadLetterQueue); only the .NET SDK manages them."));

    protected override bool IsMissingEntity(Exception ex) => ex is QueueDoesNotExistException;

    protected override bool IsTimeout(Exception ex, CancellationToken ct) =>
        ex is TimeoutException || (ex is TaskCanceledException && !ct.IsCancellationRequested);

    protected override async Task<(long Value, CountQuality Quality, string Method)> CountCoreAsync(FailedMessageDestination d, CancellationToken ct)
    {
        var c = d.Source == FailureSource.SubscriptionDeliveryDeadLetter ? await _client.CountSubscriptionFailuresAsync(d.Contract!, d.Application!, ct)
            : d.Kind == MessageKind.Event ? await _client.CountEventsAsync(d.Contract!, d.Application!, ct)
            : await _client.CountCommandsAsync(d.Application!, d.Contract!, ct);
        return (c.Count, AzureServiceBusFailedMessageProvider.CountQualityOf(c), c.Method);
    }

    protected override async Task<(IReadOnlyList<DashboardFailedMessage> Records, bool Incomplete)> InspectCoreAsync(FailedMessageDestination d, int limit, bool includePayload, CancellationToken ct)
    {
        var found = d.Source == FailureSource.SubscriptionDeliveryDeadLetter ? await _client.InspectSubscriptionFailuresAsync(d.Contract!, d.Application!, limit, includePayload, ct)
            : d.Kind == MessageKind.Event ? await _client.InspectEventsAsync(d.Contract!, d.Application!, limit, includePayload, ct)
            : await _client.InspectCommandsAsync(d.Application!, d.Contract!, limit, includePayload, ct);
        // SQS hides what another reader holds in flight: a list that reached the limit, or that came back short of the count, may be incomplete. The caller compares with the count.
        return (found.Select(r => Normalize(d, DashboardFailedMessageFields.From(r))).ToList(), found.Count >= limit);
    }

    protected override async Task<FailedMessageReplayReport> ReplayCoreAsync(FailedMessageDestination d, IReadOnlyCollection<string>? ids, int limit, bool dryRun, RepairInstruction? repair, CancellationToken ct)
    {
        var options = new ReplayOptions(ids, limit, dryRun, Repair: repair is null ? null : new RepairSpec(repair.NewMessageId, repair.ContractVersion, repair.Payload));
        var r = d.Kind == MessageKind.Event
            ? await _client.ReplayEventsAsync(d.Contract!, d.Application!, options, ct)
            : await _client.ReplayCommandsAsync(d.Application!, d.Contract!, options, ct);
        var target = TargetOf(d);
        return ReplayMapping.Build(r.DryRun, ids, r.MessageIds.Select(id => ((string?)id, target)), r.Unreplayable, null, r.FailedMessageId is { } failedId ? (failedId, target, r.Failure ?? "", r.OutcomeUnknown) : null, r.Incomplete, r.Failure,
            r.Failure ?? "The replay stopped before this message was reached.");
    }
}
