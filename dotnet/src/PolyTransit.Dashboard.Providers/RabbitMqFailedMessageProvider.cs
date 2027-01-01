using System.Globalization;
using System.Text.Json;
using PolyTransit.RabbitMQ.Admin;
using PolyTransit.Transport;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace PolyTransit.Dashboard.Providers;

/// <summary>What the RabbitMQ provider needs from the broker. The real one wraps <see cref="FailedMessageAdmin"/>; tests use a fake.</summary>
public interface IRabbitFailedMessageClient
{
    Task<IReadOnlyList<FailedMessage>> InspectAsync(string queue, int limit, bool showPayload, CancellationToken ct);

    Task<ReplayReport> ReplayAsync(string queue, IReadOnlyCollection<string>? ids, int limit, bool dryRun, CancellationToken ct, RepairSpec? repair = null);

    /// <summary>The number of ready messages the broker reports for the queue (unacknowledged ones are not counted).</summary>
    Task<long> QueueDepthAsync(string queue, CancellationToken ct);
}

/// <summary>The real client: the existing admin for inspect and replay, and a passive declare for the depth (it never creates a queue).</summary>
public sealed class RabbitMqFailedMessageClient(Uri amqpUri) : IRabbitFailedMessageClient
{
    private readonly FailedMessageAdmin _admin = new(amqpUri);

    public Task<IReadOnlyList<FailedMessage>> InspectAsync(string queue, int limit, bool showPayload, CancellationToken ct) => _admin.InspectAsync(queue, limit, showPayload, ct);

    public Task<ReplayReport> ReplayAsync(string queue, IReadOnlyCollection<string>? ids, int limit, bool dryRun, CancellationToken ct, RepairSpec? repair = null) => _admin.ReplayAsync(queue, ids, limit, dryRun, ct, repair);

    public async Task<long> QueueDepthAsync(string queue, CancellationToken ct)
    {
        await using var connection = await new ConnectionFactory { Uri = amqpUri }.CreateConnectionAsync(ct);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: ct);
        return (await channel.QueueDeclarePassiveAsync(queue, ct)).MessageCount;
    }
}

/// <summary>
/// RabbitMQ failed messages: <c>&lt;queue&gt;._error</c> (exhausted handlers) and <c>&lt;queue&gt;._invalid</c> (contract or envelope failures). Inspection gets and requeues, and the count is the queue depth (exact).
/// Azure transfer dead letters and SNS subscription-delivery DLQs do not exist here.
/// </summary>
public sealed class RabbitMqFailedMessageProvider : FailedMessageProviderBase
{
    public const string ProviderName = "rabbitmq";

    private readonly IRabbitFailedMessageClient _client;

    public RabbitMqFailedMessageProvider(IRabbitFailedMessageClient client, FailedMessageProviderOptions options, TimeProvider? clock = null)
        : base(ProviderName, options, clock)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        Validate();
    }

    protected override InspectionEffect Effect => InspectionEffect.GetAndRequeue;

    protected override bool IsMissingEntity(Exception ex) => ex is OperationInterruptedException { ShutdownReason.ReplyCode: 404 };

    protected override void ValidateDestination(FailedMessageDestination d)
    {
        if (d.Source != FailureSource.ConsumerParking) throw new ArgumentException($"Destination '{d.Id}': RabbitMQ has only consumer failure queues ({d.Source} does not exist there).");
        if (string.IsNullOrWhiteSpace(d.Queue)) throw new ArgumentException($"Destination '{d.Id}' needs a Queue.");
        try { FailedMessageAdmin.KindOf(d.Queue); }
        catch (AdminException ex) { throw new ArgumentException($"Destination '{d.Id}': {ex.Message}"); }
    }

    protected override string NativeAddressOf(FailedMessageDestination d) => d.Queue!;

    protected override string TargetOf(FailedMessageDestination d) => FailedMessageAdmin.TargetQueue(d.Queue!, null);

    protected override FailedMessageCapabilities ProviderCapabilities() => new(
        Inspect: Capability.Yes,
        Count: Capability.Yes,
        Replay: ReplayFromIdentity(),
        RepairAndSend: RepairFromIdentity(),
        TransferDeadLetter: Capability.No("RabbitMQ has no transfer dead-letter queue (Azure Service Bus only)."),
        SubscriptionDeliveryDeadLetter: Capability.No("RabbitMQ has no subscription-delivery dead-letter queue (AWS SNS/SQS only)."));

    protected override async Task<(long Value, CountQuality Quality, string Method)> CountCoreAsync(FailedMessageDestination d, CancellationToken ct) =>
        (await _client.QueueDepthAsync(d.Queue!, ct), CountQuality.Exact, "ready-count");   // the broker's count of ready messages: those held unacknowledged (an inspection in progress) are not in it

    protected override async Task<(IReadOnlyList<DashboardFailedMessage> Records, bool Incomplete)> InspectCoreAsync(FailedMessageDestination d, int limit, bool includePayload, CancellationToken ct)
    {
        var found = await _client.InspectAsync(d.Queue!, limit, includePayload, ct);
        return (found.Select(m => Normalize(d, Map(m))).ToList(), found.Count >= limit);
    }

    protected override async Task<FailedMessageReplayReport> ReplayCoreAsync(FailedMessageDestination d, IReadOnlyCollection<string>? ids, int limit, bool dryRun, RepairInstruction? repair, CancellationToken ct)
    {
        var r = await _client.ReplayAsync(d.Queue!, ids, limit, dryRun, ct, repair is null ? null : new RepairSpec(repair.NewMessageId, repair.ContractVersion, repair.Payload));
        // Cancelled and capped scans leave named ids unprocessed; the admin reports missing ids itself (NotFound), so those are not Incomplete.
        return ReplayMapping.Build(
            r.DryRun, ids,
            r.Replayed.Select(m => ((string?)m.Message.MessageId, m.Target)),
            unreplayable: null,
            notFound: r.NotFound,
            failed: r.Failed is { } f ? (f.MessageId, f.Target, f.Error, f.OutcomeUnknown) : null,
            incomplete: r.Incomplete || r.Cancelled,
            failure: r.Failed?.Error,
            stoppedDetail: r.Cancelled ? "The replay was cancelled before this message was reached." : r.Incomplete ? "The scan limit was reached before this message was found." : "The replay stopped before this message was reached.");
    }

    internal static DashboardFailedMessageFields Map(FailedMessage m)
    {
        DateTimeOffset? failedAt = DateTimeOffset.TryParse(m.FailedAt, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var t) ? t : null;
        return new DashboardFailedMessageFields(
            MessageId: m.MessageId,
            OriginalDestination: m.OriginalQueue,
            Contract: m.Contract,
            ContractVersion: m.ContractVersion,
            SourceApplication: null,            // not in the failure headers
            ConsumerApplication: m.Consumer,
            FailureStage: m.Kind == "invalid" ? FailureStage.Validation : m.Kind == "error" ? FailureStage.ConsumerProcessing : null,
            NativeReason: m.Reason,
            NativeDescription: null,
            Diagnostics: m.Errors is { ValueKind: not JsonValueKind.Undefined and not JsonValueKind.Null } e ? e.GetRawText() : null,
            FirstFailedAt: null,                // RabbitMQ records one failure time
            LastFailedAt: failedAt,
            Attempts: null,                     // the retry header says retries, not attempts: not inferred
            CorrelationId: null,                // the admin summary does not carry these (replay still preserves them)
            CausationId: null,
            TraceParent: null,
            ReplayCount: m.ReplayCount,
            LastReplayedAt: null,
            ReplayedFrom: null,
            PayloadRetrievable: true,
            SizeBytes: m.SizeBytes,
            Payload: m.Payload);
    }
}
