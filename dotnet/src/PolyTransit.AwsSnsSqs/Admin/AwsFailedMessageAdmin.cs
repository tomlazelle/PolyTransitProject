using System.Text.Json;
using Amazon;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using PolyTransit.Messages;
using PolyTransit.Transport;

namespace PolyTransit.AwsSnsSqs.Admin;

/// <summary>
/// Inspection of failed messages on AWS SQS (docs/failed-messages-design.md): lists and counts a queue's parking queue (<c>&lt;queue&gt;__dlq</c>), which holds both the messages PolyTransit parked
/// (<c>polytransit-parked-reason</c> <c>fault</c>, <c>invalid</c>, <c>unrecognized</c>) and those SQS moved there itself at <c>maxReceiveCount</c> (no reason attribute).
/// <b>SQS has no peek</b>: inspecting receives the messages and gives them back at once, so it is not strictly read-only: each inspection raises SQS's <c>ApproximateReceiveCount</c> of the messages it shows (which is why that number is
/// reported as a diagnostic and never as <c>Attempts</c>), and the messages are invisible to others only for the length of the call. A crash mid-call cannot lose anything: they reappear when the 30-second visibility timeout ends.
/// Needs <c>sqs:GetQueueUrl</c>, <c>sqs:ReceiveMessage</c> and <c>sqs:ChangeMessageVisibility</c> (inspect) or <c>sqs:GetQueueAttributes</c> (count) on the parking queue; nothing is deleted. Replay is not part of this class.
/// A list taken while another operator holds the messages in flight can be incomplete: compare it with <c>CountEventsAsync</c>.
/// </summary>
public sealed class AwsFailedMessageAdmin : IDisposable
{
    public const string Provider = "aws-sns-sqs";
    public const int MaxLimit = 1000;

    private static readonly TimeSpan HoldFor = TimeSpan.FromSeconds(30);

    private readonly AmazonSQSClient _sqs;
    private readonly AwsSnsSqsOptions _options;

    public AwsFailedMessageAdmin(AwsSnsSqsOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _options = options;
        var region = options.Region is { Length: > 0 } r ? r : options.ServiceUrl is { Length: > 0 } ? "us-east-1"
            : FallbackRegionFactory.GetRegionEndpoint()?.SystemName ?? throw new InvalidOperationException("No AWS region: set AwsSnsSqsOptions.Region or the AWS_REGION environment variable.");
        var config = options.ServiceUrl is { Length: > 0 } url
            ? new AmazonSQSConfig { ServiceURL = url, AuthenticationRegion = region, Timeout = options.OperationTimeout, MaxErrorRetry = options.MaxRetries }
            : new AmazonSQSConfig { RegionEndpoint = RegionEndpoint.GetBySystemName(region), Timeout = options.OperationTimeout, MaxErrorRetry = options.MaxRetries };
        _sqs = options.Credentials is { } credentials ? new AmazonSQSClient(credentials, config) : new AmazonSQSClient(config);
    }

    /// <summary>Failed messages of <paramref name="application"/>'s queue for the event <paramref name="contract"/>, in the order SQS returns them (not guaranteed).</summary>
    public Task<IReadOnlyList<FailedMessageRecord>> InspectEventsAsync(string contract, string application, int limit = 20, bool showPayload = false, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contract); ArgumentException.ThrowIfNullOrWhiteSpace(application);
        var queue = AwsSnsSqsNames.QueueFor(_options.NamePrefix, application, contract);
        return InspectAsync(queue, application, limit, showPayload, cancellationToken);
    }

    /// <summary>Failed commands of the queue of <paramref name="endpoint"/> for <paramref name="contract"/>.</summary>
    public Task<IReadOnlyList<FailedMessageRecord>> InspectCommandsAsync(string endpoint, string contract, int limit = 20, bool showPayload = false, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint); ArgumentException.ThrowIfNullOrWhiteSpace(contract);
        var queue = AwsSnsSqsNames.CommandQueueFor(_options.NamePrefix, endpoint, contract);
        return InspectAsync(queue, endpoint, limit, showPayload, cancellationToken);
    }

    /// <summary>An approximate count (SQS gives no exact one) of the parking queue of <paramref name="application"/>'s queue for <paramref name="contract"/>.</summary>
    public Task<FailedMessageCount> CountEventsAsync(string contract, string application, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contract); ArgumentException.ThrowIfNullOrWhiteSpace(application);
        return CountAsync(AwsSnsSqsNames.QueueFor(_options.NamePrefix, application, contract), cancellationToken);
    }

    public Task<FailedMessageCount> CountCommandsAsync(string endpoint, string contract, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint); ArgumentException.ThrowIfNullOrWhiteSpace(contract);
        return CountAsync(AwsSnsSqsNames.CommandQueueFor(_options.NamePrefix, endpoint, contract), cancellationToken);
    }

    private async Task<string> ParkingUrlAsync(string queue, TransportCapabilities capability, CancellationToken ct)
    {
        var parking = AwsSnsSqsNames.ParkingQueueFor(queue);
        try { return (await _sqs.GetQueueUrlAsync(parking, ct)).QueueUrl; }
        catch (QueueDoesNotExistException ex) { throw Missing(parking, ex); }
        catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Refusal(capability, "sqs:GetQueueUrl", parking, ex); }
    }

    private async Task<IReadOnlyList<FailedMessageRecord>> InspectAsync(string queue, string consumer, int limit, bool showPayload, CancellationToken ct)
    {
        if (limit is < 1 or > MaxLimit) throw new ArgumentOutOfRangeException(nameof(limit), $"limit must be between 1 and {MaxLimit}");
        var url = await ParkingUrlAsync(queue, TransportCapabilities.FailedMessageInspect, ct);
        var parking = AwsSnsSqsNames.ParkingQueueFor(queue);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var held = new List<Message>();
        var result = new List<FailedMessageRecord>();
        try
        {
            var idle = 0;
            while (result.Count < limit && idle < 2)
            {
                ReceiveMessageResponse response;
                try
                {
                    response = await _sqs.ReceiveMessageAsync(new ReceiveMessageRequest
                    {
                        QueueUrl = url, MaxNumberOfMessages = Math.Min(10, limit - result.Count), WaitTimeSeconds = 1, VisibilityTimeout = (int)HoldFor.TotalSeconds,
                        MessageSystemAttributeNames = ["ApproximateReceiveCount", "SentTimestamp"], MessageAttributeNames = ["All"],
                    }, ct);
                }
                catch (QueueDoesNotExistException ex) { throw Missing(parking, ex); }
                catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Refusal(TransportCapabilities.FailedMessageInspect, "sqs:ReceiveMessage", parking, ex); }
                var fresh = 0;
                foreach (var m in response.Messages ?? [])
                {
                    held.Add(m);
                    if (!seen.Add(m.MessageId)) continue;
                    fresh++;
                    result.Add(Describe(m, queue, consumer, parking, showPayload));
                }
                idle = fresh == 0 ? idle + 1 : 0;
            }
        }
        finally { await ReleaseAsync(url, held); }
        return result;
    }

    /// <summary>Makes every message visible again at once. A failure here, or an entry the batch reports as failed because its hold already expired, is harmless: the visibility timeout frees the message within 30 seconds.</summary>
    private async Task ReleaseAsync(string url, List<Message> held)
    {
        foreach (var chunk in held.Chunk(10))
        {
            try
            {
                await _sqs.ChangeMessageVisibilityBatchAsync(new ChangeMessageVisibilityBatchRequest
                {
                    QueueUrl = url,
                    Entries = chunk.Select((m, i) => new ChangeMessageVisibilityBatchRequestEntry { Id = i.ToString(System.Globalization.CultureInfo.InvariantCulture), ReceiptHandle = m.ReceiptHandle, VisibilityTimeout = 0 }).ToList(),
                }, CancellationToken.None);
            }
            catch (Exception) { /* the messages reappear when the visibility timeout ends */ }
        }
    }

    private async Task<FailedMessageCount> CountAsync(string queue, CancellationToken ct)
    {
        var url = await ParkingUrlAsync(queue, TransportCapabilities.FailedMessageCount, ct);
        var parking = AwsSnsSqsNames.ParkingQueueFor(queue);
        try
        {
            var a = await _sqs.GetQueueAttributesAsync(new GetQueueAttributesRequest { QueueUrl = url, AttributeNames = ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"] }, ct);
            return new FailedMessageCount(a.ApproximateNumberOfMessages + a.ApproximateNumberOfMessagesNotVisible + a.ApproximateNumberOfMessagesDelayed, false, "sqs-approximate");
        }
        catch (QueueDoesNotExistException ex) { throw Missing(parking, ex); }
        catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Refusal(TransportCapabilities.FailedMessageCount, "sqs:GetQueueAttributes", parking, ex); }
    }

    /// <summary>Maps one parked or redriven message to the normalized record. Nothing is invented: a value the message does not carry is <c>null</c>.</summary>
    internal static FailedMessageRecord Describe(Message m, string queue, string consumer, string nativeAddress, bool showPayload)
    {
        string? Attribute(string name) => m.MessageAttributes is not null && m.MessageAttributes.TryGetValue(name, out var a) ? a.StringValue : null;
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (Attribute(AwsSnsSqsTransport.HeadersAttribute) is { Length: > 0 } json)
        {
            try { headers = new Dictionary<string, string>(JsonSerializer.Deserialize<Dictionary<string, string>>(json) ?? headers, StringComparer.OrdinalIgnoreCase); } catch (JsonException) { /* an unreadable header attribute: show what the queue itself says */ }
        }
        string? H(string key) => headers.GetValueOrDefault(key);
        DateTimeOffset? Time(string key) => DateTimeOffset.TryParse(H(key), System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal, out var t) ? t : null;

        var reason = Attribute(AwsSnsSqsTransport.ParkedReasonAttribute);
        var invalid = reason == "invalid";
        FailureStage? stage = reason switch { "invalid" => FailureStage.Validation, "fault" => FailureStage.ConsumerProcessing, "unrecognized" => null, null => FailureStage.ConsumerProcessing, _ => null };   // no reason: SQS moved it at maxReceiveCount, which only a consumer that never finished can cause
        var receives = m.Attributes is not null && m.Attributes.TryGetValue("ApproximateReceiveCount", out var rc) ? rc : null;
        var body = m.Body ?? "";
        return new FailedMessageRecord(
            MessageId: H(MessageHeaders.MessageId) ?? m.MessageId,
            Contract: H(MessageHeaders.MessageType),
            ContractVersion: H(MessageHeaders.ContractVersion),
            SourceApplication: H(MessageHeaders.Source),
            ConsumerApplication: H(invalid ? MessageHeaders.InvalidConsumer : MessageHeaders.ErrorConsumer) ?? (reason is "fault" or "invalid" ? consumer : null),
            OriginalDestination: queue,
            FailureStage: stage,
            Provider: Provider,
            NativeAddress: nativeAddress,
            FirstFailedAt: null,
            LastFailedAt: Time(invalid ? MessageHeaders.InvalidTimestamp : MessageHeaders.ErrorTimestamp),   // a redriven message has none: SQS gives no move time
            Attempts: null,   // ApproximateReceiveCount counts every inspection too, so it is shown as a diagnostic instead
            NativeReason: reason,
            NativeDescription: Attribute(AwsSnsSqsTransport.ParkedDetailAttribute),
            Diagnostics: DiagnosticsFor(invalid ? H(MessageHeaders.InvalidErrors) : null, receives, showPayload),
            CorrelationId: H(MessageHeaders.CorrelationId),
            CausationId: H(MessageHeaders.CausationId),
            TraceParent: H(MessageHeaders.TraceParent),
            ReplayCount: int.TryParse(H(MessageHeaders.ReplayCount), out var n) ? n : 0,
            LastReplayedAt: Time(MessageHeaders.ReplayedAt),
            ReplayedFrom: H(MessageHeaders.ReplayedFrom),
            PayloadRetrievable: true,
            SizeBytes: System.Text.Encoding.UTF8.GetByteCount(body),
            Payload: showPayload ? body : null);
    }

    private static string? DiagnosticsFor(string? invalidErrors, string? receiveCount, bool showPayload)
    {
        string? errors = invalidErrors;
        if (errors is not null && !showPayload)
        {
            try
            {
                using var doc = JsonDocument.Parse(errors);   // the validation text can quote payload values: only the failing paths are shown
                errors = doc.RootElement.ValueKind != JsonValueKind.Array ? null
                    : JsonSerializer.Serialize(doc.RootElement.EnumerateArray().Select(e => e.ValueKind == JsonValueKind.Object && e.TryGetProperty("path", out var p) && p.ValueKind == JsonValueKind.String ? p.GetString() : null).Where(p => p is not null).Select(p => new { path = p }));
            }
            catch (JsonException) { errors = null; }
        }
        var parts = new List<string>();
        if (errors is not null) parts.Add(errors);
        if (receiveCount is not null) parts.Add($"sqs-approximate-receive-count={receiveCount} (includes inspections)");
        return parts.Count == 0 ? null : string.Join("; ", parts);
    }

    private static bool IsDenied(AmazonServiceException ex) =>
        ex.ErrorCode is "AccessDenied" or "AccessDeniedException" or "AuthorizationError" || ex.StatusCode == System.Net.HttpStatusCode.Forbidden;   // bad or expired credentials are not a missing permission: they surface as themselves

    private static UnsupportedTransportCapabilityException Refusal(TransportCapabilities capability, string permission, string queue, Exception inner) =>
        new(Provider, capability, $"Not allowed to use '{queue}': the principal needs {permission} on it ({inner.GetType().Name}).");

    private static TransportResourceMissingException Missing(string queue, Exception inner) =>
        new(queue, $"The SQS parking queue '{queue}' does not exist, so it has no failed messages to show. {inner.Message}", inner);

    public void Dispose() => _sqs.Dispose();
}
