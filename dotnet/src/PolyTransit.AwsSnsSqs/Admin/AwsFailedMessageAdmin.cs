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
/// Needs <c>sqs:GetQueueUrl</c>, <c>sqs:ReceiveMessage</c> and <c>sqs:ChangeMessageVisibility</c> (inspect; replay also <c>sqs:DeleteMessage</c> on the parking queue and <c>sqs:SendMessage</c> on the source queue) or <c>sqs:GetQueueAttributes</c> (count) on the parking queue; nothing is deleted. Replay (<c>ReplayEventsAsync</c>, <c>ReplayCommandsAsync</c>) republishes each message to its source queue and deletes the parked copy only after the send succeeded; purge is not offered.
/// A list taken while another operator holds the messages in flight can be incomplete: compare it with <c>CountEventsAsync</c>.
/// </summary>
public sealed class AwsFailedMessageAdmin : IDisposable
{
    public const string Provider = "aws-sns-sqs";
    public const int MaxLimit = 1000;

    private static readonly TimeSpan HoldFor = TimeSpan.FromSeconds(30);

    private readonly AmazonSQSClient _sqs;
    private readonly AwsSnsSqsOptions _options;
    private readonly Action<string> _audit;

    /// <param name="options">The same options as the transport.</param>
    /// <param name="audit">Receives one line per replayed message and per stop; defaults to nothing.</param>
    public AwsFailedMessageAdmin(AwsSnsSqsOptions options, Action<string>? audit = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _audit = audit ?? (_ => { });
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

    /// <summary>Replays parked messages of <paramref name="application"/>'s queue for the event <paramref name="contract"/> back into that queue (never the topic: a topic would fan them out to every application).</summary>
    public Task<ReplayReport> ReplayEventsAsync(string contract, string application, ReplayOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contract); ArgumentException.ThrowIfNullOrWhiteSpace(application);
        return ReplayAsync(AwsSnsSqsNames.QueueFor(_options.NamePrefix, application, contract), options ?? new ReplayOptions(), cancellationToken);
    }

    /// <summary>Replays parked commands of the queue of <paramref name="endpoint"/> for <paramref name="contract"/> back into that queue.</summary>
    public Task<ReplayReport> ReplayCommandsAsync(string endpoint, string contract, ReplayOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint); ArgumentException.ThrowIfNullOrWhiteSpace(contract);
        return ReplayAsync(AwsSnsSqsNames.CommandQueueFor(_options.NamePrefix, endpoint, contract), options ?? new ReplayOptions(), cancellationToken);
    }

    private async Task<ReplayReport> ReplayAsync(string queue, ReplayOptions options, CancellationToken ct)
    {
        if (options.Repair is not null && (options.DryRun || options.MessageIds is not { Count: 1 })) throw new ArgumentException("A repair names exactly one message and is never a dry run.", nameof(options));
        var wanted = options.MessageIds is { Count: > 0 } ids ? new HashSet<string>(ids, StringComparer.Ordinal) : null;
        var limit = wanted?.Count ?? options.Limit;
        if (limit is < 1 or > MaxLimit) throw new ArgumentOutOfRangeException(nameof(options), $"Limit (or the number of ids) must be between 1 and {MaxLimit}");
        if (options.MinInterval < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(options), "MinInterval must not be negative");
        var parkingUrl = await ParkingUrlAsync(queue, TransportCapabilities.FailedMessageReplay, ct);
        var parking = AwsSnsSqsNames.ParkingQueueFor(queue);
        string sourceUrl;
        try { sourceUrl = (await _sqs.GetQueueUrlAsync(queue, ct)).QueueUrl; }
        catch (QueueDoesNotExistException ex) { throw MissingSource(queue, ex); }
        catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Refusal(TransportCapabilities.FailedMessageReplay, "sqs:GetQueueUrl", queue, ex); }

        var replayed = new List<string>();
        var unreplayable = new List<string>();
        string? failure = null;
        string? failedId = null;   // the message whose copy was not accepted
        var outcomeUnknown = false;   // that send timed out: the copy may exist
        var incomplete = false;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var held = new List<Message>();   // received but not deleted (not selected, dry run, unreplayable, failed): released at the end
        var unhandled = new List<Message>();   // received in the current batch and not looked at yet: a refusal midway must not leave them hidden for the whole hold
        var scanned = 0;
        var startedAt = DateTimeOffset.UtcNow;   // a message that fails again and is parked after the run began is not this run's to replay (it would loop)
        try
        {
            var idle = 0;
            while (replayed.Count < limit && failure is null && idle < 2 && !ct.IsCancellationRequested)
            {
                if (scanned >= MaxLimit) { incomplete = true; break; }
                ReceiveMessageResponse response;
                try
                {
                    response = await _sqs.ReceiveMessageAsync(new ReceiveMessageRequest
                    {
                        QueueUrl = parkingUrl, MaxNumberOfMessages = wanted is null ? Math.Min(10, limit - replayed.Count) : 10, WaitTimeSeconds = 1, VisibilityTimeout = (int)HoldFor.TotalSeconds,
                        MessageSystemAttributeNames = ["ApproximateReceiveCount", "SentTimestamp"], MessageAttributeNames = ["All"],
                    }, ct);
                }
                catch (QueueDoesNotExistException ex) { throw Missing(parking, ex); }
                catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Refusal(TransportCapabilities.FailedMessageReplay, "sqs:ReceiveMessage", parking, ex); }
                var fresh = 0;
                unhandled.Clear();
                unhandled.AddRange(response.Messages ?? []);
                foreach (var m in unhandled.ToList())
                {
                    unhandled.Remove(m);
                    // Cancelling stops between messages: this one is released untouched and the run reports it as not done (a send already started is never interrupted).
                    if (ct.IsCancellationRequested) { held.Add(m); incomplete = true; continue; }
                    scanned++;
                    if (!seen.Add(m.MessageId)) { held.Add(m); continue; }
                    fresh++;
                    if (m.Attributes is not null && m.Attributes.TryGetValue("SentTimestamp", out var sent) && long.TryParse(sent, out var ms) && DateTimeOffset.FromUnixTimeMilliseconds(ms) > startedAt) { held.Add(m); continue; }
                    if (options.MinInterval > TimeSpan.Zero) await RenewAsync(parkingUrl, [m, .. unhandled]);   // the hold of this message and of the rest of the batch is renewed, so a long pause cannot expose them
                    var headers = ReadHeaders(m);
                    var id = headers?.GetValueOrDefault(MessageHeaders.MessageId) ?? m.MessageId;
                    if (failure is not null || replayed.Count >= limit) { held.Add(m); if (wanted is null) incomplete = true; continue; }
                    if (wanted is not null && !wanted.Contains(id)) { held.Add(m); continue; }
                    if (headers is null || !headers.ContainsKey(MessageHeaders.MessageId) || m.MessageAttributes?.GetValueOrDefault(AwsSnsSqsTransport.ParkedReasonAttribute)?.StringValue == "unrecognized")
                    { held.Add(m); unreplayable.Add(id); Audit($"replay skipped {queue} {id}: not a PolyTransit message (no readable headers with x-message-id)"); continue; }   // the consumer would only park it again
                    if (options.DryRun) { held.Add(m); replayed.Add(id); Audit($"replay dry-run {queue} {id}"); continue; }
                    try
                    {
                        await _sqs.SendMessageAsync(new SendMessageRequest
                        {
                            QueueUrl = sourceUrl, MessageBody = options.Repair?.Payload ?? m.Body,
                            MessageAttributes = new Dictionary<string, MessageAttributeValue> { [AwsSnsSqsTransport.HeadersAttribute] = new() { DataType = "String", StringValue = JsonSerializer.Serialize(options.Repair is null ? ReplayHeaders(headers, parking) : RepairHeaders(headers, options.Repair)) } },
                        }, CancellationToken.None);
                    }
                    catch (QueueDoesNotExistException ex) { held.Add(m); throw MissingSource(queue, ex); }
                    catch (AmazonServiceException ex) when (IsDenied(ex)) { held.Add(m); throw Refusal(TransportCapabilities.FailedMessageReplay, "sqs:SendMessage", queue, ex); }
                    catch (Exception ex)
                    {
                        // The send takes no token (a started send is never interrupted), so a cancellation here is the client's own timeout: the copy may have reached the queue.
                        failure = $"The copy of {id} was not accepted ({ex.GetType().Name}: {ex.Message}); the parked message stays and the replay stopped.";
                        failedId = id;
                        outcomeUnknown = ex is TimeoutException or OperationCanceledException || ex.InnerException is TimeoutException or OperationCanceledException;
                        Audit($"replay stopped {queue} {id}: {failure}");
                        held.Add(m);
                        continue;
                    }
                    try { await _sqs.DeleteMessageAsync(parkingUrl, m.ReceiptHandle, CancellationToken.None); }
                    catch (Exception ex)
                    {
                        // The copy is in the queue but the parked message could not be deleted: it reappears and a second run replays it again (a duplicate, which the inbox suppresses).
                        failure = $"The copy of {id} was accepted but the parked message could not be removed ({ex.GetType().Name}); running the replay again replays it again.";
                        Audit($"replay stopped {queue} {id}: {failure}");
                        replayed.Add(id);
                        held.Add(m);
                        continue;
                    }
                    replayed.Add(id);
                    Audit($"replayed {queue} {id}");
                    if (options.MinInterval > TimeSpan.Zero) await Task.Delay(options.MinInterval, ct);
                }
                idle = fresh == 0 ? idle + 1 : 0;
            }
        }
        catch (Exception ex) when (replayed.Count > 0 && !options.DryRun)
        {
            // Some messages are already gone from the parking queue: the caller must learn which, so this is a report, not an exception.
            // A cancellation the caller asked for is not a failure (the run is reported incomplete below).
            failure = ex is OperationCanceledException && ct.IsCancellationRequested ? null : $"The replay stopped after {replayed.Count} message(s): {ex.GetType().Name}: {ex.Message}";
            Audit($"replay stopped {queue}: {(failure ?? "cancelled")}");
        }
        finally { await ReleaseAsync(parkingUrl, [.. held, .. unhandled]); }
        if (ct.IsCancellationRequested) incomplete = true;   // a cancelled run did not do everything it was asked to
        if (wanted is null && replayed.Count >= limit && failure is null) incomplete = true;   // the limit stopped the run: more may remain
        return new ReplayReport(replayed, unreplayable, incomplete, failure, options.DryRun, failedId, outcomeUnknown);
    }

    private static Dictionary<string, string>? ReadHeaders(Message m)
    {
        if (m.MessageAttributes is null || !m.MessageAttributes.TryGetValue(AwsSnsSqsTransport.HeadersAttribute, out var a) || a.StringValue is not { Length: > 0 } json) return null;
        try { return JsonSerializer.Deserialize<Dictionary<string, string>>(json) is { } d ? new Dictionary<string, string>(d, StringComparer.OrdinalIgnoreCase) : null; }
        catch (JsonException) { return null; }
    }

    /// <summary>A repair is a new message: its own id and contract version, the correlation, causation, trace and source of the original kept, retry and failure state dropped, and no replay bookkeeping.</summary>
    internal static Dictionary<string, string> RepairHeaders(Dictionary<string, string> original, RepairSpec repair)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (key, value) in original)
            if (key is not (MessageHeaders.RetryCount or MessageHeaders.RetryReason or MessageHeaders.RetryTimestamp or MessageHeaders.ReplayCount or MessageHeaders.ReplayedAt or MessageHeaders.ReplayedFrom) && !key.StartsWith("x-error-", StringComparison.OrdinalIgnoreCase) && !key.StartsWith("x-invalid-", StringComparison.OrdinalIgnoreCase))
                headers[key] = value;
        headers[MessageHeaders.MessageId] = repair.NewMessageId;
        headers[MessageHeaders.ContractVersion] = repair.ContractVersion;
        return headers;
    }

    /// <summary>The canonical identity, correlation, causation, trace and source are kept; retry and failure state go, so the replay gets a full set of attempts.</summary>
    internal static Dictionary<string, string> ReplayHeaders(Dictionary<string, string> original, string replayedFrom)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (key, value) in original)
            if (key is not (MessageHeaders.RetryCount or MessageHeaders.RetryReason or MessageHeaders.RetryTimestamp) && !key.StartsWith("x-error-", StringComparison.OrdinalIgnoreCase) && !key.StartsWith("x-invalid-", StringComparison.OrdinalIgnoreCase))
                headers[key] = value;
        var earlier = original.TryGetValue(MessageHeaders.ReplayCount, out var n) && int.TryParse(n, out var c) ? c : 0;
        headers[MessageHeaders.ReplayCount] = (earlier + 1).ToString(System.Globalization.CultureInfo.InvariantCulture);
        headers[MessageHeaders.ReplayedAt] = DateTimeOffset.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture);
        headers[MessageHeaders.ReplayedFrom] = replayedFrom;
        return headers;
    }

    /// <summary>An audit sink that throws must not lose a replay that already happened.</summary>
    private void Audit(string line) { try { _audit(line); } catch (Exception) { /* the report still lists the message */ } }

    /// <summary>
    /// Messages SNS could not deliver to <paramref name="application"/>'s queue for the event <paramref name="contract"/> (the subscription's dead-letter queue, <c>&lt;queue&gt;__sdl</c>), stage <see cref="FailureStage.PublishToSubscription"/>:
    /// a different place from the parking queue, which holds what the consumer failed. Exists only with <see cref="AwsSnsSqsOptions.SubscriptionDeadLetterQueue"/>; <c>NativeReason</c> and <c>NativeDescription</c> are SNS's <c>ERROR_CODE</c> and <c>ERROR_MESSAGE</c> when present; a real SNS sends neither, so they are null there.
    /// Replay is not offered for these: the cause (the queue, its policy, its key) must be fixed first and the message re-published by its producer.
    /// </summary>
    public Task<IReadOnlyList<FailedMessageRecord>> InspectSubscriptionFailuresAsync(string contract, string application, int limit = 20, bool showPayload = false, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contract); ArgumentException.ThrowIfNullOrWhiteSpace(application);
        return InspectAsync(AwsSnsSqsNames.QueueFor(_options.NamePrefix, application, contract), application, limit, showPayload, cancellationToken, subscription: true);
    }

    /// <summary>An approximate count of the subscription's dead-letter queue (see <see cref="InspectSubscriptionFailuresAsync"/>).</summary>
    public Task<FailedMessageCount> CountSubscriptionFailuresAsync(string contract, string application, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contract); ArgumentException.ThrowIfNullOrWhiteSpace(application);
        return CountAsync(AwsSnsSqsNames.QueueFor(_options.NamePrefix, application, contract), cancellationToken, subscription: true);
    }

    private async Task<string> ParkingUrlAsync(string queue, TransportCapabilities capability, CancellationToken ct, bool subscription = false)
    {
        var parking = subscription ? AwsSnsSqsNames.SubscriptionDeadLetterQueueFor(queue) : AwsSnsSqsNames.ParkingQueueFor(queue);
        try { return (await _sqs.GetQueueUrlAsync(parking, ct)).QueueUrl; }
        catch (QueueDoesNotExistException ex) { throw Missing(parking, ex, subscription); }
        catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Refusal(capability, "sqs:GetQueueUrl", parking, ex); }
    }

    private async Task<IReadOnlyList<FailedMessageRecord>> InspectAsync(string queue, string consumer, int limit, bool showPayload, CancellationToken ct, bool subscription = false)
    {
        if (limit is < 1 or > MaxLimit) throw new ArgumentOutOfRangeException(nameof(limit), $"limit must be between 1 and {MaxLimit}");
        var url = await ParkingUrlAsync(queue, TransportCapabilities.FailedMessageInspect, ct, subscription);
        var parking = subscription ? AwsSnsSqsNames.SubscriptionDeadLetterQueueFor(queue) : AwsSnsSqsNames.ParkingQueueFor(queue);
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
                catch (QueueDoesNotExistException ex) { throw Missing(parking, ex, subscription); }
                catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Refusal(TransportCapabilities.FailedMessageInspect, "sqs:ReceiveMessage", parking, ex); }
                var fresh = 0;
                foreach (var m in response.Messages ?? [])
                {
                    held.Add(m);
                    if (!seen.Add(m.MessageId)) continue;
                    fresh++;
                    result.Add(Describe(m, queue, consumer, parking, showPayload, subscription));
                }
                idle = fresh == 0 ? idle + 1 : 0;
            }
        }
        finally { await ReleaseAsync(url, held); }
        return result;
    }

    /// <summary>Extends the hold of the given messages by another 30 seconds. A failure is harmless: a message whose hold lapsed fails its own send or delete and the run reports it.</summary>
    private async Task RenewAsync(string url, List<Message> held)
    {
        foreach (var chunk in held.Chunk(10))
        {
            try
            {
                await _sqs.ChangeMessageVisibilityBatchAsync(new ChangeMessageVisibilityBatchRequest
                {
                    QueueUrl = url,
                    Entries = chunk.Select((m, i) => new ChangeMessageVisibilityBatchRequestEntry { Id = i.ToString(System.Globalization.CultureInfo.InvariantCulture), ReceiptHandle = m.ReceiptHandle, VisibilityTimeout = (int)HoldFor.TotalSeconds }).ToList(),
                }, CancellationToken.None);
            }
            catch (Exception) { /* see above */ }
        }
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

    private async Task<FailedMessageCount> CountAsync(string queue, CancellationToken ct, bool subscription = false)
    {
        var url = await ParkingUrlAsync(queue, TransportCapabilities.FailedMessageCount, ct, subscription);
        var parking = subscription ? AwsSnsSqsNames.SubscriptionDeadLetterQueueFor(queue) : AwsSnsSqsNames.ParkingQueueFor(queue);
        try
        {
            var a = await _sqs.GetQueueAttributesAsync(new GetQueueAttributesRequest { QueueUrl = url, AttributeNames = ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"] }, ct);
            return new FailedMessageCount(a.ApproximateNumberOfMessages + a.ApproximateNumberOfMessagesNotVisible + a.ApproximateNumberOfMessagesDelayed, false, "sqs-approximate");
        }
        catch (QueueDoesNotExistException ex) { throw Missing(parking, ex, subscription); }
        catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Refusal(TransportCapabilities.FailedMessageCount, "sqs:GetQueueAttributes", parking, ex); }
    }

    /// <summary>Maps one parked or redriven message to the normalized record. Nothing is invented: a value the message does not carry is <c>null</c>.</summary>
    internal static FailedMessageRecord Describe(Message m, string queue, string consumer, string nativeAddress, bool showPayload, bool subscription = false)
    {
        string? Attribute(string name) => m.MessageAttributes is not null && m.MessageAttributes.TryGetValue(name, out var a) ? a.StringValue : null;
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (Attribute(AwsSnsSqsTransport.HeadersAttribute) is { Length: > 0 } json)
        {
            try { headers = new Dictionary<string, string>(JsonSerializer.Deserialize<Dictionary<string, string>>(json) ?? headers, StringComparer.OrdinalIgnoreCase); } catch (JsonException) { /* an unreadable header attribute: show what the queue itself says */ }
        }
        string? H(string key) => headers.GetValueOrDefault(key);
        DateTimeOffset? Time(string key) => DateTimeOffset.TryParse(H(key), System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal, out var t) ? t : null;

        var reason = subscription ? Attribute("ERROR_CODE") : Attribute(AwsSnsSqsTransport.ParkedReasonAttribute);   // read when SNS names why it could not deliver (a real SNS does not)
        var invalid = reason == "invalid";
        FailureStage? stage = subscription ? FailureStage.PublishToSubscription : reason switch { "invalid" => FailureStage.Validation, "fault" => FailureStage.ConsumerProcessing, "unrecognized" => null, null => FailureStage.ConsumerProcessing, _ => null };   // no reason: SQS moved it at maxReceiveCount, which only a consumer that never finished can cause
        var receives = m.Attributes is not null && m.Attributes.TryGetValue("ApproximateReceiveCount", out var rc) ? rc : null;
        var body = m.Body ?? "";
        return new FailedMessageRecord(
            MessageId: H(MessageHeaders.MessageId) ?? m.MessageId,
            Contract: H(MessageHeaders.MessageType),
            ContractVersion: H(MessageHeaders.ContractVersion),
            SourceApplication: H(MessageHeaders.Source),
            ConsumerApplication: subscription ? consumer : H(invalid ? MessageHeaders.InvalidConsumer : MessageHeaders.ErrorConsumer) ?? (reason is "fault" or "invalid" ? consumer : null),   // the subscription is that application's, whether or not the message was ever delivered
            OriginalDestination: queue,
            FailureStage: stage,
            Provider: Provider,
            NativeAddress: nativeAddress,
            FirstFailedAt: null,
            LastFailedAt: Time(invalid ? MessageHeaders.InvalidTimestamp : MessageHeaders.ErrorTimestamp),   // a redriven message has none: SQS gives no move time
            Attempts: null,   // ApproximateReceiveCount counts every inspection too, so it is shown as a diagnostic instead
            NativeReason: reason,
            NativeDescription: subscription ? Attribute("ERROR_MESSAGE") : Attribute(AwsSnsSqsTransport.ParkedDetailAttribute),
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

    private static TransportResourceMissingException MissingSource(string queue, Exception inner) =>
        new(queue, $"The SQS source queue '{queue}' does not exist, so there is nowhere to replay to; the parked messages are untouched. {inner.Message}", inner);

    private static TransportResourceMissingException Missing(string queue, Exception inner, bool subscription = false) =>
        new(queue, subscription
            ? $"The subscription dead-letter queue '{queue}' does not exist: SubscriptionDeadLetterQueue was never enabled for this queue, so messages SNS could not deliver are not captured at all (docs/aws-sns-sqs.md). {inner.Message}"
            : $"The SQS parking queue '{queue}' does not exist, so it has no failed messages to show. {inner.Message}", inner);

    public void Dispose() => _sqs.Dispose();
}

/// <summary>What a replay run does.</summary>
/// <param name="MessageIds">Replay only these PolyTransit message ids; empty means any parked messages.</param>
/// <param name="Limit">The most messages one run replays (1 to 1000); ignored when <paramref name="MessageIds"/> names the messages.</param>
/// <param name="DryRun">List what would be replayed; nothing is sent or deleted. SQS has no peek, so the messages are received and released, which raises their receive count.</param>
/// <param name="MinInterval">Pause after each replayed message, to bound the rate (default none).</param>
/// <param name="Repair">Send the named message (exactly one id) with this content instead of its own, as a new message (US-014). Not with a dry run.</param>
public sealed record ReplayOptions(IReadOnlyCollection<string>? MessageIds = null, int Limit = 10, bool DryRun = false, TimeSpan MinInterval = default, RepairSpec? Repair = null);

/// <summary>
/// A repair: the copy that is sent carries this content instead of the original's, as a new message. The original is settled only after the copy was accepted, exactly as in a replay.
/// </summary>
/// <param name="NewMessageId">The id of the new message (never the original's).</param>
/// <param name="ContractVersion">The contract version the new content was validated against (<c>x-contract-version</c>).</param>
/// <param name="Payload">The new body, UTF-8 JSON.</param>
public sealed record RepairSpec(string NewMessageId, string ContractVersion, string Payload);


/// <summary>The outcome of a replay run. <see cref="Failure"/> is set when the run stopped early; callers should treat that as a failed run.</summary>
/// <param name="MessageIds">PolyTransit ids replayed (or, in a dry run, that would be).</param>
/// <param name="Unreplayable">Ids left in the parking queue because they carry no readable <c>polytransit-headers</c> (an <c>unrecognized</c> message): replaying them would only park them again.</param>
/// <param name="Incomplete">More messages may remain than this run was allowed to take.</param>
/// <param name="Failure">Why the run stopped, or null.</param>
/// <param name="DryRun">Nothing was sent or deleted.</param>
/// <param name="FailedMessageId">The message whose copy the broker did not accept (it stays parked), when the run stopped on that.</param>
/// <param name="OutcomeUnknown">The send of <see cref="FailedMessageId"/> timed out: the copy may exist, so a duplicate is possible.</param>
public sealed record ReplayReport(IReadOnlyList<string> MessageIds, IReadOnlyList<string> Unreplayable, bool Incomplete, string? Failure, bool DryRun, string? FailedMessageId = null, bool OutcomeUnknown = false);
