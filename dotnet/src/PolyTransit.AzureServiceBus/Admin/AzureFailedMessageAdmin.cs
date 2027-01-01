using System.Text;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using PolyTransit.Messages;
using PolyTransit.Transport;

namespace PolyTransit.AzureServiceBus.Admin;

/// <summary>Which dead-letter sub-queue to read.</summary>
public enum FailedMessageSource
{
    /// <summary>The entity's dead-letter queue (consumer faults, invalid messages, max delivery count): where PolyTransit parks failures.</summary>
    DeadLetter,

    /// <summary>The entity's transfer dead-letter queue (messages the broker could not forward from this entity to another).</summary>
    TransferDeadLetter,
}

/// <summary>
/// Read-only inspection of failed messages on Azure Service Bus (docs/failed-messages-design.md): lists and counts the dead-letter queue of a subscription (events) or a command queue, using
/// <i>peek</i>, so nothing is locked, delivered again or removed. Events live on <c>topic = contract</c>, <c>subscription = application</c>; commands on <c>&lt;endpoint&gt;/&lt;contract&gt;._command</c>.
/// Receiving needs the <i>Azure Service Bus Data Receiver</i> role (Listen). An exact count from the management API needs Manage rights; without them the count is made by peeking and says so.
/// Replay (<c>ReplayEventsAsync</c>, <c>ReplayCommandsAsync</c>) settles the dead-letter message only after the broker accepted the copy; purge is reserved and not implemented.
/// </summary>
public sealed class AzureFailedMessageAdmin : IAsyncDisposable
{
    public const string Provider = "azure-service-bus";
    public const int MaxLimit = 1000;

    /// <summary>The most messages a count scans when it has to peek (no management API).</summary>
    public const int MaxCountScan = 10_000;

    private const int Page = 250;

    private readonly ServiceBusClient _client;
    private readonly ServiceBusAdministrationClient? _admin;

    private readonly Action<string> _audit;

    /// <param name="options">Connection and timeouts.</param>
    /// <param name="audit">Receives one line per replayed message and per replay stop (who and when are the host's to add); defaults to nothing.</param>
    public AzureFailedMessageAdmin(AzureServiceBusOptions options, Action<string>? audit = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _audit = audit ?? (_ => { });
        options.Validate();
        var clientOptions = new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = options.MaxRetries, TryTimeout = options.OperationTimeout, Mode = ServiceBusRetryMode.Exponential },
            Identifier = "polytransit-admin",
        };
        if (options.ConnectionString is { Length: > 0 } cs)
        {
            _client = new ServiceBusClient(cs, clientOptions);
            if (options.UseManagementApi) _admin = new ServiceBusAdministrationClient(cs);
        }
        else if (options.FullyQualifiedNamespace is { Length: > 0 } ns && options.Credential is not null)
        {
            _client = new ServiceBusClient(ns, options.Credential, clientOptions);
            if (options.UseManagementApi) _admin = new ServiceBusAdministrationClient(ns, options.Credential);
        }
        else throw new ArgumentException("Set either ConnectionString or FullyQualifiedNamespace with a Credential.", nameof(options));
    }

    /// <summary>Failed messages of <paramref name="application"/>'s subscription to the event <paramref name="contract"/>, oldest first.</summary>
    public Task<IReadOnlyList<FailedMessageRecord>> InspectEventsAsync(string contract, string application, int limit = 20, bool showPayload = false,
        FailedMessageSource source = FailedMessageSource.DeadLetter, CancellationToken cancellationToken = default)
    {
        var topic = AzureServiceBusNames.TopicFor(contract);
        var subscription = AzureServiceBusNames.SubscriptionFor(application);
        return PeekAsync(client => client.CreateReceiver(topic, subscription, ReceiverOptions(source)), $"{topic}/Subscriptions/{subscription}", Native($"{topic}/Subscriptions/{subscription}", source), limit, showPayload, source, cancellationToken);
    }

    /// <summary>Failed messages of the command queue of <paramref name="endpoint"/> for <paramref name="contract"/>, oldest first.</summary>
    public Task<IReadOnlyList<FailedMessageRecord>> InspectCommandsAsync(string endpoint, string contract, int limit = 20, bool showPayload = false,
        FailedMessageSource source = FailedMessageSource.DeadLetter, CancellationToken cancellationToken = default)
    {
        var queue = AzureServiceBusNames.CommandQueueFor(endpoint, contract);
        return PeekAsync(client => client.CreateReceiver(queue, ReceiverOptions(source)), queue, Native(queue, source), limit, showPayload, source, cancellationToken);
    }

    /// <summary>How many failed messages <paramref name="application"/>'s subscription to <paramref name="contract"/> holds.</summary>
    public async Task<FailedMessageCount> CountEventsAsync(string contract, string application, FailedMessageSource source = FailedMessageSource.DeadLetter, CancellationToken cancellationToken = default)
    {
        var topic = AzureServiceBusNames.TopicFor(contract);
        var subscription = AzureServiceBusNames.SubscriptionFor(application);
        if (_admin is not null)
        {
            try
            {
                var props = (await _admin.GetSubscriptionRuntimePropertiesAsync(topic, subscription, cancellationToken)).Value;
                return new FailedMessageCount(source == FailedMessageSource.DeadLetter ? props.DeadLetterMessageCount : props.TransferDeadLetterMessageCount, true, "management-api");
            }
            catch (Exception ex) when (IsRefused(ex)) { throw Refusal(TransportCapabilities.FailedMessageCount, "Counting with the management API needs Manage rights on the namespace; set UseManagementApi = false to count by peeking.", ex); }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { throw Missing(ex, $"{topic}/Subscriptions/{subscription}"); }
        }
        return await CountByPeekAsync(client => client.CreateReceiver(topic, subscription, ReceiverOptions(source)), $"{topic}/Subscriptions/{subscription}", cancellationToken);
    }

    /// <summary>How many failed messages the command queue of <paramref name="endpoint"/> for <paramref name="contract"/> holds.</summary>
    public async Task<FailedMessageCount> CountCommandsAsync(string endpoint, string contract, FailedMessageSource source = FailedMessageSource.DeadLetter, CancellationToken cancellationToken = default)
    {
        var queue = AzureServiceBusNames.CommandQueueFor(endpoint, contract);
        if (_admin is not null)
        {
            try
            {
                var props = (await _admin.GetQueueRuntimePropertiesAsync(queue, cancellationToken)).Value;
                return new FailedMessageCount(source == FailedMessageSource.DeadLetter ? props.DeadLetterMessageCount : props.TransferDeadLetterMessageCount, true, "management-api");
            }
            catch (Exception ex) when (IsRefused(ex)) { throw Refusal(TransportCapabilities.FailedMessageCount, "Counting with the management API needs Manage rights on the namespace; set UseManagementApi = false to count by peeking.", ex); }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { throw Missing(ex, queue); }
        }
        return await CountByPeekAsync(client => client.CreateReceiver(queue, ReceiverOptions(source)), queue, cancellationToken);
    }

    /// <summary>Replays dead-lettered messages of <paramref name="application"/>'s subscription to the event <paramref name="contract"/>: each goes back to the topic addressed to that application only.</summary>
    public Task<ReplayReport> ReplayEventsAsync(string contract, string application, ReplayOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contract); ArgumentException.ThrowIfNullOrWhiteSpace(application);
        var topic = AzureServiceBusNames.TopicFor(contract);
        var subscription = AzureServiceBusNames.SubscriptionFor(application);
        return ReplayAsync(c => c.CreateReceiver(topic, subscription, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter }), topic, application, $"{topic}/Subscriptions/{subscription}", options ?? new ReplayOptions(), cancellationToken);
    }

    /// <summary>Replays dead-lettered commands of the queue of <paramref name="endpoint"/> for <paramref name="contract"/> back into that queue.</summary>
    public Task<ReplayReport> ReplayCommandsAsync(string endpoint, string contract, ReplayOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint); ArgumentException.ThrowIfNullOrWhiteSpace(contract);
        var queue = AzureServiceBusNames.CommandQueueFor(endpoint, contract);
        return ReplayAsync(c => c.CreateReceiver(queue, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter }), queue, null, queue, options ?? new ReplayOptions(), cancellationToken);
    }

    private async Task<ReplayReport> ReplayAsync(Func<ServiceBusClient, ServiceBusReceiver> open, string sendTo, string? targetApplication, string entity, ReplayOptions options, CancellationToken ct)
    {
        if (options.Repair is not null && (options.DryRun || options.MessageIds is not { Count: 1 })) throw new ArgumentException("A repair names exactly one message and is never a dry run.", nameof(options));
        var wanted = options.MessageIds is { Count: > 0 } ids ? new HashSet<string>(ids, StringComparer.Ordinal) : null;
        var limit = wanted?.Count ?? options.Limit;   // naming ids takes exactly those, whatever Limit says
        if (limit is < 1 or > MaxLimit) throw new ArgumentOutOfRangeException(nameof(options), $"Limit (or the number of ids) must be between 1 and {MaxLimit}");
        var replayed = new List<string>();
        string? failure = null;
        string? failedId = null;   // the message whose copy was not accepted
        var outcomeUnknown = false;   // that send timed out: the copy may exist
        var incomplete = false;
        await using var receiver = open(_client);
        try
        {
            if (options.DryRun)
            {
                // Peek: a dry run takes no lock and changes no delivery count. It reaches as far as a real run would (the scan cap) and reports Incomplete by the same rule.
                long from = 0;
                var peekedCount = 0;
                while (replayed.Count < limit)
                {
                    if (peekedCount >= MaxLimit) { incomplete = true; break; }
                    var peeked = await receiver.PeekMessagesAsync(Math.Min(Page, MaxLimit - peekedCount), from, ct);
                    if (peeked.Count == 0) break;
                    peekedCount += peeked.Count;
                    foreach (var m in peeked)
                    {
                        from = m.SequenceNumber + 1;
                        var id = IdOf(m);
                        if (wanted is not null && !wanted.Contains(id)) continue;
                        if (replayed.Count >= limit) { incomplete = true; break; }
                        replayed.Add(id);
                        Audit($"replay dry-run {entity} {id}");
                    }
                    if (incomplete) break;
                }
                if (wanted is null && replayed.Count >= limit) incomplete = true;   // the limit stopped the run: more may remain
                return new ReplayReport(replayed, incomplete, null, true);
            }

            await using var sender = _client.CreateSender(sendTo);
            var scanned = 0;
            var seen = new HashSet<long>();
            var held = new List<ServiceBusReceivedMessage>();   // locked but not replayed: kept locked so the next receive moves on, released at the end
            var unhandled = new List<ServiceBusReceivedMessage>();   // received in the current batch and not looked at yet: a refusal midway must not leave them locked
            try
            {
                while (replayed.Count < limit && failure is null && !ct.IsCancellationRequested)
                {
                    if (scanned >= MaxLimit) { incomplete = true; break; }
                    // Never receive more than the run may still take, so nothing is locked only to be put back (selecting by id is the exception: the others are released).
                    var batch = await receiver.ReceiveMessagesAsync(Math.Min(Page, Math.Min(wanted is null ? limit - replayed.Count : MaxLimit, MaxLimit - scanned)), TimeSpan.FromSeconds(2), ct);
                    if (batch.Count == 0) break;   // nothing more is available; messages locked by another operator are not returned, so they are skipped
                    scanned += batch.Count;
                    var repeated = false;
                    unhandled.Clear();
                    unhandled.AddRange(batch);
                    foreach (var original in batch)
                    {
                        unhandled.Remove(original);
                        // Cancelling stops between messages: this one is released untouched and the run reports it as not done (a send already started is never interrupted).
                        if (ct.IsCancellationRequested) { held.Add(original); incomplete = true; continue; }
                        if (!seen.Add(original.SequenceNumber)) { repeated = true; held.Add(original); continue; }
                        var id = IdOf(original);
                        if (failure is not null || replayed.Count >= limit || (wanted is not null && !wanted.Contains(id))) { held.Add(original); continue; }
                        try { await sender.SendMessageAsync(BuildCopy(original, targetApplication, entity, options.Repair), CancellationToken.None); }
                        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { held.Add(original); throw MissingDestination(sendTo, ex); }
                        catch (Exception ex) when (IsRefused(ex)) { held.Add(original); throw; }
                        catch (Exception ex) when (ex is not OperationCanceledException && !IsRefused(ex) && ex is not ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound })
                        {
                            failure = $"The copy of {id} was not accepted ({ex.GetType().Name}: {ex.Message}); the original stays in the dead-letter queue and the replay stopped.";
                            failedId = id;
                            outcomeUnknown = ex is TimeoutException or ServiceBusException { Reason: ServiceBusFailureReason.ServiceTimeout or ServiceBusFailureReason.ServiceCommunicationProblem };
                            Audit($"replay stopped {entity} {id}: {failure}");
                            held.Add(original);
                            continue;
                        }
                        try { await receiver.CompleteMessageAsync(original, CancellationToken.None); }
                        catch (Exception ex)
                        {
                            // The copy was accepted but the original could not be settled (lock lost): a duplicate is possible, which at-least-once delivery and the inbox tolerate. Stop so an operator looks.
                            failure = $"The copy of {id} was accepted but the original could not be removed ({ex.GetType().Name}); running the replay again replays it again.";
                            Audit($"replay stopped {entity} {id}: {failure}");
                            replayed.Add(id);
                            held.Add(original);
                            continue;
                        }
                        replayed.Add(id);
                        Audit($"replayed {entity} {id}");
                    }
                    if (repeated) break;
                }
            }
            finally
            {
                foreach (var m in held.Concat(unhandled)) { try { await receiver.AbandonMessageAsync(m, cancellationToken: CancellationToken.None); } catch (Exception) { /* the lock expired or the link closed: the message is free again */ } }
            }
        }
        catch (Exception ex) when ((IsRefused(ex) || ex is TransportResourceMissingException || ex is OperationCanceledException || ex is ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound }) && replayed.Count > 0 && !options.DryRun)
        {
            // Some messages are already gone from the dead-letter queue: the caller must learn which, so this is a report, not an exception.
            // A cancellation the caller asked for is not a failure, but the run did not do everything it was asked to.
            var cancelledByCaller = ex is OperationCanceledException && ct.IsCancellationRequested;
            failure = cancelledByCaller ? null : $"The replay stopped after {replayed.Count} message(s): {ex.GetType().Name}: {ex.Message}";
            Audit($"replay stopped {entity}: {(failure ?? "cancelled")}");
            return new ReplayReport(replayed, cancelledByCaller, failure, false);
        }
        catch (Exception ex) when (IsRefused(ex)) { throw Refusal(TransportCapabilities.FailedMessageReplay, "Replaying needs receive rights on the dead-letter queue and send rights on the destination (the Azure Service Bus Data Receiver and Data Sender roles).", ex); }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { throw Missing(ex, entity); }
        if (ct.IsCancellationRequested) incomplete = true;   // a cancelled run did not do everything it was asked to
        if (wanted is null && replayed.Count >= limit && failure is null) incomplete = true;   // the limit stopped the run: more may remain (naming ids is complete when they were handled)
        return new ReplayReport(replayed, incomplete, failure, false, failedId, outcomeUnknown);
    }

    private static string IdOf(ServiceBusReceivedMessage m) => m.ApplicationProperties.TryGetValue(MessageHeaders.MessageId, out var v) && v?.ToString() is { Length: > 0 } text ? text : m.MessageId;

    /// <summary>An audit sink that throws must not lose a replay that already happened.</summary>
    private void Audit(string line) { try { _audit(line); } catch (Exception) { /* the report still lists the message */ } }

    internal static ServiceBusMessage BuildCopy(ServiceBusReceivedMessage original, string? targetApplication, string entity, RepairSpec? repair = null)
    {
        // A fresh broker id: duplicate detection must not drop the copy. The PolyTransit id stays in x-message-id (a repair's own).
        var copy = new ServiceBusMessage(repair is null ? original.Body : BinaryData.FromString(repair.Payload)) { ContentType = original.ContentType, MessageId = Guid.NewGuid().ToString("N"), CorrelationId = original.CorrelationId };
        foreach (var (key, value) in original.ApplicationProperties)
        {
            if (key is MessageHeaders.RetryCount or MessageHeaders.RetryReason or MessageHeaders.RetryTimestamp or "DeadLetterReason" or "DeadLetterErrorDescription" or AzureServiceBusNames.TargetApplicationProperty) continue;
            if (key.StartsWith("x-error-", StringComparison.Ordinal) || key.StartsWith("x-invalid-", StringComparison.Ordinal)) continue;
            copy.ApplicationProperties[key] = value;
        }
        if (targetApplication is not null) copy.ApplicationProperties[AzureServiceBusNames.TargetApplicationProperty] = targetApplication;   // only the failing application receives it
        if (repair is not null)
        {
            // A new message with new content: its own id and version, the correlation, causation and trace of the original kept, and no replay bookkeeping (it is not a replay).
            foreach (var bookkeeping in new[] { MessageHeaders.ReplayCount, MessageHeaders.ReplayedAt, MessageHeaders.ReplayedFrom }) copy.ApplicationProperties.Remove(bookkeeping);
            copy.ApplicationProperties[MessageHeaders.MessageId] = repair.NewMessageId;
            copy.ApplicationProperties[MessageHeaders.ContractVersion] = repair.ContractVersion;
            return copy;
        }
        var earlier = original.ApplicationProperties.TryGetValue(MessageHeaders.ReplayCount, out var n) && int.TryParse(n?.ToString(), out var c) ? c : 0;
        copy.ApplicationProperties[MessageHeaders.ReplayCount] = (earlier + 1).ToString(System.Globalization.CultureInfo.InvariantCulture);
        copy.ApplicationProperties[MessageHeaders.ReplayedAt] = DateTimeOffset.UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture);
        copy.ApplicationProperties[MessageHeaders.ReplayedFrom] = entity + "/$deadletterqueue";
        return copy;
    }

    private static ServiceBusReceiverOptions ReceiverOptions(FailedMessageSource source) => new()
    {
        SubQueue = source == FailedMessageSource.DeadLetter ? SubQueue.DeadLetter : SubQueue.TransferDeadLetter,
        ReceiveMode = ServiceBusReceiveMode.PeekLock,   // never used: only PeekMessagesAsync is called, which takes no lock
    };

    private static string Native(string entity, FailedMessageSource source) => source == FailedMessageSource.DeadLetter ? entity + "/$deadletterqueue" : entity + "/$Transfer/$deadletterqueue";

    private async Task<IReadOnlyList<FailedMessageRecord>> PeekAsync(Func<ServiceBusClient, ServiceBusReceiver> open, string original, string nativeAddress, int limit, bool showPayload, FailedMessageSource source, CancellationToken ct)
    {
        if (limit is < 1 or > MaxLimit) throw new ArgumentOutOfRangeException(nameof(limit), $"limit must be between 1 and {MaxLimit}");
        await using var receiver = open(_client);
        var result = new List<FailedMessageRecord>();
        long from = 0;
        try
        {
            while (result.Count < limit)
            {
                var batch = await receiver.PeekMessagesAsync(Math.Min(Page, limit - result.Count), from, ct);
                if (batch.Count == 0) break;
                foreach (var m in batch) result.Add(Describe(m, original, nativeAddress, source, showPayload));
                from = batch[^1].SequenceNumber + 1;
            }
        }
        catch (Exception ex) when (IsRefused(ex)) { throw Refusal(TransportCapabilities.FailedMessageInspect, "Inspecting needs receive rights (the Azure Service Bus Data Receiver role) on the entity.", ex); }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { throw Missing(ex, original); }
        return result;
    }

    private async Task<FailedMessageCount> CountByPeekAsync(Func<ServiceBusClient, ServiceBusReceiver> open, string entity, CancellationToken ct)
    {
        await using var receiver = open(_client);
        long total = 0, from = 0;
        try
        {
            while (total < MaxCountScan)
            {
                var batch = await receiver.PeekMessagesAsync((int)Math.Min(Page, MaxCountScan - total), from, ct);
                if (batch.Count == 0) return new FailedMessageCount(total, true, "peek");
                total += batch.Count;
                from = batch[^1].SequenceNumber + 1;
            }
            // The scan limit was reached: the count is exact only if nothing follows.
            var more = await receiver.PeekMessagesAsync(1, from, ct);
            return new FailedMessageCount(total, more.Count == 0, "peek");
        }
        catch (Exception ex) when (IsRefused(ex)) { throw Refusal(TransportCapabilities.FailedMessageCount, "Counting by peeking needs receive rights (the Azure Service Bus Data Receiver role) on the entity.", ex); }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { throw Missing(ex, entity); }
    }

    /// <summary>Maps one dead-lettered message to the normalized record. Nothing is invented: a value the message does not carry is <c>null</c>.</summary>
    internal static FailedMessageRecord Describe(ServiceBusReceivedMessage m, string originalDestination, string nativeAddress, FailedMessageSource source, bool showPayload)
    {
        string? Text(string key) => m.ApplicationProperties.TryGetValue(key, out var v) ? v?.ToString() : null;
        DateTimeOffset? Time(string key) => DateTimeOffset.TryParse(Text(key), System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal, out var t) ? t : null;
        int? Int(string key) => int.TryParse(Text(key), out var n) ? n : null;

        var reason = m.DeadLetterReason;
        var invalid = string.Equals(reason, AzureServiceBusTransport.DeadLetterReasons.Invalid, StringComparison.Ordinal);
        var fault = string.Equals(reason, AzureServiceBusTransport.DeadLetterReasons.Fault, StringComparison.Ordinal);
        FailureStage? stage = source == FailedMessageSource.TransferDeadLetter ? FailureStage.Forwarding
            : invalid ? FailureStage.Validation
            : fault ? FailureStage.ConsumerProcessing
            : null;   // the broker's own reasons (MaxDeliveryCountExceeded, TTLExpiredException, ...) do not say where the failure was
        var retry = Int(MessageHeaders.RetryCount);
        var body = m.Body.ToMemory();
        return new FailedMessageRecord(
            MessageId: Text(MessageHeaders.MessageId) ?? m.MessageId,
            Contract: Text(MessageHeaders.MessageType),
            ContractVersion: Text(MessageHeaders.ContractVersion),
            SourceApplication: Text(MessageHeaders.Source),
            ConsumerApplication: Text(invalid ? MessageHeaders.InvalidConsumer : MessageHeaders.ErrorConsumer),
            OriginalDestination: originalDestination,
            FailureStage: stage,
            Provider: Provider,
            NativeAddress: nativeAddress,
            FirstFailedAt: null,                       // retries rewrite x-retry-timestamp, and Service Bus gives no first-failure time
            LastFailedAt: Time(invalid ? MessageHeaders.InvalidTimestamp : MessageHeaders.ErrorTimestamp),   // the broker gives no dead-letter time
            Attempts: (invalid || fault) && retry is { } r ? r + 1 : m.DeliveryCount > 0 ? m.DeliveryCount : null,   // PolyTransit's own retries only explain its own dead-letters; a broker dead-letter counts the broker's deliveries
            NativeReason: reason,
            NativeDescription: m.DeadLetterErrorDescription,
            Diagnostics: invalid ? InvalidDiagnostics(Text(MessageHeaders.InvalidErrors), showPayload) : null,
            CorrelationId: Text(MessageHeaders.CorrelationId),
            CausationId: Text(MessageHeaders.CausationId),
            TraceParent: Text(MessageHeaders.TraceParent),
            ReplayCount: Int(MessageHeaders.ReplayCount) ?? 0,
            LastReplayedAt: Time(MessageHeaders.ReplayedAt),
            ReplayedFrom: Text(MessageHeaders.ReplayedFrom),
            PayloadRetrievable: true,
            SizeBytes: body.Length,
            Payload: showPayload ? Encoding.UTF8.GetString(body.Span) : null);
    }

    /// <summary>The validation text can quote payload values, so unless the payload was asked for only the failing paths are shown.</summary>
    private static string? InvalidDiagnostics(string? raw, bool showPayload)
    {
        if (raw is null || showPayload) return raw;
        try
        {
            using var doc = JsonDocument.Parse(raw);
            if (doc.RootElement.ValueKind != JsonValueKind.Array) return null;
            var paths = doc.RootElement.EnumerateArray().Select(e => e.ValueKind == JsonValueKind.Object && e.TryGetProperty("path", out var p) && p.ValueKind == JsonValueKind.String ? p.GetString() : null).Where(p => p is not null);
            return JsonSerializer.Serialize(paths.Select(p => new { path = p }));
        }
        catch (JsonException) { return null; }
    }

    private static bool IsRefused(Exception ex) => ex is UnauthorizedAccessException ||
        ex is Azure.RequestFailedException { Status: 401 or 403 } || (ex is ServiceBusException sb && sb.Message.Contains("Unauthorized", StringComparison.OrdinalIgnoreCase));

    private static UnsupportedTransportCapabilityException Refusal(TransportCapabilities capability, string message, Exception inner) =>
        new(Provider, capability, message + " (" + inner.GetType().Name + ")");

    private static TransportResourceMissingException MissingDestination(string destination, Exception inner) =>
        new(destination, $"The Service Bus destination '{destination}' does not exist, so there is nowhere to replay to; the dead-lettered messages are untouched. {inner.Message}");

    private static TransportResourceMissingException Missing(Exception inner, string entity) =>
        new(entity, $"The Service Bus entity '{entity}' does not exist, so it has no failed messages to show. {inner.Message}");

    public ValueTask DisposeAsync() => _client.DisposeAsync();
}

/// <summary>What a replay run does.</summary>
/// <param name="MessageIds">Replay only these PolyTransit message ids; empty means the oldest messages.</param>
/// <param name="Limit">The most messages one run replays (1 to 1000); ignored when <paramref name="MessageIds"/> names the messages. Messages that are not selected are released, which raises the broker's delivery count of a dead-lettered message by one.</param>
/// <param name="DryRun">List what would be replayed; send and settle nothing.</param>
/// <param name="Repair">Send the named message (exactly one id) with this content instead of its own, as a new message (US-014). Not with a dry run.</param>
public sealed record ReplayOptions(IReadOnlyCollection<string>? MessageIds = null, int Limit = 10, bool DryRun = false, RepairSpec? Repair = null);

/// <summary>
/// A repair: the copy that is sent carries this content instead of the original's, as a new message. The original is settled only after the copy was accepted, exactly as in a replay.
/// </summary>
/// <param name="NewMessageId">The id of the new message (never the original's).</param>
/// <param name="ContractVersion">The contract version the new content was validated against (<c>x-contract-version</c>).</param>
/// <param name="Payload">The new body, UTF-8 JSON.</param>
public sealed record RepairSpec(string NewMessageId, string ContractVersion, string Payload);


/// <summary>The outcome of a replay run. <see cref="Failure"/> is set when the run stopped early; callers should treat that as a failed run.</summary>
/// <param name="MessageIds">PolyTransit ids replayed (or, in a dry run, that would be).</param>
/// <param name="Incomplete">More messages remain than this run was allowed to take.</param>
/// <param name="Failure">Why the run stopped, or null.</param>
/// <param name="DryRun">Nothing was sent or settled.</param>
/// <param name="FailedMessageId">The message whose copy the broker did not accept (it stays in the dead-letter queue), when the run stopped on that.</param>
/// <param name="OutcomeUnknown">The send of <see cref="FailedMessageId"/> timed out: the copy may exist, so a duplicate is possible.</param>
public sealed record ReplayReport(IReadOnlyList<string> MessageIds, bool Incomplete, string? Failure, bool DryRun, string? FailedMessageId = null, bool OutcomeUnknown = false);
