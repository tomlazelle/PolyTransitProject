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
/// Replay and purge are not part of this class.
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

    public AzureFailedMessageAdmin(AzureServiceBusOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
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
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { throw Missing(ex, topic + "/" + subscription); }
        }
        return await CountByPeekAsync(client => client.CreateReceiver(topic, subscription, ReceiverOptions(source)), topic + "/" + subscription, cancellationToken);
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

    private static TransportResourceMissingException Missing(Exception inner, string entity) =>
        new(entity, $"The Service Bus entity '{entity}' does not exist, so it has no failed messages to show. {inner.Message}");

    public ValueTask DisposeAsync() => _client.DisposeAsync();
}
