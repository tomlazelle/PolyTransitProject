using System.Diagnostics;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Transport;

namespace PolyTransit.Client.Diagnostics;

/// <summary>
/// Spans for publish, receive and handler (docs/observability.md). Every method is safe to call when nothing listens (it returns
/// <c>null</c>) and never lets a fault in the tracing layer reach messaging. Spans carry identifiers and outcomes only: never the
/// payload, never exception messages, never validation messages.
/// </summary>
internal static class MessagingTelemetry
{
    public const string SourceName = "PolyTransit.Client";
    public static readonly ActivitySource Source = new(SourceName);

    public const string System = "messaging.system";
    public const string OperationType = "messaging.operation.type";
    public const string DestinationName = "messaging.destination.name";
    public const string MessageId = "messaging.message.id";
    public const string ConversationId = "messaging.message.conversation_id";
    public const string ContractName = "polytransit.contract.name";
    public const string ContractVersion = "polytransit.contract.version";
    public const string CausationId = "polytransit.message.causation_id";
    public const string Attempt = "polytransit.delivery.attempt";
    public const string Outcome = "polytransit.outcome";
    public const string ErrorType = "error.type";

    /// <summary>
    /// The OpenTelemetry <c>messaging.system</c> value for a transport, from its <see cref="ITransportCapabilities.Provider"/>: "rabbitmq",
    /// "servicebus" or "aws_sqs". A transport that does not name itself, or an adapter written elsewhere, reports its provider name unchanged,
    /// and "_OTHER" when it has none or reports "unknown" (the same rule in every SDK).
    /// </summary>
    public static string SystemFor(object? transport) => transport is ITransportCapabilities { Provider: var provider } ? provider switch
    {
        "rabbitmq" => "rabbitmq",
        "azure-service-bus" => "servicebus",
        "aws-sns-sqs" => "aws_sqs",
        { Length: > 0 } other when other != "unknown" => other,
        _ => "_OTHER",
    } : "_OTHER";

    /// <summary>On AWS an event is published to an SNS topic and a command straight to an SQS queue; the other systems have one value.</summary>
    public static string PublishSystem(string system, bool command) => system == "aws_sqs" && !command ? "aws_sns" : system;

    /// <summary>The <c>messaging.destination.name</c> of a publish: the transport's real entity name, or the RabbitMQ name when it does not report one.</summary>
    public static string DestinationFor(object? transport, string contractName, string? endpoint)
    {
        try
        {
            if (transport is ITransportDestinations names)
                return endpoint is null ? names.EventDestination(contractName) : names.CommandDestination(endpoint, contractName);
        }
        catch (Exception) { /* a name the broker would refuse: the publish reports that itself */ }
        return endpoint is null ? $"message.{contractName}" : PolyTransit.Publishing.CommandEndpoints.QueueName(endpoint, contractName);
    }

    public static Activity? StartPublish(bool enabled, string system, ContractIdentity contract, string destination, bool command = false)
    {
        if (!enabled) return null;
        try
        {
            var activity = Source.StartActivity($"{contract.Name} {(command ? "send" : "publish")}", ActivityKind.Producer);
            if (activity is null) return null;
            activity.SetTag(System, PublishSystem(system, command));
            activity.SetTag(OperationType, "send");
            activity.SetTag(DestinationName, destination);
            activity.SetTag(ContractName, contract.Name);
            activity.SetTag(ContractVersion, contract.Version);
            return activity;
        }
        catch { return null; }
    }

    public static void DescribePublish(Activity? activity, Guid messageId, string? correlationId, string? causationId)
    {
        if (activity is null) return;
        try
        {
            activity.SetTag(MessageId, messageId.ToString());
            if (correlationId is not null) activity.SetTag(ConversationId, correlationId);
            if (causationId is not null) activity.SetTag(CausationId, causationId);
        }
        catch { /* tracing must not break publishing */ }
    }

    /// <summary>Writes the trace context of the publish span, or (nothing listens to this source) of the current span, into the headers.</summary>
    public static void Inject(bool enabled, Activity? publish, IDictionary<string, string> headers)
    {
        if (!enabled) return;
        try
        {
            var source = publish ?? Activity.Current;
            if (source is null || source.IdFormat != ActivityIdFormat.W3C || source.Id is not { } id) return;
            headers[MessageHeaders.TraceParent] = id;
            if (!string.IsNullOrEmpty(source.TraceStateString)) headers[MessageHeaders.TraceState] = source.TraceStateString;
        }
        catch { /* tracing must not break publishing */ }
    }

    public static Activity? StartProcess(bool enabled, string system, IReadOnlyDictionary<string, string> headers)
    {
        if (!enabled) return null;
        try
        {
            ActivityContext parent = default;
            var hasParent = headers.TryGetValue(MessageHeaders.TraceParent, out var traceparent)
                && IsValidTraceParent(traceparent)
                && ActivityContext.TryParse(traceparent, headers.GetValueOrDefault(MessageHeaders.TraceState), isRemote: true, out parent);
            // An absent or unreadable header starts a new trace; it must not inherit whatever happens to be ambient on the consumer thread.
            if (!hasParent) Activity.Current = null;
            var activity = Source.StartActivity("process", ActivityKind.Consumer, hasParent ? parent : default);
            if (activity is null) return null;
            activity.SetTag(System, system);
            activity.SetTag(OperationType, "process");
            return activity;
        }
        catch { return null; }
    }

    /// <summary>
    /// The W3C grammar, checked here because the platform parser is more lenient than the specification (it accepts other separators).
    /// Version 00 is exactly 55 characters; a later version may add fields after the flags. Version ff, all-zero ids and upper-case hex are invalid.
    /// </summary>
    internal static bool IsValidTraceParent(string? value)
    {
        if (value is null || value.Length < 55 || value[2] != '-' || value[35] != '-' || value[52] != '-') return false;
        if (!IsLowerHex(value.AsSpan(0, 2)) || !IsLowerHex(value.AsSpan(3, 32)) || !IsLowerHex(value.AsSpan(36, 16)) || !IsLowerHex(value.AsSpan(53, 2)))
            return false;
        if (value.StartsWith("ff", StringComparison.Ordinal)) return false;
        if (value.AsSpan(3, 32).IndexOfAnyExcept('0') < 0 || value.AsSpan(36, 16).IndexOfAnyExcept('0') < 0) return false;
        if (value.StartsWith("00", StringComparison.Ordinal)) return value.Length == 55;
        return value.Length == 55 || value[55] == '-';
    }

    private static bool IsLowerHex(ReadOnlySpan<char> s) => s.IndexOfAnyExcept("0123456789abcdef") < 0;

    public static void DescribeProcess(Activity? activity, ContractIdentity contract, string queue, Guid messageId,
        string? correlationId, string? causationId, int attempt)
    {
        if (activity is null) return;
        try
        {
            activity.DisplayName = $"{contract.Name} process";
            if (queue.Length > 0) activity.SetTag(DestinationName, queue);
            activity.SetTag(ContractName, contract.Name);
            activity.SetTag(ContractVersion, contract.Version);
            activity.SetTag(MessageId, messageId.ToString());
            if (!string.IsNullOrEmpty(correlationId)) activity.SetTag(ConversationId, correlationId);
            if (!string.IsNullOrEmpty(causationId)) activity.SetTag(CausationId, causationId);
            activity.SetTag(Attempt, attempt);
        }
        catch { /* tracing must not break consuming */ }
    }

    public static void SetOutcome(Activity? activity, InboundDisposition disposition)
    {
        if (activity is null) return;
        try
        {
            var name = disposition.ToString().ToLowerInvariant();
            activity.SetTag(Outcome, name);
            if (disposition is InboundDisposition.Ack or InboundDisposition.Defer) return;
            activity.SetTag(ErrorType, name);
            activity.SetStatus(ActivityStatusCode.Error);
        }
        catch { /* tracing must not break consuming */ }
    }

    public static Activity? StartHandler(bool enabled, ContractIdentity contract)
    {
        if (!enabled) return null;
        try
        {
            var activity = Source.StartActivity($"{contract.Name} handle", ActivityKind.Internal);
            activity?.SetTag(ContractName, contract.Name);
            activity?.SetTag(ContractVersion, contract.Version);
            return activity;
        }
        catch { return null; }
    }

    /// <summary>Marks the span failed. Only the exception <i>type</i> is recorded: its message can quote the data that caused it.</summary>
    public static void Fail(Activity? activity, Exception ex)
    {
        if (activity is null) return;
        try
        {
            activity.SetTag(ErrorType, ex.GetType().FullName ?? ex.GetType().Name);
            activity.SetStatus(ActivityStatusCode.Error);
        }
        catch { /* tracing must not break messaging */ }
    }
}
