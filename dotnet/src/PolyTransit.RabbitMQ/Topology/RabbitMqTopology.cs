namespace PolyTransit.RabbitMQ.Topology;

/// <summary>The single home of broker naming conventions (spec section 28). Nothing else builds these names.</summary>
public static class RabbitMqTopology
{
    public const string ExchangePrefix = "message.";
    public const string InvalidQueueSuffix = "._invalid";
    public const string ErrorQueueSuffix = "._error";

    /// <summary><c>message.&lt;contract-name&gt;</c> — a durable fanout exchange per contract (all versions share it).</summary>
    public static string ExchangeName(string contractName) => ExchangePrefix + contractName;

    /// <summary><c>&lt;application&gt;.&lt;contract-name&gt;</c></summary>
    public static string QueueName(string applicationName, string contractName) => $"{applicationName}.{contractName}";

    public const string CommandQueueSuffix = "._command";

    /// <summary>
    /// <c>&lt;endpoint&gt;.&lt;contract-name&gt;._command</c>: where commands for a logical endpoint wait. Not bound to any exchange; senders reach
    /// it through the default exchange with this name as the routing key (docs/adr/002-command-routing.md).
    /// </summary>
    public static string CommandQueueName(string endpoint, string contractName) => PolyTransit.Publishing.CommandEndpoints.QueueName(endpoint, contractName);

    /// <summary><c>&lt;consumer-queue&gt;._error</c>: messages whose consumer kept throwing.</summary>
    public static string ErrorQueueName(string queueName) => queueName + ErrorQueueSuffix;

    /// <summary>
    /// <c>&lt;consumer-queue&gt;._retry.&lt;delay-ms&gt;</c>: a wait queue whose messages all expire after exactly that delay and
    /// dead-letter back to the consumer queue. One queue per distinct delay, so expiry order equals arrival order.
    /// </summary>
    public static string RetryQueueName(string queueName, long delayMs) => $"{queueName}._retry.{delayMs}";

    /// <summary><c>&lt;consumer-queue&gt;._invalid</c></summary>
    public static string InvalidQueueName(string queueName) => queueName + InvalidQueueSuffix;

    public const string ClassicQueueType = "classic";
    public const string QuorumQueueType = "quorum";

    public static bool ValidQueueType(string? queueType) => queueType is ClassicQueueType or QuorumQueueType;

    /// <summary>
    /// The x-arguments for a consumer, invalid or error queue of the given type (conformance/topology/queue-policy.json). Classic declares none, so the
    /// broker's own default applies and an existing deployment is not touched by upgrading.
    /// </summary>
    public static Dictionary<string, object?>? QueueArguments(string queueType) =>
        queueType == QuorumQueueType ? new Dictionary<string, object?> { ["x-queue-type"] = "quorum" } : null;
}
