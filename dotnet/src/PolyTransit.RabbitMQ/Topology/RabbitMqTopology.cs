namespace PolyTransit.RabbitMQ.Topology;

/// <summary>The single home of broker naming conventions (spec section 28). Nothing else builds these names.</summary>
public static class RabbitMqTopology
{
    public const string ExchangePrefix = "message.";
    public const string InvalidQueueSuffix = "._invalid";

    /// <summary><c>message.&lt;contract-name&gt;</c> — a durable fanout exchange per contract (all versions share it).</summary>
    public static string ExchangeName(string contractName) => ExchangePrefix + contractName;

    /// <summary><c>&lt;application&gt;.&lt;contract-name&gt;</c></summary>
    public static string QueueName(string applicationName, string contractName) => $"{applicationName}.{contractName}";

    /// <summary><c>&lt;consumer-queue&gt;._invalid</c></summary>
    public static string InvalidQueueName(string queueName) => queueName + InvalidQueueSuffix;
}
