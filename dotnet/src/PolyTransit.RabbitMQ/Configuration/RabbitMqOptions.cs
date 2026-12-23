namespace PolyTransit.RabbitMQ.Configuration;

public sealed class RabbitMqOptions
{
    public string Host { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string VirtualHost { get; set; } = "/";
    public string UserName { get; set; } = "guest";
    public string Password { get; set; } = "guest";

    /// <summary>Unacknowledged deliveries a consumer may hold at once.</summary>
    public ushort PrefetchCount { get; set; } = 16;

    /// <summary>
    /// Queue type of the consumer, invalid and error queues: <c>classic</c> (default; declares no type, so existing queues are untouched and the
    /// broker's own default type applies, which is classic unless your vhost sets <c>default_queue_type</c>) or
    /// <c>quorum</c> (replicated, safer on a cluster, lower throughput). Retry wait queues are always quorum. Changing the type of a queue that already
    /// exists fails startup with <see cref="PolyTransit.Transport.TopologyConflictException"/>; the SDK never deletes or alters a queue (docs/topology.md).
    /// </summary>
    public string QueueType { get; set; } = "classic";

    /// <summary>Per-contract overrides of <see cref="QueueType"/>, keyed by contract name (for example <c>orders.order-submitted</c>).</summary>
    public Dictionary<string, string> ContractQueueTypes { get; set; } = new();

    /// <summary>The queue type used for <paramref name="contractName"/>.</summary>
    public string QueueTypeFor(string contractName) => ContractQueueTypes.TryGetValue(contractName, out var t) ? t : QueueType;

    /// <summary>
    /// Reads the settings of the "RabbitMq" configuration section: connection, prefetch, concurrency, queue policy, <c>FailOnUnroutable</c> (true/false) and the time spans <c>ConfirmTimeout</c>, <c>ShutdownTimeout</c>, <c>NetworkRecoveryInterval</c> and <c>ConnectionTimeout</c> (written <c>hh:mm:ss</c>, for example <c>00:00:30</c>). A value that is present but
    /// unusable (not a number, out of range) throws rather than being ignored: a silently dropped <c>QueueType</c> would create the wrong queues.
    /// </summary>
    public void ReadFrom(Microsoft.Extensions.Configuration.IConfiguration section)
    {
        if (section["Host"] is { Length: > 0 } host) Host = host;
        if (section["Port"] is { Length: > 0 } portText)
            Port = int.TryParse(portText, out var port) && port is >= 1 and <= 65535 ? port : throw new ArgumentException($"RabbitMq:Port '{portText}' must be an integer from 1 to 65535.");
        if (section["VirtualHost"] is { Length: > 0 } vhost) VirtualHost = vhost;
        if (section["UserName"] is { Length: > 0 } user) UserName = user;
        if (section["Password"] is { Length: > 0 } pass) Password = pass;
        if (section["PrefetchCount"] is { Length: > 0 } prefetch)
            PrefetchCount = ushort.TryParse(prefetch, out var p) ? p : throw new ArgumentException($"RabbitMq:PrefetchCount '{prefetch}' must be an integer from 1 to 65535.");
        if (section["ConsumerConcurrency"] is { Length: > 0 } concurrency)
            ConsumerConcurrency = ushort.TryParse(concurrency, out var c) ? c : throw new ArgumentException($"RabbitMq:ConsumerConcurrency '{concurrency}' must be a positive integer.");
        if (section["QueueType"] is { Length: > 0 } queueType) QueueType = queueType;
        if (section["ConfirmTimeout"] is { Length: > 0 } confirm) ConfirmTimeout = ReadSpan("ConfirmTimeout", confirm, allowZero: false);
        if (section["ShutdownTimeout"] is { Length: > 0 } shutdown) ShutdownTimeout = ReadSpan("ShutdownTimeout", shutdown, allowZero: true);
        if (section["NetworkRecoveryInterval"] is { Length: > 0 } recovery) NetworkRecoveryInterval = ReadSpan("NetworkRecoveryInterval", recovery, allowZero: false);
        if (section["ConnectionTimeout"] is { Length: > 0 } connect) ConnectionTimeout = ReadSpan("ConnectionTimeout", connect, allowZero: false);
        if (section["FailOnUnroutable"] is { Length: > 0 } unroutable)
            FailOnUnroutable = bool.TryParse(unroutable, out var fu) ? fu : throw new ArgumentException($"RabbitMq:FailOnUnroutable '{unroutable}' must be true or false.");
        foreach (var child in section.GetSection("ContractQueueTypes").GetChildren())
        {
            if (child.Value is not { Length: > 0 } type) continue;
            var key = child.Key.ToLowerInvariant();   // contract names are lower case; configuration keys are case-insensitive, so normalize (code-set keys must already be lower case)
            ContractQueueTypes[key] = type;
        }
    }

    /// <summary>A time span written <c>hh:mm:ss</c> (<c>00:00:30</c>), at most one day. A bare number is days to <see cref="TimeSpan"/>, so it is refused: <c>30</c> and <c>30s</c> both throw.</summary>
    private static TimeSpan ReadSpan(string key, string text, bool allowZero)
    {
        var ok = TimeSpan.TryParse(text, System.Globalization.CultureInfo.InvariantCulture, out var value)
            && (allowZero ? value >= TimeSpan.Zero : value > TimeSpan.Zero) && value <= TimeSpan.FromDays(1) && text.Contains(':');
        return ok ? value : throw new ArgumentException($"RabbitMq:{key} '{text}' must be a time span written hh:mm:ss (for example 00:00:30), up to one day{(allowZero ? "" : " and above zero")}.");
    }

    /// <summary>Throws <see cref="ArgumentException"/> for settings that cannot work. Called before any queue is declared.</summary>
    public void Validate()
    {
        if (ContractQueueTypes is null) throw new ArgumentException("RabbitMqOptions.ContractQueueTypes must not be null.");
        if (PrefetchCount < 1) throw new ArgumentException("RabbitMqOptions.PrefetchCount must be at least 1 (0 would mean unlimited in AMQP).");
        if (ConfirmTimeout <= TimeSpan.Zero || ConfirmTimeout > TimeSpan.FromDays(1)) throw new ArgumentException("RabbitMqOptions.ConfirmTimeout must be above zero and at most one day.");
        if (ShutdownTimeout < TimeSpan.Zero || ShutdownTimeout > TimeSpan.FromDays(1)) throw new ArgumentException("RabbitMqOptions.ShutdownTimeout must be zero or more and at most one day.");
        if (ConsumerConcurrency < 1) throw new ArgumentException("RabbitMqOptions.ConsumerConcurrency must be at least 1.");
        if (ConsumerConcurrency > PrefetchCount)
            throw new ArgumentException($"RabbitMqOptions.ConsumerConcurrency ({ConsumerConcurrency}) cannot exceed PrefetchCount ({PrefetchCount}): the extra workers would never receive a message.");
        if (!PolyTransit.RabbitMQ.Topology.RabbitMqTopology.ValidQueueType(QueueType))
            throw new ArgumentException($"RabbitMqOptions.QueueType '{QueueType}' is not supported; use 'classic' or 'quorum'.");
        foreach (var (contract, type) in ContractQueueTypes)
        {
            if (contract != contract.ToLowerInvariant())
                throw new ArgumentException($"RabbitMqOptions.ContractQueueTypes key '{contract}' must be the lower-case contract name (contract names are lower case).");
            if (!PolyTransit.RabbitMQ.Topology.RabbitMqTopology.ValidQueueType(type))
                throw new ArgumentException($"RabbitMqOptions.ContractQueueTypes['{contract}'] '{type}' is not supported; use 'classic' or 'quorum'.");
        }
    }

    /// <summary>Messages a consumer may process at the same time per queue. 1 preserves per-queue ordering.</summary>
    public ushort ConsumerConcurrency { get; set; } = 1;

    /// <summary>Wait between automatic reconnection attempts after the broker connection is lost.</summary>
    public TimeSpan NetworkRecoveryInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>On shutdown, how long in-flight handlers may finish before they are cancelled (their messages are redelivered).</summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long a publish waits for the broker's confirm. Past it the outcome is unknown
    /// (<see cref="PolyTransit.Transport.PublishOutcomeUnknownException"/>): the message may still have been accepted.
    /// </summary>
    public TimeSpan ConfirmTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Publish with the AMQP <c>mandatory</c> flag and throw <see cref="PolyTransit.Transport.UnroutableMessageException"/> when no
    /// queue is bound to the contract's exchange. Off by default: with publish/subscribe, having no subscriber yet is normal and
    /// the broker silently drops the message.
    /// </summary>
    public bool FailOnUnroutable { get; set; }

    /// <summary>How long startup waits for the broker before failing.</summary>
    public TimeSpan ConnectionTimeout { get; set; } = TimeSpan.FromSeconds(15);
}
