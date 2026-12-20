using Amazon.Runtime;
using PolyTransit.Transport;

namespace PolyTransit.AwsSnsSqs;

/// <summary>Configuration of the AWS SNS/SQS transport (docs/aws-sns-sqs.md, ADR 017).</summary>
public sealed class AwsSnsSqsOptions
{
    /// <summary>The AWS region (for example <c>eu-west-1</c>). Unset: the AWS SDK's own resolution (<c>AWS_REGION</c>, profile).</summary>
    public string? Region { get; set; }

    /// <summary>A custom endpoint for SNS and SQS (a local emulator). Unset for AWS itself.</summary>
    public string? ServiceUrl { get; set; }

    /// <summary>Credentials. Unset: the AWS SDK's default chain (environment, shared profile, container or instance role, IAM roles for service accounts).</summary>
    public AWSCredentials? Credentials { get; set; }

    /// <summary>
    /// The account that owns the topics. Unset: the caller's own account (looked up once through STS). Set it when topics live in another account (cross-account publishing and subscribing also need the
    /// topic and queue policies in docs/aws-sns-sqs.md).
    /// </summary>
    public string? AccountId { get; set; }

    /// <summary>
    /// The account that owns the command queues a sender addresses. Unset: the sender's own account. Set it when the receiving application of a command lives in another account (the queue policy there must
    /// allow the sender to <c>sqs:SendMessage</c>).
    /// </summary>
    public string? CommandQueueOwnerAccountId { get; set; }

    /// <summary>Prefix of every topic and queue name (<c>pt-</c> by default): one prefix per environment, and the handle for IAM resource patterns.</summary>
    public string NamePrefix { get; set; } = "pt-";

    /// <summary>
    /// <see cref="TransportProvisioningMode.VerifyExisting"/> (default): topics, queues, parking queues and subscriptions are created by your infrastructure code; the transport only checks them at startup and
    /// fails naming anything missing. <see cref="TransportProvisioningMode.CreateIfMissing"/>: the transport creates what is missing (idempotent, never altered afterwards).
    /// </summary>
    public TransportProvisioningMode ProvisioningMode { get; set; } = TransportProvisioningMode.VerifyExisting;

    /// <summary>Check that a topic exists when a publisher starts (needs <c>sns:GetTopicAttributes</c>). Off: a missing topic shows at the first publish.</summary>
    public bool VerifyTopics { get; set; } = true;

    /// <summary>Messages one consumer queue may handle at once.</summary>
    public int MaxConcurrentCalls { get; set; } = 1;

    /// <summary>
    /// Contract notifications (<c>UseAwsContractNotifications</c>): the name of an existing queue, subscribed to the topic <c>pt-polytransit_pcontracts</c> with raw delivery, to listen on. Without it
    /// the listener creates a queue and a subscription of its own per running instance (it needs sqs:CreateQueue, SetQueueAttributes, TagQueue, DeleteQueue, ListQueues and
    /// sns:Subscribe, Unsubscribe, ListSubscriptionsByTopic) and removes them at a graceful stop. A named queue is shared by every instance that names it, so only one of them receives each announcement.
    /// </summary>
    public string? NotificationQueue { get; set; }

    /// <summary>How long SQS long-polls one receive (0 to 20 seconds).</summary>
    public int WaitTimeSeconds { get; set; } = 20;

    /// <summary>How long a received message stays invisible to other workers. The transport extends it while the handler runs, so this is the redelivery delay after a crash, not a handler limit.</summary>
    public TimeSpan VisibilityTimeout { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>How long the visibility timeout is extended while a handler runs. Past it the message becomes visible and is delivered again; set it above your longest handler.</summary>
    public TimeSpan MaxVisibilityExtension { get; set; } = TimeSpan.FromMinutes(30);

    /// <summary>Receives of one message before SQS moves it to its parking queue, on queues this transport creates. Applies to infrastructure failures; handler results are settled explicitly.</summary>
    public int MaxReceiveCount { get; set; } = 10;

    /// <summary>
    /// Give each event subscription its own dead-letter queue (<c>&lt;queue&gt;__sdl</c>) for messages SNS could not deliver to the queue (a missing queue, a queue policy that no longer lets the topic write, a KMS
    /// key SNS cannot use). It is a different place from the parking queue, which holds messages the <i>consumer</i> failed. Off by default: with <see cref="TransportProvisioningMode.CreateIfMissing"/> it creates the queue and attaches a redrive
    /// policy to a subscription it creates (an existing subscription is never altered); with <see cref="TransportProvisioningMode.VerifyExisting"/> it checks that both exist and says precisely what is missing.
    /// </summary>
    public bool SubscriptionDeadLetterQueue { get; set; }

    /// <summary>How long SQS keeps a message, on queues this transport creates (1 minute to 14 days).</summary>
    public TimeSpan MessageRetention { get; set; } = TimeSpan.FromDays(4);

    /// <summary>
    /// How often the depth of each consumed queue's parking queue is read for the <c>polytransit.aws.parking_depth</c> metric (needs <c>sqs:GetQueueAttributes</c> on the parking queues). Zero turns the
    /// monitor off; a failed read is logged (and the metric dropped after three in a row) and does not affect consuming.
    /// </summary>
    public TimeSpan ParkingDepthInterval { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>How long one SNS or SQS call may take before it fails. Past it, a publish's outcome is unknown (<see cref="PublishOutcomeUnknownException"/>).</summary>
    public TimeSpan OperationTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Retries of a call inside the AWS SDK before the failure is reported.</summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>On shutdown, how long in-flight handlers may finish before they are cancelled (their messages are delivered again).</summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Throws <see cref="ArgumentException"/> for settings that cannot work. Called at configuration time, before any connection.</summary>
    public void Validate()
    {
        AwsSnsSqsNames.ValidatePrefix(NamePrefix);
        if (MaxConcurrentCalls < 1) throw new ArgumentException("AwsSnsSqsOptions.MaxConcurrentCalls must be at least 1.");
        if (WaitTimeSeconds is < 0 or > 20) throw new ArgumentException("AwsSnsSqsOptions.WaitTimeSeconds must be between 0 and 20 (SQS limit).");
        if (VisibilityTimeout < TimeSpan.FromSeconds(2) || VisibilityTimeout > TimeSpan.FromHours(12)) throw new ArgumentException("AwsSnsSqsOptions.VisibilityTimeout must be between 2 seconds and 12 hours (SQS limit).");
        if (MaxVisibilityExtension < TimeSpan.Zero) throw new ArgumentException("AwsSnsSqsOptions.MaxVisibilityExtension must not be negative.");
        if (MaxReceiveCount < 1) throw new ArgumentException("AwsSnsSqsOptions.MaxReceiveCount must be at least 1.");
        if (MessageRetention < TimeSpan.FromMinutes(1) || MessageRetention > TimeSpan.FromDays(14)) throw new ArgumentException("AwsSnsSqsOptions.MessageRetention must be between 1 minute and 14 days (SQS limit).");
        if (ParkingDepthInterval < TimeSpan.Zero || ParkingDepthInterval > TimeSpan.FromDays(1)) throw new ArgumentException("AwsSnsSqsOptions.ParkingDepthInterval must be between zero (monitor off) and one day.");
        if (OperationTimeout <= TimeSpan.Zero) throw new ArgumentException("AwsSnsSqsOptions.OperationTimeout must be positive.");
        if (MaxRetries < 0) throw new ArgumentException("AwsSnsSqsOptions.MaxRetries must not be negative.");
        if (ShutdownTimeout < TimeSpan.Zero) throw new ArgumentException("AwsSnsSqsOptions.ShutdownTimeout must not be negative.");
        if (CommandQueueOwnerAccountId is { Length: > 0 } && (CommandQueueOwnerAccountId.Length != 12 || !CommandQueueOwnerAccountId.All(char.IsAsciiDigit))) throw new ArgumentException("AwsSnsSqsOptions.CommandQueueOwnerAccountId must be a 12-digit AWS account id.");
        if (AccountId is { Length: > 0 } && (AccountId.Length != 12 || !AccountId.All(char.IsAsciiDigit))) throw new ArgumentException("AwsSnsSqsOptions.AccountId must be a 12-digit AWS account id.");
    }

    /// <summary>Reads the settings from an "AwsSnsSqs" configuration section. A value that is present but unusable throws. Credentials are code-only.</summary>
    public void ReadFrom(Microsoft.Extensions.Configuration.IConfiguration section)
    {
        if (section["Region"] is { Length: > 0 } region) Region = region;
        if (section["ServiceUrl"] is { Length: > 0 } url) ServiceUrl = url;
        if (section["AccountId"] is { Length: > 0 } account) AccountId = account;
        if (section["CommandQueueOwnerAccountId"] is { Length: > 0 } owner) CommandQueueOwnerAccountId = owner;
        if (section["NamePrefix"] is { } prefix) NamePrefix = prefix;
        if (section["ProvisioningMode"] is { Length: > 0 } mode)
            ProvisioningMode = Enum.TryParse<TransportProvisioningMode>(mode, true, out var parsed) ? parsed
                : throw new ArgumentException($"AwsSnsSqs:ProvisioningMode '{mode}' must be CreateIfMissing or VerifyExisting.");
        Bool(section, "VerifyTopics", v => VerifyTopics = v);
        Bool(section, "SubscriptionDeadLetterQueue", v => SubscriptionDeadLetterQueue = v);
        Int(section, "MaxConcurrentCalls", v => MaxConcurrentCalls = v);
        if (section["NotificationQueue"] is { Length: > 0 } notificationQueue) NotificationQueue = notificationQueue;
        Int(section, "WaitTimeSeconds", v => WaitTimeSeconds = v);
        Int(section, "MaxReceiveCount", v => MaxReceiveCount = v);
        Int(section, "MaxRetries", v => MaxRetries = v);
        Span(section, "VisibilityTimeout", v => VisibilityTimeout = v);
        Span(section, "MaxVisibilityExtension", v => MaxVisibilityExtension = v);
        Span(section, "ParkingDepthInterval", v => ParkingDepthInterval = v);
        Span(section, "MessageRetention", v => MessageRetention = v);
        Span(section, "OperationTimeout", v => OperationTimeout = v);
        Span(section, "ShutdownTimeout", v => ShutdownTimeout = v);
    }

    private static void Bool(Microsoft.Extensions.Configuration.IConfiguration s, string key, Action<bool> set)
    {
        if (s[key] is { Length: > 0 } v) set(bool.TryParse(v, out var b) ? b : throw new ArgumentException($"AwsSnsSqs:{key} '{v}' must be true or false."));
    }

    private static void Int(Microsoft.Extensions.Configuration.IConfiguration s, string key, Action<int> set)
    {
        if (s[key] is { Length: > 0 } v) set(int.TryParse(v, out var n) ? n : throw new ArgumentException($"AwsSnsSqs:{key} '{v}' must be an integer."));
    }

    private static void Span(Microsoft.Extensions.Configuration.IConfiguration s, string key, Action<TimeSpan> set)
    {
        if (s[key] is { Length: > 0 } v) set(TimeSpan.TryParse(v, out var t) ? t : throw new ArgumentException($"AwsSnsSqs:{key} '{v}' must be a time span."));
    }
}
