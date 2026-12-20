using Amazon;
using Amazon.Runtime;
using Amazon.SecurityToken;
using Amazon.SecurityToken.Model;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Azure.Messaging.ServiceBus;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.Notifications;

namespace PolyTransit.ContractRegistry.Api.Notifications;

/// <summary>Where the registry announces published contracts. <c>Notifications:Transport</c> picks one; nothing configured means no announcements.</summary>
public static class ContractNotifierFactory
{
    public const string RabbitMq = "rabbitmq";
    public const string AzureServiceBus = "azureservicebus";
    public const string AwsSnsSqs = "awssnssqs";

    /// <summary>
    /// Builds the notifier from configuration. A misconfiguration throws (the registry then refuses to start); a broker that is down never does:
    /// every notifier connects on first use and swallows its own failures.
    /// </summary>
    public static IContractNotifier Create(IConfiguration configuration, ILoggerFactory loggers)
    {
        var amqp = configuration["Notifications:AmqpUrl"];
        var transport = configuration["Notifications:Transport"]?.Trim().ToLowerInvariant();
        if (string.IsNullOrEmpty(transport)) transport = amqp is { Length: > 0 } ? RabbitMq : null;
        else if (transport != RabbitMq && amqp is { Length: > 0 })
            loggers.CreateLogger("PolyTransit.ContractRegistry.Notifications").LogWarning("Notifications:AmqpUrl is set but Notifications:Transport is {Transport}: announcements go there only, RabbitMQ listeners receive none.", transport);
        switch (transport)
        {
            case null:
                return new NoopContractNotifier();
            case RabbitMq:
                if (amqp is not { Length: > 0 }) throw new InvalidOperationException("Notifications:Transport=rabbitmq needs Notifications:AmqpUrl.");
                return new RabbitMqContractNotifier(new Uri(amqp), loggers.CreateLogger<RabbitMqContractNotifier>());
            case AzureServiceBus:
                return new AzureServiceBusContractNotifier(AzureServiceBusNotifierOptions.From(configuration), loggers.CreateLogger<AzureServiceBusContractNotifier>());
            case AwsSnsSqs:
                return new AwsSnsContractNotifier(AwsSnsNotifierOptions.From(configuration), loggers.CreateLogger<AwsSnsContractNotifier>());
            default:
                throw new InvalidOperationException($"Notifications:Transport '{transport}' is not supported; use {RabbitMq}, {AzureServiceBus} or {AwsSnsSqs} (or leave it unset for no announcements).");
        }
    }
}

public sealed record AzureServiceBusNotifierOptions(string? ConnectionString, string? FullyQualifiedNamespace, string Topic)
{
    /// <summary>The topic the registry sends to and every listening application subscribes to. It is never created by the registry.</summary>
    public const string DefaultTopic = ContractPublished.ExchangeName;

    public static AzureServiceBusNotifierOptions From(IConfiguration configuration)
    {
        var section = configuration.GetSection("Notifications:AzureServiceBus");
        var connection = section["ConnectionString"];
        var ns = section["FullyQualifiedNamespace"];
        var hasConnection = connection is { Length: > 0 };
        var hasNamespace = ns is { Length: > 0 };
        if (hasConnection == hasNamespace)
            throw new InvalidOperationException("Notifications:Transport=azureservicebus needs exactly one of Notifications:AzureServiceBus:ConnectionString and Notifications:AzureServiceBus:FullyQualifiedNamespace (a managed identity).");
        if (hasConnection)
        {
            try { _ = ServiceBusConnectionStringProperties.Parse(connection!); }
            catch (Exception ex) when (ex is FormatException or ArgumentException) { throw new InvalidOperationException($"Notifications:AzureServiceBus:ConnectionString is not a valid Service Bus connection string: {ex.Message}"); }
        }
        var topic = section["Topic"] is { Length: > 0 } t ? t : DefaultTopic;
        return new AzureServiceBusNotifierOptions(hasConnection ? connection : null, hasNamespace ? ns : null, topic);
    }
}

/// <summary>
/// Announces to a Service Bus topic (default <c>polytransit.contracts</c>), with the canonical body and the notification's event id as the broker
/// message id. The registry needs only Send on the topic and never creates it. Best effort: it never throws and never waits more than a few seconds.
/// </summary>
public sealed class AzureServiceBusContractNotifier : IContractNotifier, IAsyncDisposable
{
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan TimeToLive = TimeSpan.FromHours(1);
    private readonly AzureServiceBusNotifierOptions _options;
    private readonly ILogger<AzureServiceBusContractNotifier> _logger;
    private readonly TimeProvider _time;
    private readonly Lazy<ServiceBusClient> _client;
    private readonly Lazy<ServiceBusSender> _sender;

    public AzureServiceBusContractNotifier(AzureServiceBusNotifierOptions options, ILogger<AzureServiceBusContractNotifier> logger, TimeProvider? time = null)
    {
        _options = options;
        _logger = logger;
        _time = time ?? TimeProvider.System;
        var clientOptions = new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = Budget } };
        _client = new Lazy<ServiceBusClient>(() => options.ConnectionString is { } cs
            ? new ServiceBusClient(cs, clientOptions)
            : new ServiceBusClient(options.FullyQualifiedNamespace, new Azure.Identity.DefaultAzureCredential(), clientOptions), LazyThreadSafetyMode.PublicationOnly);
        _sender = new Lazy<ServiceBusSender>(() => _client.Value.CreateSender(options.Topic), LazyThreadSafetyMode.PublicationOnly);
    }

    public async Task PublishedAsync(ContractDefinition contract, CancellationToken cancellationToken)
    {
        var notification = new ContractPublished(Guid.NewGuid().ToString(), contract.Identity.Name, contract.Identity.Version, contract.Hash, _time.GetUtcNow());
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(Budget);
        try
        {
            var message = new ServiceBusMessage(ContractNotification.Serialize(notification))
            {
                MessageId = notification.EventId, ContentType = "application/json", Subject = ContractPublished.Type, TimeToLive = TimeToLive,
            };
            await _sender.Value.SendMessageAsync(message, budget.Token);
            _logger.LogInformation("Announced {Contract}:{Version} on Service Bus topic {Topic} ({EventId})", contract.Identity.Name, contract.Identity.Version, _options.Topic, notification.EventId);
        }
        catch (Exception ex)
        {
            // Never fail a registration over a notification; receivers reconcile with the registry.
            _logger.LogWarning("Could not announce {Contract}:{Version} on Service Bus topic {Topic}: {Reason}. Receivers will pick it up when they reconcile.",
                contract.Identity.Name, contract.Identity.Version, _options.Topic, ex.Message);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_sender.IsValueCreated) await _sender.Value.DisposeAsync();
        if (_client.IsValueCreated) await _client.Value.DisposeAsync();
    }
}

public sealed record AwsSnsNotifierOptions(string? Region, string? ServiceUrl, string NamePrefix, string? AccountId, string? TopicArn)
{
    public const string DefaultPrefix = "pt-";

    /// <summary>Test seam: explicit credentials instead of the default AWS chain (a role, the environment).</summary>
    public AWSCredentials? Credentials { get; init; }

    /// <summary>The SNS topic name for these options: the same escaping and prefix the SDKs use for event topics, so it can never collide with a contract's topic.</summary>
    public string TopicName => TopicFor(NamePrefix);

    /// <summary>The one region the client and the topic ARN both use: the setting, then the environment, then the region inside a configured topic ARN, then <c>us-east-1</c> for an emulator. Null when none applies.</summary>
    public string? EffectiveRegion =>
        Region ?? Environment.GetEnvironmentVariable("AWS_REGION") ?? Environment.GetEnvironmentVariable("AWS_DEFAULT_REGION")
        ?? (TopicArn is { } arn && arn.Split(':') is { Length: > 3 } parts && parts[3].Length > 0 ? parts[3] : null)
        ?? (ServiceUrl is not null ? "us-east-1" : null);

    /// <summary>The adapter's naming (<c>AwsSnsSqsNames.TopicFor</c>) for the control "contract": a test keeps the two identical, so the registry needs no reference to the adapter and its SDK.</summary>
    public static string TopicFor(string prefix)
    {
        if (!System.Text.RegularExpressions.Regex.IsMatch(prefix, @"^[A-Za-z0-9_-]+\z")) throw new ArgumentException("The prefix may contain only letters, digits, hyphens and underscores.");
        var name = prefix + ContractPublished.ExchangeName.Replace("_", "_u").Replace(".", "_p").Replace("/", "_s");
        if (name.Length > 256) throw new ArgumentException("The topic name is longer than 256 characters.");
        return name;
    }

    public static AwsSnsNotifierOptions From(IConfiguration configuration)
    {
        var section = configuration.GetSection("Notifications:AwsSnsSqs");
        var prefix = section["NamePrefix"] is { Length: > 0 } p ? p : DefaultPrefix;
        var options = new AwsSnsNotifierOptions(section["Region"] is { Length: > 0 } r ? r : null, section["ServiceUrl"] is { Length: > 0 } u ? u : null, prefix,
            section["AccountId"] is { Length: > 0 } a ? a : null, section["TopicArn"] is { Length: > 0 } t ? t : null);
        if (options.EffectiveRegion is null)
            throw new InvalidOperationException("Notifications:Transport=awssnssqs needs a region: Notifications:AwsSnsSqs:Region, AWS_REGION or AWS_DEFAULT_REGION, a TopicArn (its region is used), or a ServiceUrl for an emulator.");
        try { _ = options.TopicName; }
        catch (ArgumentException ex) { throw new InvalidOperationException($"Notifications:AwsSnsSqs:NamePrefix '{prefix}' is not valid: {ex.Message}"); }
        return options;
    }
}

/// <summary>
/// Announces to the SNS topic <c>pt-polytransit_pcontracts</c> (prefix and escaping as for every event topic; a contract is never named `polytransit.contracts`, so it cannot collide), with the canonical body. The registry needs only
/// <c>sns:Publish</c> on that topic (plus <c>sts:GetCallerIdentity</c>, which needs no permission, when no account id or topic ARN is configured) and never
/// creates the topic. Best effort: it never throws and never waits more than a few seconds.
/// </summary>
public sealed class AwsSnsContractNotifier : IContractNotifier, IDisposable
{
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(5);
    private readonly AwsSnsNotifierOptions _options;
    private readonly ILogger<AwsSnsContractNotifier> _logger;
    private readonly TimeProvider _time;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Lazy<AmazonSimpleNotificationServiceClient> _sns;
    private string? _topicArn;

    public AwsSnsContractNotifier(AwsSnsNotifierOptions options, ILogger<AwsSnsContractNotifier> logger, TimeProvider? time = null)
    {
        _options = options;
        _logger = logger;
        _time = time ?? TimeProvider.System;
        _sns = new Lazy<AmazonSimpleNotificationServiceClient>(() =>
        {
            var config = new AmazonSimpleNotificationServiceConfig { Timeout = Budget, MaxErrorRetry = 0 };
            Apply(config);
            return _options.Credentials is { } c ? new AmazonSimpleNotificationServiceClient(c, config) : new AmazonSimpleNotificationServiceClient(config);
        }, LazyThreadSafetyMode.PublicationOnly);
    }

    public async Task PublishedAsync(ContractDefinition contract, CancellationToken cancellationToken)
    {
        var notification = new ContractPublished(Guid.NewGuid().ToString(), contract.Identity.Name, contract.Identity.Version, contract.Hash, _time.GetUtcNow());
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(Budget);
        try
        {
            var arn = await TopicArnAsync(budget.Token);
            await _sns.Value.PublishAsync(new PublishRequest { TopicArn = arn, Message = System.Text.Encoding.UTF8.GetString(ContractNotification.Serialize(notification)) }, budget.Token);
            _logger.LogInformation("Announced {Contract}:{Version} on SNS topic {Topic} ({EventId})", contract.Identity.Name, contract.Identity.Version, arn, notification.EventId);
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Could not announce {Contract}:{Version} on SNS topic {Topic}: {Reason}. Receivers will pick it up when they reconcile.",
                contract.Identity.Name, contract.Identity.Version, _options.TopicArn ?? _options.TopicName, ex.Message);
        }
    }

    private void Apply(ClientConfig config)
    {
        var region = _options.EffectiveRegion!;
        if (_options.ServiceUrl is { } url) { config.ServiceURL = url; config.AuthenticationRegion = region; }
        else config.RegionEndpoint = RegionEndpoint.GetBySystemName(region);
    }

    private async Task<string> TopicArnAsync(CancellationToken cancellationToken)
    {
        if (_topicArn is { } known) return known;
        if (_options.TopicArn is { } configured) return _topicArn = configured;
        await _gate.WaitAsync(cancellationToken);
        try
        {
            if (_topicArn is { } again) return again;
            var account = _options.AccountId;
            if (account is null)
            {
                var config = new AmazonSecurityTokenServiceConfig { Timeout = Budget, MaxErrorRetry = 0 };
                Apply(config);
                using var sts = _options.Credentials is { } c ? new AmazonSecurityTokenServiceClient(c, config) : new AmazonSecurityTokenServiceClient(config);
                account = (await sts.GetCallerIdentityAsync(new GetCallerIdentityRequest(), cancellationToken)).Account;
            }
            var region = _options.EffectiveRegion!;
            var partition = region.StartsWith("cn-", StringComparison.Ordinal) ? "aws-cn" : region.StartsWith("us-gov-", StringComparison.Ordinal) ? "aws-us-gov" : "aws";
            return _topicArn = $"arn:{partition}:sns:{region}:{account}:{_options.TopicName}";
        }
        finally { _gate.Release(); }
    }

    public void Dispose() { if (_sns.IsValueCreated) _sns.Value.Dispose(); }
}
