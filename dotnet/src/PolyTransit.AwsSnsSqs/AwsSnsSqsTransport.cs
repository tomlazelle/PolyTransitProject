using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Amazon;
using Amazon.Runtime;
using Amazon.SecurityToken;
using Amazon.SecurityToken.Model;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Configuration;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Notifications;
using PolyTransit.Transport;
using SnsAttribute = Amazon.SimpleNotificationService.Model.MessageAttributeValue;
using SqsAttribute = Amazon.SQS.Model.MessageAttributeValue;

namespace PolyTransit.AwsSnsSqs;

/// <summary>
/// The AWS SNS/SQS event transport (docs/aws-sns-sqs.md, ADR 017): an event goes to an SNS topic named after its contract; each consuming application owns a Standard SQS queue per contract, subscribed to the
/// topic with raw message delivery, so the canonical JSON arrives as the queue message body and the PolyTransit headers as one message attribute. Workers of one application compete on its queue. A parking
/// queue (SQS dead-letter queue) holds failed messages. Commands (PT-807) go straight to one SQS queue per endpoint and contract, <c>&lt;endpoint&gt;__&lt;contract&gt;__cmd</c>, with no SNS involved; a command to a queue that does not exist is an
/// <see cref="EndpointNotFoundException"/>. Request/response (docs/request-response-cloud-design.md) uses one short-lived reply queue per process; FIFO and scheduling are not supported (<see cref="UnsupportedTransportCapabilityException"/>).
/// </summary>
public sealed partial class AwsSnsSqsTransport(
    MessagingOptions messagingOptions,
    AwsSnsSqsOptions options,
    ILogger<AwsSnsSqsTransport> logger,
    AwsContractNotificationListener? notifications = null) : IMessageTransport, IConsumerTransport, IRequestTransport, ICommandTransport, IEventRouteTransport, ITransportStatus, ITransportCapabilities, ITransportDestinations
{
    /// <summary>The single message attribute that carries every PolyTransit header (SNS and SQS allow only ten attributes, and the envelope has more headers than that).</summary>
    public const string HeadersAttribute = "polytransit-headers";

    /// <summary>Why a message was parked: <c>fault</c>, <c>invalid</c> or <c>unrecognized</c>.</summary>
    public const string ParkedReasonAttribute = "polytransit-parked-reason";

    public const string ParkedDetailAttribute = "polytransit-parked-detail";

    private readonly ConcurrentDictionary<string, string> _topicArns = new();
    private readonly ConcurrentDictionary<string, string> _commandUrls = new();
    private volatile Task[] _loops = [];
    private volatile Task[] _monitors = [];
    private readonly SemaphoreSlim _accountLock = new(1, 1);
    private AmazonSimpleNotificationServiceClient? _sns;
    private AmazonSQSClient? _sqs;
    private AmazonSQSClient? _receiver;   // its own timeout: a long poll legitimately takes WaitTimeSeconds
    private string? _callerAccount;
    private RetrySchedule _retry = new(5, TimeSpan.Zero, TimeSpan.Zero, 1, false);
    private CancellationTokenSource _polling = new();
    private CancellationTokenSource _stopping = new();
    private long _lastProblemTicks;   // UTC ticks of the last connection problem; 0 = none
    private int _inFlight;

    public string Provider => "aws-sns-sqs";

    public string EventDestination(string contractName) => AwsSnsSqsNames.TopicFor(options.NamePrefix, contractName);

    public string CommandDestination(string endpoint, string contractName) => AwsSnsSqsNames.CommandQueueFor(options.NamePrefix, endpoint, contractName);

    /// <summary>Events, consuming, commands and route provisioning come from the interfaces. The adapter creates topics, queues and subscriptions when asked and works against pre-created ones.</summary>
    public TransportCapabilities Capabilities => TransportCapabilities.CreatesResources | TransportCapabilities.PreprovisionedResources | TransportCapabilities.FailedMessageInspect | TransportCapabilities.FailedMessageCount | TransportCapabilities.FailedMessageReplay | (notifications is not null ? TransportCapabilities.ContractNotifications : TransportCapabilities.None);

    private string ApplicationName => messagingOptions.ApplicationName ?? "messaging";

    private static readonly TimeSpan ProblemWindow = TimeSpan.FromSeconds(30);

    /// <summary>False before start, after stop, when a polling loop has ended, and for 30 seconds after the last connection problem a call reported.</summary>
    public bool IsConnected =>
        _sqs is not null && _sns is not null
        && Array.TrueForAll(_loops, l => !l.IsCompleted)
        && DateTime.UtcNow.Ticks - Interlocked.Read(ref _lastProblemTicks) > ProblemWindow.Ticks;

    private void NoteProblem() => Interlocked.Exchange(ref _lastProblemTicks, DateTime.UtcNow.Ticks);

    private void ClearProblem() => Interlocked.Exchange(ref _lastProblemTicks, 0);

    /// <summary>A failure that says AWS could not be reached right now: startup may retry it.</summary>
    private static bool IsUnreachable(Exception ex) => ex switch
    {
        AmazonServiceException service => service.StatusCode == 0 || service.StatusCode >= System.Net.HttpStatusCode.InternalServerError,
        AmazonClientException client => client.InnerException is HttpRequestException or System.Net.Sockets.SocketException or TimeoutException or IOException or TaskCanceledException,   // no answer from AWS at all; a credentials or configuration error is not this
        HttpRequestException or TimeoutException or System.Net.Sockets.SocketException => true,
        _ => false,
    };

    public Task StartAsync(CancellationToken cancellationToken)
    {
        options.Validate();
        DisposeClients();   // a retried start must not leak the previous attempt's clients
        _polling = new CancellationTokenSource();
        _stopping = new CancellationTokenSource();
        _callerAccount = null;
        var timeout = options.OperationTimeout;
        // The region is resolved here, once, so ARNs built by hand use the same one the SDK talks to.
        _region = options.Region is { Length: > 0 } r ? r
            : options.ServiceUrl is { Length: > 0 } ? "us-east-1"
            : FallbackRegionFactory.GetRegionEndpoint()?.SystemName
              ?? throw new InvalidOperationException("No AWS region: set AwsSnsSqsOptions.Region or the AWS_REGION environment variable.");
        var region = RegionEndpoint.GetBySystemName(_region);
        if (options.ServiceUrl is { Length: > 0 } url)
        {
            var authRegion = _region;
            _sns = Create(new AmazonSimpleNotificationServiceConfig { ServiceURL = url, AuthenticationRegion = authRegion, Timeout = timeout, MaxErrorRetry = options.MaxRetries }, c => new AmazonSimpleNotificationServiceClient(c), (cr, c) => new AmazonSimpleNotificationServiceClient(cr, c));
            _sqs = Create(new AmazonSQSConfig { ServiceURL = url, AuthenticationRegion = authRegion, Timeout = timeout, MaxErrorRetry = options.MaxRetries }, c => new AmazonSQSClient(c), (cr, c) => new AmazonSQSClient(cr, c));
        }
        else
        {
            _sns = Create(new AmazonSimpleNotificationServiceConfig { RegionEndpoint = region, Timeout = timeout, MaxErrorRetry = options.MaxRetries }, c => new AmazonSimpleNotificationServiceClient(c), (cr, c) => new AmazonSimpleNotificationServiceClient(cr, c));
            _sqs = Create(new AmazonSQSConfig { RegionEndpoint = region, Timeout = timeout, MaxErrorRetry = options.MaxRetries }, c => new AmazonSQSClient(c), (cr, c) => new AmazonSQSClient(cr, c));
        }
        var receiveTimeout = timeout + TimeSpan.FromSeconds(options.WaitTimeSeconds);
        _receiver = options.ServiceUrl is { Length: > 0 } serviceUrl
            ? Create(new AmazonSQSConfig { ServiceURL = serviceUrl, AuthenticationRegion = _region, Timeout = receiveTimeout, MaxErrorRetry = 0 }, c => new AmazonSQSClient(c), (cr, c) => new AmazonSQSClient(cr, c))
            : Create(new AmazonSQSConfig { RegionEndpoint = region, Timeout = receiveTimeout, MaxErrorRetry = 0 }, c => new AmazonSQSClient(c), (cr, c) => new AmazonSQSClient(cr, c));
        return PrepareAsync(cancellationToken);
    }

    private TClient Create<TConfig, TClient>(TConfig config, Func<TConfig, TClient> withDefaults, Func<AWSCredentials, TConfig, TClient> withCredentials) =>
        options.Credentials is { } credentials ? withCredentials(credentials, config) : withDefaults(config);

    private async Task PrepareAsync(CancellationToken cancellationToken)
    {
        // A publisher declares its topics when it starts, as the RabbitMQ transport declares its exchanges.
        try
        {
            foreach (var type in messagingOptions.Publishers)
                await EnsureEventRouteAsync(ContractMetadata.GetIdentity(type).Name, cancellationToken);
            if (notifications is not null)
                await notifications.StartAsync(_sqs!, _sns!, _receiver!, options,
                    await TopicArnAsync(AwsSnsSqsNames.TopicFor(options.NamePrefix, ContractPublished.ExchangeName), cancellationToken), ApplicationName, cancellationToken);
        }
        catch
        {
            DisposeClients();   // startup failed: do not keep half-started clients (a retry starts again)
            throw;
        }
    }

    private void DisposeClients()
    {
        _topicArns.Clear();
        _commandUrls.Clear();
        _sns?.Dispose();
        _sqs?.Dispose();
        _receiver?.Dispose();
        _sns = null;
        _sqs = null;
        _receiver = null;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        // Stop receiving; handlers already running get ShutdownTimeout, then they are cancelled and their messages are given back.
        if (notifications is not null) await notifications.StopAsync();
        _polling.Cancel();
        var loops = Task.WhenAll(_loops);
        if (await Task.WhenAny(loops, Task.Delay(options.ShutdownTimeout + TimeSpan.FromSeconds(1), cancellationToken)) != loops)
        {
            logger.LogWarning("{Count} message(s) still running after the shutdown timeout; cancelling them (SQS will deliver them again)", Volatile.Read(ref _inFlight));
            _stopping.Cancel();
            if (await Task.WhenAny(loops, Task.Delay(TimeSpan.FromSeconds(10), cancellationToken)) != loops)
                logger.LogError("A handler did not stop after being cancelled; closing the connection anyway");
        }
        if (loops.IsCompleted)
        {
            try { await loops; }
            catch (Exception ex) { logger.LogWarning(ex, "Error while stopping SQS consumers"); }
        }
        _stopping.Cancel();
        await StopRepliesAsync();   // after the handlers: one that is still finishing may send a request of its own
        try { await Task.WhenAll(_monitors); } catch (Exception ex) { logger.LogDebug(ex, "Parking monitor ended with an error"); }
        _loops = [];
        _monitors = [];
        DisposeClients();
    }

    // ---- provisioning -------------------------------------------------------------------------------------------

    private string _region = "us-east-1";

    private string Region => _region;

    private string Partition => Region.StartsWith("cn-", StringComparison.Ordinal) ? "aws-cn" : Region.StartsWith("us-gov-", StringComparison.Ordinal) ? "aws-us-gov" : "aws";

    private async Task<string> CallerAccountAsync(CancellationToken cancellationToken)
    {
        if (_callerAccount is { } known) return known;
        await _accountLock.WaitAsync(cancellationToken);
        try
        {
            if (_callerAccount is { } again) return again;
            var config = new AmazonSecurityTokenServiceConfig { Timeout = options.OperationTimeout, MaxErrorRetry = options.MaxRetries };
            if (options.ServiceUrl is { Length: > 0 } url) { config.ServiceURL = url; config.AuthenticationRegion = _region; }
            else config.RegionEndpoint = RegionEndpoint.GetBySystemName(_region);
            using var sts = options.Credentials is { } credentials ? new AmazonSecurityTokenServiceClient(credentials, config) : new AmazonSecurityTokenServiceClient(config);
            return _callerAccount = (await sts.GetCallerIdentityAsync(new GetCallerIdentityRequest(), cancellationToken)).Account;
        }
        finally { _accountLock.Release(); }
    }

    private async Task<string> TopicAccountAsync(CancellationToken cancellationToken) => options.AccountId is { Length: > 0 } a ? a : await CallerAccountAsync(cancellationToken);

    private async Task<string> TopicArnAsync(string topicName, CancellationToken cancellationToken) =>
        $"arn:{Partition}:sns:{Region}:{await TopicAccountAsync(cancellationToken)}:{topicName}";

    public async Task EnsureEventRouteAsync(string contractName, CancellationToken cancellationToken)
    {
        var sns = _sns ?? throw new InvalidOperationException("The AWS SNS/SQS transport has not been started.");
        var topic = AwsSnsSqsNames.TopicFor(options.NamePrefix, contractName);
        if (_topicArns.ContainsKey(topic)) return;
        try
        {
            string arn;
            if (options.ProvisioningMode == TransportProvisioningMode.CreateIfMissing)
            {
                try
                {
                    arn = (await sns.CreateTopicAsync(new CreateTopicRequest(topic), cancellationToken)).TopicArn;   // idempotent: returns the existing topic
                    logger.LogInformation("Topology ensured: topic {Topic}", topic);
                }
                catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Unauthorized(topic, "create", ex); }
            }
            else
            {
                arn = await TopicArnAsync(topic, cancellationToken);
                if (options.VerifyTopics)
                {
                    try { await sns.GetTopicAttributesAsync(arn, cancellationToken); }
                    catch (Amazon.SimpleNotificationService.Model.NotFoundException ex)
                    {
                        throw new TransportResourceMissingException(topic, $"The SNS topic '{topic}' ({arn}) does not exist. Create it (and a queue and subscription per consuming application), or set ProvisioningMode to CreateIfMissing.", ex);
                    }
                    catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Unauthorized(topic, "check", ex); }
                }
            }
            _topicArns[topic] = arn;
        }
        catch (Exception ex) when (IsUnreachable(ex)) { throw new TransportUnavailableException($"AWS could not be reached while preparing topic '{topic}': {ex.Message}", ex); }
    }

    internal static bool IsDenied(AmazonServiceException ex) =>
        ex.ErrorCode is "AuthorizationError" or "AccessDenied" or "AccessDeniedException" or "KMS.AccessDeniedException" or "InvalidClientTokenId" or "SignatureDoesNotMatch" or "UnrecognizedClientException"
        || ex.StatusCode is System.Net.HttpStatusCode.Forbidden or System.Net.HttpStatusCode.Unauthorized;

    private static TransportResourceMissingException Unauthorized(string resource, string action, Exception inner) =>
        new(resource, $"Not authorized to {action} '{resource}'. CreateIfMissing needs sns:CreateTopic, sqs:CreateQueue, sns:Subscribe and sqs:SetQueueAttributes; VerifyExisting needs sqs:GetQueueUrl, sqs:GetQueueAttributes, sns:GetTopicAttributes and sns:ListSubscriptionsByTopic (see docs/aws-sns-sqs.md).", inner);

    /// <summary>The queue URLs of one consumed contract: its queue and its parking queue, created or verified according to the provisioning mode.</summary>
    private sealed record ConsumerQueues(string Name, string Url, string ParkingUrl);

    private async Task<ConsumerQueues> EnsureConsumerAsync(string contractName, bool command, CancellationToken cancellationToken)
    {
        try { return command ? await EnsureCommandQueuesAsync(contractName, cancellationToken) : await EnsureConsumerCoreAsync(contractName, cancellationToken); }
        catch (Exception ex) when (IsUnreachable(ex)) { throw new TransportUnavailableException($"AWS could not be reached while preparing the queue of '{contractName}': {ex.Message}", ex); }
    }

    private async Task<ConsumerQueues> EnsureConsumerCoreAsync(string contractName, CancellationToken cancellationToken)
    {
        var sqs = _sqs ?? throw new InvalidOperationException("The AWS SNS/SQS transport has not been started.");
        var sns = _sns!;
        var topicName = AwsSnsSqsNames.TopicFor(options.NamePrefix, contractName);
        var queueName = AwsSnsSqsNames.QueueFor(options.NamePrefix, ApplicationName, contractName);
        var parkingName = AwsSnsSqsNames.ParkingQueueFor(queueName);

        if (options.ProvisioningMode == TransportProvisioningMode.CreateIfMissing)
        {
            try
            {
                var topicArn = (await sns.CreateTopicAsync(new CreateTopicRequest(topicName), cancellationToken)).TopicArn;
                _topicArns[topicName] = topicArn;
                var parkingUrl = await CreateQueueAsync(sqs, parkingName, new Dictionary<string, string> { ["MessageRetentionPeriod"] = "1209600" }, cancellationToken);   // 14 days: time to look
                var parkingArn = await QueueArnAsync(sqs, parkingUrl, cancellationToken);
                var queueArn = $"arn:{Partition}:sqs:{Region}:{await CallerAccountAsync(cancellationToken)}:{queueName}";
                var url = await CreateQueueAsync(sqs, queueName, new Dictionary<string, string>
                {
                    ["VisibilityTimeout"] = ((int)options.VisibilityTimeout.TotalSeconds).ToString(),
                    ["MessageRetentionPeriod"] = ((int)options.MessageRetention.TotalSeconds).ToString(),
                    ["RedrivePolicy"] = JsonSerializer.Serialize(new { deadLetterTargetArn = parkingArn, maxReceiveCount = options.MaxReceiveCount }),
                    ["Policy"] = QueuePolicy(queueArn, topicArn),
                }, cancellationToken);
                queueArn = await QueueArnAsync(sqs, url, cancellationToken);
                string? sdlArn = null;
                if (options.SubscriptionDeadLetterQueue)
                {
                    var sdlName = AwsSnsSqsNames.SubscriptionDeadLetterQueueFor(queueName);
                    var sdlQueueArn = $"arn:{Partition}:sqs:{Region}:{await CallerAccountAsync(cancellationToken)}:{sdlName}";
                    var sdlUrl = await CreateQueueAsync(sqs, sdlName, new Dictionary<string, string> { ["MessageRetentionPeriod"] = "1209600", ["Policy"] = QueuePolicy(sdlQueueArn, topicArn) }, cancellationToken);   // SNS must be allowed to write to it (an existing queue is used as it is)
                    sdlArn = await QueueArnAsync(sqs, sdlUrl, cancellationToken);
                }
                // An existing subscription is never altered (and never subscribed again with other attributes, which SNS refuses): it is used as it is, and one that lacks the requested dead-letter queue is reported, not silently run without.
                if (await ExistingSubscriptionAsync(sns, topicArn, queueArn, cancellationToken) is { } existing)
                {
                    if (sdlArn is not null && !RedrivesTo(existing, sdlArn))
                        throw new TransportResourceMissingException(queueName, $"The existing SNS subscription of queue '{queueName}' to topic '{topicName}' has no redrive policy pointing at its dead-letter queue ({sdlArn}), and an existing subscription is never altered. Set its RedrivePolicy to {{\"deadLetterTargetArn\":\"{sdlArn}\"}}, or turn SubscriptionDeadLetterQueue off.");
                }
                else
                {
                    var subscription = new Dictionary<string, string> { ["RawMessageDelivery"] = "true" };
                    if (sdlArn is not null) subscription["RedrivePolicy"] = JsonSerializer.Serialize(new { deadLetterTargetArn = sdlArn });
                    await sns.SubscribeAsync(new SubscribeRequest { TopicArn = topicArn, Protocol = "sqs", Endpoint = queueArn, ReturnSubscriptionArn = true, Attributes = subscription }, cancellationToken);
                }
                logger.LogInformation("Topology ensured: queue {Queue} subscribed to topic {Topic}", queueName, topicName);
                return new ConsumerQueues(queueName, url, parkingUrl);
            }
            catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Unauthorized(queueName, "create", ex); }
        }

        // VerifyExisting: a read-only look; nothing is created.
        try
        {
            var url = await QueueUrlAsync(sqs, queueName, "queue", cancellationToken);
            var parking = await QueueUrlAsync(sqs, parkingName, "parking queue", cancellationToken);
            var queueArn = await QueueArnAsync(sqs, url, cancellationToken);
            var topicArn = await TopicArnAsync(topicName, cancellationToken);
            string? sdlArn = null;
            if (options.SubscriptionDeadLetterQueue)
            {
                var sdlName = AwsSnsSqsNames.SubscriptionDeadLetterQueueFor(queueName);
                sdlArn = await QueueArnAsync(sqs, await QueueUrlAsync(sqs, sdlName, "subscription dead-letter queue", cancellationToken), cancellationToken);
            }
            await VerifySubscriptionAsync(sns, topicArn, topicName, queueArn, queueName, sdlArn, cancellationToken);
            _topicArns[topicName] = topicArn;
            return new ConsumerQueues(queueName, url, parking);
        }
        catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Unauthorized(queueName, "check", ex); }
    }

    /// <summary>The command queue of this application for <paramref name="contractName"/> and its parking queue: no topic, no subscription, no queue policy for SNS.</summary>
    private async Task<ConsumerQueues> EnsureCommandQueuesAsync(string contractName, CancellationToken cancellationToken)
    {
        var sqs = _sqs ?? throw new InvalidOperationException("The AWS SNS/SQS transport has not been started.");
        var queueName = AwsSnsSqsNames.CommandQueueFor(options.NamePrefix, ApplicationName, contractName);
        var parkingName = AwsSnsSqsNames.ParkingQueueFor(queueName);
        try
        {
            if (options.ProvisioningMode == TransportProvisioningMode.CreateIfMissing)
            {
                var parkingUrl = await CreateQueueAsync(sqs, parkingName, new Dictionary<string, string> { ["MessageRetentionPeriod"] = "1209600" }, cancellationToken);
                var parkingArn = await QueueArnAsync(sqs, parkingUrl, cancellationToken);
                var url = await CreateQueueAsync(sqs, queueName, new Dictionary<string, string>
                {
                    ["VisibilityTimeout"] = ((int)options.VisibilityTimeout.TotalSeconds).ToString(),
                    ["MessageRetentionPeriod"] = ((int)options.MessageRetention.TotalSeconds).ToString(),
                    ["RedrivePolicy"] = JsonSerializer.Serialize(new { deadLetterTargetArn = parkingArn, maxReceiveCount = options.MaxReceiveCount }),
                }, cancellationToken);
                logger.LogInformation("Topology ensured: command queue {Queue}", queueName);
                return new ConsumerQueues(queueName, url, parkingUrl);
            }
            return new ConsumerQueues(queueName, await QueueUrlAsync(sqs, queueName, "command queue", cancellationToken), await QueueUrlAsync(sqs, parkingName, "parking queue", cancellationToken));
        }
        catch (AmazonServiceException ex) when (IsDenied(ex)) { throw Unauthorized(queueName, "create or check", ex); }
    }

    private async Task<string> CreateQueueAsync(IAmazonSQS sqs, string name, Dictionary<string, string> attributes, CancellationToken cancellationToken)
    {
        try { return (await sqs.CreateQueueAsync(new CreateQueueRequest { QueueName = name, Attributes = attributes }, cancellationToken)).QueueUrl; }
        catch (QueueNameExistsException)
        {
            // Never altered afterwards: an existing queue with other settings is used as it is.
            logger.LogInformation("Queue {Queue} already exists with other settings; using it as it is. Its policy must allow the topic to send to it (docs/aws-sns-sqs.md)", name);
            return (await sqs.GetQueueUrlAsync(name, cancellationToken)).QueueUrl;
        }
    }

    private static async Task<string> QueueUrlAsync(IAmazonSQS sqs, string name, string kind, CancellationToken cancellationToken)
    {
        try { return (await sqs.GetQueueUrlAsync(name, cancellationToken)).QueueUrl; }
        catch (QueueDoesNotExistException ex)
        {
            throw new TransportResourceMissingException(name, $"The SQS {kind} '{name}' does not exist. Create it (see docs/aws-sns-sqs.md), or set ProvisioningMode to CreateIfMissing.", ex);
        }
    }

    private static async Task<string> QueueArnAsync(IAmazonSQS sqs, string url, CancellationToken cancellationToken) =>
        (await sqs.GetQueueAttributesAsync(new GetQueueAttributesRequest { QueueUrl = url, AttributeNames = ["QueueArn"] }, cancellationToken)).QueueARN
        ?? throw new InvalidOperationException($"SQS returned no QueueArn for {url}.");

    private static async Task VerifySubscriptionAsync(IAmazonSimpleNotificationService sns, string topicArn, string topic, string queueArn, string queue, string? expectedDeadLetterArn, CancellationToken cancellationToken)
    {
        string? next = null;
        try
        {
            do
            {
                var page = await sns.ListSubscriptionsByTopicAsync(new ListSubscriptionsByTopicRequest { TopicArn = topicArn, NextToken = next }, cancellationToken);
                foreach (var subscription in (page.Subscriptions ?? []).Where(s => s.Protocol == "sqs" && s.Endpoint == queueArn))
                {
                    var attributes = (await sns.GetSubscriptionAttributesAsync(subscription.SubscriptionArn, cancellationToken)).Attributes
                        ?? throw new InvalidOperationException($"SNS returned no attributes for subscription {subscription.SubscriptionArn}.");
                    if (!(attributes.TryGetValue("RawMessageDelivery", out var raw) && string.Equals(raw, "true", StringComparison.OrdinalIgnoreCase)))
                        throw new TransportResourceMissingException(queue, $"The SNS subscription of queue '{queue}' to topic '{topic}' does not use raw message delivery; PolyTransit needs RawMessageDelivery=true so the queue message is the canonical envelope.");
                    if (expectedDeadLetterArn is not null && !RedrivesTo(attributes, expectedDeadLetterArn))
                        throw new TransportResourceMissingException(queue, $"The SNS subscription of queue '{queue}' to topic '{topic}' has no redrive policy pointing at its dead-letter queue ({expectedDeadLetterArn}), so messages SNS cannot deliver are lost. Set the subscription's RedrivePolicy to {{\"deadLetterTargetArn\":\"{expectedDeadLetterArn}\"}}; that queue's policy must let sns.amazonaws.com send to it (docs/aws-sns-sqs.md). Nothing was changed.");
                    return;
                }
                next = page.NextToken;
            }
            while (next is not null);
        }
        catch (Amazon.SimpleNotificationService.Model.NotFoundException ex)
        {
            throw new TransportResourceMissingException(topic, $"The SNS topic '{topic}' ({topicArn}) does not exist. Create it, or set ProvisioningMode to CreateIfMissing.", ex);
        }
        throw new TransportResourceMissingException(queue, $"Queue '{queue}' is not subscribed to topic '{topic}'. Subscribe it with raw message delivery (docs/aws-sns-sqs.md), or set ProvisioningMode to CreateIfMissing.");
    }

    /// <summary>The attributes of this queue's subscription to the topic, or null if it has none.</summary>
    private static async Task<IDictionary<string, string>?> ExistingSubscriptionAsync(IAmazonSimpleNotificationService sns, string topicArn, string queueArn, CancellationToken cancellationToken)
    {
        string? next = null;
        do
        {
            var page = await sns.ListSubscriptionsByTopicAsync(new ListSubscriptionsByTopicRequest { TopicArn = topicArn, NextToken = next }, cancellationToken);
            foreach (var subscription in (page.Subscriptions ?? []).Where(s => s.Protocol == "sqs" && s.Endpoint == queueArn))
                return (await sns.GetSubscriptionAttributesAsync(subscription.SubscriptionArn, cancellationToken)).Attributes ?? new Dictionary<string, string>();
            next = page.NextToken;
        }
        while (next is not null);
        return null;
    }

    private static bool RedrivesTo(IDictionary<string, string> attributes, string arn)
    {
        if (!attributes.TryGetValue("RedrivePolicy", out var json) || string.IsNullOrWhiteSpace(json)) return false;
        try { using var doc = JsonDocument.Parse(json); return doc.RootElement.TryGetProperty("deadLetterTargetArn", out var t) && string.Equals(t.GetString(), arn, StringComparison.Ordinal); }
        catch (JsonException) { return false; }
    }

    private static string QueuePolicy(string queueArn, string topicArn) => JsonSerializer.Serialize(new
    {
        Version = "2012-10-17",
        Statement = new[]
        {
            new Dictionary<string, object>
            {
                ["Sid"] = "polytransit-sns-to-sqs",
                ["Effect"] = "Allow",
                ["Principal"] = new { Service = "sns.amazonaws.com" },
                ["Action"] = "sqs:SendMessage",
                ["Resource"] = queueArn,
                ["Condition"] = new { ArnEquals = new Dictionary<string, string> { ["aws:SourceArn"] = topicArn } },
            },
        },
    });

    // ---- publishing -----------------------------------------------------------------------------------------------

    public async Task PublishAsync(OutboundTransportMessage message, CancellationToken cancellationToken)
    {
        if (message.Endpoint is { } endpoint)
        {
            await SendCommandAsync(endpoint, message, cancellationToken);
            return;
        }
        var sns = _sns ?? throw new InvalidOperationException("The AWS SNS/SQS transport has not been started.");
        var topic = AwsSnsSqsNames.TopicFor(options.NamePrefix, message.ContractName);
        try
        {
            var arn = _topicArns.TryGetValue(topic, out var known) ? known : await TopicArnAsync(topic, cancellationToken);
            var response = await sns.PublishAsync(new PublishRequest
            {
                TopicArn = arn,
                Message = Encoding.UTF8.GetString(message.Body.Span),
                MessageAttributes = new Dictionary<string, SnsAttribute> { [HeadersAttribute] = new() { DataType = "String", StringValue = JsonSerializer.Serialize(message.Headers) } },
            }, cancellationToken);
            ClearProblem();
            AwsSnsSqsTelemetry.Published.Add(1, new KeyValuePair<string, object?>("topic", topic));
            // response.MessageId is SNS's own id, not the PolyTransit message id (x-message-id in the headers), which is what consumers deduplicate on.
            logger.LogDebug("SNS accepted {MessageId} for {Topic} as {SnsMessageId}", message.Headers.GetValueOrDefault(MessageHeaders.MessageId), topic, response.MessageId);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch (Exception ex) when (ex is AmazonServiceException or AmazonClientException or HttpRequestException or TimeoutException or TaskCanceledException or ObjectDisposedException or InvalidOperationException or System.Net.Sockets.SocketException)
        {
            throw Translate(topic, ex);
        }
    }

    /// <summary>A command: straight to its endpoint's SQS queue, never through SNS. A queue that does not exist is <see cref="EndpointNotFoundException"/>.</summary>
    private async Task SendCommandAsync(string endpoint, OutboundTransportMessage message, CancellationToken cancellationToken)
    {
        var sqs = _sqs ?? throw new InvalidOperationException("The AWS SNS/SQS transport has not been started.");
        string queue;
        try { queue = AwsSnsSqsNames.CommandQueueFor(options.NamePrefix, endpoint, message.ContractName); }
        catch (TransportResourceMissingException ex)
        {
            // No queue of that name can exist, so no such endpoint does.
            AwsSnsSqsTelemetry.PublishFailed.Add(1, new KeyValuePair<string, object?>("topic", endpoint), new KeyValuePair<string, object?>("kind", "command"), new KeyValuePair<string, object?>("outcome", "unroutable"));
            throw new EndpointNotFoundException(endpoint, ex.Message);
        }
        string? armed = null;
        var sent = false;
        try
        {
            armed = await ArmReplyAsync(message, cancellationToken);   // a request: the reply queue exists and is being read before the request leaves
            if (!_commandUrls.TryGetValue(queue, out var url))
            {
                url = (await sqs.GetQueueUrlAsync(new GetQueueUrlRequest { QueueName = queue, QueueOwnerAWSAccountId = options.CommandQueueOwnerAccountId is { Length: > 0 } owner ? owner : null }, cancellationToken)).QueueUrl;
                _commandUrls[queue] = url;
            }
            var response = await sqs.SendMessageAsync(new SendMessageRequest
            {
                QueueUrl = url,
                MessageBody = Encoding.UTF8.GetString(message.Body.Span),
                MessageAttributes = new Dictionary<string, SqsAttribute> { [HeadersAttribute] = new() { DataType = "String", StringValue = JsonSerializer.Serialize(message.Headers) } },
            }, cancellationToken);
            sent = true;
            ClearProblem();
            AwsSnsSqsTelemetry.Published.Add(1, new KeyValuePair<string, object?>("topic", queue), new KeyValuePair<string, object?>("kind", "command"));
            logger.LogDebug("SQS accepted command {MessageId} for {Queue} as {SqsMessageId}", message.Headers.GetValueOrDefault(MessageHeaders.MessageId), queue, response.MessageId);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch (Exception ex) when (ex is QueueDoesNotExistException or AmazonServiceException { ErrorCode: "AWS.SimpleQueueService.NonExistentQueue" or "QueueDoesNotExist" })
        {
            _commandUrls.TryRemove(queue, out _);   // a queue created later is found
            AwsSnsSqsTelemetry.PublishFailed.Add(1, new KeyValuePair<string, object?>("topic", queue), new KeyValuePair<string, object?>("kind", "command"), new KeyValuePair<string, object?>("outcome", "unroutable"));
            throw new EndpointNotFoundException(endpoint,
                $"SQS has no queue '{queue}': the endpoint '{endpoint}' does not exist for this contract (no worker of it has provisioned it, or this identity may not see it), so the command was not sent.");
        }
        catch (Exception ex) when (ex is AmazonServiceException or AmazonClientException or HttpRequestException or TimeoutException or TaskCanceledException or ObjectDisposedException or System.Net.Sockets.SocketException)
        {
            throw Translate(queue, ex, "SQS", "queue");
        }
        finally { if (!sent) Disarm(armed); }   // a request that never left has nobody to answer it
    }

    /// <summary>Puts an AWS failure into PolyTransit's publish-outcome vocabulary. A failure that leaves it unclear whether SNS took the message is reported as unknown.</summary>
    private Exception Translate(string topic, Exception ex, string service = "SNS", string kind = "topic")
    {
        string outcome;
        Exception result;
        switch (ex)
        {
            case TransportResourceMissingException missing:
                outcome = "not_sent";
                result = missing;
                break;
            case Amazon.SimpleNotificationService.Model.NotFoundException:
                outcome = "not_sent";
                result = new TransportResourceMissingException(topic, $"The SNS topic '{topic}' does not exist. Create it, or set ProvisioningMode to CreateIfMissing.", ex);
                break;
            case AmazonServiceException denied when IsDenied(denied):
                outcome = "rejected";
                result = new PublishRejectedException($"Not authorized to publish to '{topic}': {ex.Message}");
                break;
            case AmazonServiceException { ErrorCode: "InvalidParameter" or "InvalidParameterValue" or "ValidationError" or "EndpointDisabled" or "KMSDisabled" or "KMSInvalidState" or "KMSNotFound" }:
                outcome = "rejected";
                result = new PublishRejectedException($"{service} refused the message for {kind} '{topic}': {ex.Message}");
                break;
            case AmazonServiceException { ErrorCode: "Throttled" or "ThrottledException" or "Throttling" or "ThrottlingException" or "KMSThrottling" }:   // transient: clears with the load
                outcome = "not_sent";
                result = new TransportUnavailableException($"{service} did not accept the message for {kind} '{topic}' ({ex.Message}); try again later.", ex);
                break;
            case ObjectDisposedException:
                outcome = "not_sent";
                result = new TransportUnavailableException("The AWS SNS/SQS transport is stopped.", ex);
                break;
            case InvalidOperationException when ex.Message.Contains("not been started", StringComparison.Ordinal):
                throw ex;
            default:   // a timeout, a connection failure or a server error: the message may or may not have been accepted
                NoteProblem();
                outcome = "unknown";
                result = new PublishOutcomeUnknownException($"{service} did not confirm the message for {kind} '{topic}' ({ex.Message}). It may or may not have been accepted.", ex);
                break;
        }
        AwsSnsSqsTelemetry.PublishFailed.Add(1, new KeyValuePair<string, object?>("topic", topic), new KeyValuePair<string, object?>("outcome", outcome));
        return result;
    }

    // ---- consuming ------------------------------------------------------------------------------------------------

    public async Task StartConsumingAsync(IReadOnlyCollection<ConsumerEndpoint> endpoints, CancellationToken cancellationToken)
    {
        options.Validate();
        if (_sqs is null) throw new InvalidOperationException("The AWS SNS/SQS transport has not been started.");
        _retry = messagingOptions.CreateRetrySchedule();   // validates the retry settings before anything starts

        // Phase 1 verifies or creates every queue, so a missing one fails startup before any handler runs; phase 2 starts receiving and cannot fail.
        var prepared = new List<(ConsumerEndpoint Endpoint, ConsumerQueues Queues)>();
        foreach (var endpoint in endpoints) prepared.Add((endpoint, await EnsureConsumerAsync(endpoint.Contract.Name, endpoint.IsCommand, cancellationToken)));
        foreach (var (endpoint, queues) in prepared)
        {
            var loop = Task.Run(() => PollAsync(endpoint, queues));
            _loops = [.. _loops, loop];
            if (options.ParkingDepthInterval > TimeSpan.Zero) _monitors = [.. _monitors, Task.Run(() => MonitorParkingAsync(queues))];
            logger.LogInformation("Consumer started on queue {Queue} for contract {Contract}", queues.Name, endpoint.Contract);
        }
    }

    private async Task PollAsync(ConsumerEndpoint endpoint, ConsumerQueues queues)
    {
        var sqs = _sqs!;
        var stop = _polling.Token;
        var slots = new SemaphoreSlim(options.MaxConcurrentCalls, options.MaxConcurrentCalls);
        var running = new ConcurrentDictionary<Task, byte>();
        try
        {
            while (!stop.IsCancellationRequested)
            {
                await slots.WaitAsync(stop);
                var want = 1;
                while (want < 10 && await slots.WaitAsync(0)) want++;   // take every free slot (up to a batch of ten): never fetch more than can be handled now
                List<Message> batch;
                try
                {
                    var response = await (_receiver ?? sqs).ReceiveMessageAsync(new ReceiveMessageRequest
                    {
                        QueueUrl = queues.Url,
                        MaxNumberOfMessages = want,
                        WaitTimeSeconds = options.WaitTimeSeconds,
                        VisibilityTimeout = (int)Math.Ceiling(options.VisibilityTimeout.TotalSeconds),
                        MessageAttributeNames = ["All"],
                        MessageSystemAttributeNames = ["ApproximateReceiveCount"],
                    }, stop);
                    ClearProblem();
                    batch = response.Messages ?? [];
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested) { slots.Release(want); break; }
                catch (Exception ex)
                {
                    slots.Release(want);
                    NoteProblem();
                    logger.LogWarning(ex, "Receiving from SQS queue {Queue} failed; trying again shortly", queues.Name);
                    try { await Task.Delay(TimeSpan.FromSeconds(2), stop); } catch (OperationCanceledException) { break; }   // never a hot loop
                    continue;
                }
                if (batch.Count < want) slots.Release(want - batch.Count);
                foreach (var message in batch)
                {
                    Interlocked.Increment(ref _inFlight);
                    var task = Task.Run(async () =>
                    {
                        try { await HandleAsync(endpoint, queues, message); }
                        finally { Interlocked.Decrement(ref _inFlight); slots.Release(); }
                    });
                    running[task] = 0;
                    _ = task.ContinueWith(t => running.TryRemove(t, out _), TaskScheduler.Default);
                }
            }
        }
        catch (OperationCanceledException) { /* stopping */ }
        // Receiving has stopped: let the running handlers finish within the shutdown timeout, then cancel them.
        var drained = Task.WhenAll(running.Keys);
        if (await Task.WhenAny(drained, Task.Delay(options.ShutdownTimeout)) != drained)
        {
            _stopping.Cancel();
            await Task.WhenAny(drained, Task.Delay(TimeSpan.FromSeconds(5)));
        }
    }

    /// <summary>Reads the parking queue's depth now and then, for the <c>polytransit.aws.parking_depth</c> gauge. Never affects consuming.</summary>
    private async Task MonitorParkingAsync(ConsumerQueues queues)
    {
        var stop = _polling.Token;
        var failures = 0;
        try
        {
            while (!stop.IsCancellationRequested)
            {
                try
                {
                    var attributes = await _sqs!.GetQueueAttributesAsync(new GetQueueAttributesRequest { QueueUrl = queues.ParkingUrl, AttributeNames = ["ApproximateNumberOfMessages"] }, stop);
                    AwsSnsSqsTelemetry.SetParkingDepth(queues.Name, attributes.ApproximateNumberOfMessages);
                    failures = 0;
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested) { break; }
                catch (Exception ex)
                {
                    // A missing series must be visible: warn on the first failure, and after three in a row stop reporting a value that is no longer true.
                    if (failures++ == 0) logger.LogWarning(ex, "Could not read the parking queue depth of {Queue} (sqs:GetQueueAttributes on its parking queue); the parking_depth metric may be stale", queues.Name);
                    if (failures == 3) AwsSnsSqsTelemetry.ClearParkingDepth(queues.Name);
                }
                await Task.Delay(options.ParkingDepthInterval, stop);
            }
        }
        catch (OperationCanceledException) { /* stopping */ }
        AwsSnsSqsTelemetry.ClearParkingDepth(queues.Name);
    }

    private static Dictionary<string, string>? ReadHeaders(Message message)
    {
        if (message.MessageAttributes is null || !message.MessageAttributes.TryGetValue(HeadersAttribute, out var attribute) || attribute.StringValue is not { Length: > 0 } json) return null;
        try { return JsonSerializer.Deserialize<Dictionary<string, string>>(json) is { } map ? new Dictionary<string, string>(map, StringComparer.OrdinalIgnoreCase) : null; }
        catch (JsonException) { return null; }
    }

    private async Task HandleAsync(ConsumerEndpoint endpoint, ConsumerQueues queues, Message message)
    {
        ClearProblem();
        var stopping = _stopping.Token;
        var tags = new KeyValuePair<string, object?>("queue", queues.Name);
        using var handlerDone = new CancellationTokenSource();
        Task? extender = null;
        try
        {
            var headers = ReadHeaders(message);
            if (headers is null || !headers.ContainsKey(MessageHeaders.MessageId))
            {
                // Not a PolyTransit message (raw delivery off, or someone wrote to the queue): never handled, never lost, never looped.
                AwsSnsSqsTelemetry.Unrecognized.Add(1, tags);
                logger.LogWarning("SQS message {SqsMessageId} on {Queue} has no PolyTransit headers; parking it", message.MessageId, queues.Name);
                await ParkAsync(queues, message, new Dictionary<string, string>(), "unrecognized", "no polytransit-headers attribute (is RawMessageDelivery on?)");
                return;
            }

            extender = ExtendVisibilityAsync(queues, message, handlerDone.Token);
            var inbound = new InboundTransportMessage(Encoding.UTF8.GetBytes(message.Body), headers);
            var result = await endpoint.Handler.HandleAsync(inbound, stopping);
            await handlerDone.CancelAsync();
            switch (result.Disposition)
            {
                case InboundDisposition.Ack:
                    await DeleteAsync(queues, message);
                    break;

                case InboundDisposition.Retry:
                {
                    // Wait in SQS, not here: a copy with the new attempt count becomes visible after the delay, then the original is deleted.
                    var failedAttempt = ReadRetryCount(headers) + 1;
                    var copy = new Dictionary<string, string>(headers)
                    {
                        [MessageHeaders.RetryCount] = failedAttempt.ToString(),
                        [MessageHeaders.RetryReason] = result.Reason ?? "consumer failed",
                        [MessageHeaders.RetryTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
                    };
                    await RedeliverAsync(queues, message, copy, TimeSpan.FromMilliseconds(_retry.DelayMs(failedAttempt)));
                    await DeleteAsync(queues, message);
                    break;
                }

                case InboundDisposition.Defer:
                {
                    var delay = TimeSpan.FromMilliseconds(_retry.DelayMs(Math.Max(1, ReadRetryCount(headers))));
                    if (delay <= TimeSpan.Zero) delay = TimeSpan.FromSeconds(1);
                    var copy = new Dictionary<string, string>(headers) { [MessageHeaders.RetryReason] = result.Reason ?? "deferred" };
                    await RedeliverAsync(queues, message, copy, delay);
                    await DeleteAsync(queues, message);
                    break;
                }

                case InboundDisposition.Invalid:
                {
                    var parked = new Dictionary<string, string>(headers)
                    {
                        [MessageHeaders.InvalidErrors] = JsonSerializer.Serialize((result.Errors ?? []).Select(e => new { path = e.Path, message = e.Message })),
                        [MessageHeaders.InvalidTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
                        [MessageHeaders.InvalidConsumer] = ApplicationName,
                    };
                    await ParkAsync(queues, message, parked, "invalid", result.Reason ?? "invalid message");
                    logger.LogWarning("Invalid message parked on {Queue}: {Reason}", queues.Name, result.Reason);
                    await NotifyFailureAsync(endpoint, inbound, result.Disposition);
                    break;
                }

                case InboundDisposition.Fault:
                {
                    var parked = new Dictionary<string, string>(headers)
                    {
                        [MessageHeaders.ErrorTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
                        [MessageHeaders.ErrorConsumer] = ApplicationName,
                    };
                    await ParkAsync(queues, message, parked, "fault", result.Reason ?? "consumer failed");
                    logger.LogError("Message parked on {Queue} after repeated consumer failures: {Reason}", queues.Name, result.Reason);
                    await NotifyFailureAsync(endpoint, inbound, result.Disposition);
                    break;
                }

                default: // Discard
                    await DeleteAsync(queues, message);
                    await NotifyFailureAsync(endpoint, inbound, result.Disposition);
                    break;
            }
            AwsSnsSqsTelemetry.Settled.Add(1, tags, new KeyValuePair<string, object?>("disposition", result.Disposition.ToString()));
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            // Shutdown timeout elapsed mid-handler: make the message visible now, so another instance gets it now, not when the visibility timeout ends.
            await AbandonQuietlyAsync(queues, message);
        }
        catch (Exception ex)
        {
            // Includes a lost connection mid-flight: SQS delivers it again. Pause so a broken dependency cannot cause a hot redelivery loop.
            logger.LogError(ex, "Failed to complete delivery from {Queue}; it will be delivered again", queues.Name);
            try { await Task.Delay(TimeSpan.FromSeconds(1), stopping); } catch (OperationCanceledException) { }
            await AbandonQuietlyAsync(queues, message);
        }
        finally
        {
            if (!handlerDone.IsCancellationRequested) await handlerDone.CancelAsync();
            if (extender is not null) try { await extender; } catch { /* the extender never throws; belt and braces */ }
        }
    }

    /// <summary>SQS has no lock renewal: while the handler runs, the visibility timeout is pushed forward at half its length, up to <see cref="AwsSnsSqsOptions.MaxVisibilityExtension"/>.</summary>
    private async Task ExtendVisibilityAsync(ConsumerQueues queues, Message message, CancellationToken handlerDone)
    {
        var visibility = (int)Math.Ceiling(options.VisibilityTimeout.TotalSeconds);
        var every = TimeSpan.FromSeconds(Math.Max(1, visibility / 2.0));
        var started = DateTime.UtcNow;
        try
        {
            while (!handlerDone.IsCancellationRequested)
            {
                await Task.Delay(every, handlerDone);
                if (DateTime.UtcNow - started >= options.MaxVisibilityExtension) return;   // the handler outlived the allowance: the message becomes visible and is delivered again
                await _sqs!.ChangeMessageVisibilityAsync(queues.Url, message.ReceiptHandle, visibility, CancellationToken.None);
                AwsSnsSqsTelemetry.VisibilityExtended.Add(1, new KeyValuePair<string, object?>("queue", queues.Name));
            }
        }
        catch (OperationCanceledException) { /* the handler finished */ }
        catch (Exception ex) { logger.LogWarning(ex, "Could not extend the visibility of a message on {Queue}; it may be delivered again", queues.Name); }
    }

    private Task DeleteAsync(ConsumerQueues queues, Message message) => _sqs!.DeleteMessageAsync(queues.Url, message.ReceiptHandle, CancellationToken.None);

    private async Task AbandonQuietlyAsync(ConsumerQueues queues, Message message)
    {
        try
        {
            await _sqs!.ChangeMessageVisibilityAsync(queues.Url, message.ReceiptHandle, 0, CancellationToken.None);
            AwsSnsSqsTelemetry.Abandoned.Add(1, new KeyValuePair<string, object?>("queue", queues.Name));
        }
        catch (Exception ex) { logger.LogDebug(ex, "Could not release a delivery (its visibility has probably ended); SQS delivers it again"); }
    }

    /// <summary>A copy of the delivery that becomes visible after <paramref name="delay"/> (SQS allows at most 15 minutes of delivery delay; a longer delay is shortened to it).</summary>
    private Task RedeliverAsync(ConsumerQueues queues, Message original, Dictionary<string, string> headers, TimeSpan delay) =>
        _sqs!.SendMessageAsync(new SendMessageRequest
        {
            QueueUrl = queues.Url,
            MessageBody = original.Body,
            DelaySeconds = (int)Math.Clamp(Math.Ceiling(delay.TotalSeconds), 0, 900),
            MessageAttributes = new Dictionary<string, SqsAttribute> { [HeadersAttribute] = new() { DataType = "String", StringValue = JsonSerializer.Serialize(headers) } },
        }, CancellationToken.None);

    /// <summary>Moves the message to the parking queue with the reason and diagnostics, then deletes it from the queue: written first, so a crash in between duplicates it rather than losing it.</summary>
    private async Task ParkAsync(ConsumerQueues queues, Message original, Dictionary<string, string> headers, string reason, string detail)
    {
        var attributes = new Dictionary<string, SqsAttribute>
        {
            [ParkedReasonAttribute] = new() { DataType = "String", StringValue = reason },
            [ParkedDetailAttribute] = new() { DataType = "String", StringValue = Detail(detail) },
        };
        if (headers.Count > 0) attributes[HeadersAttribute] = new SqsAttribute { DataType = "String", StringValue = JsonSerializer.Serialize(headers) };
        else if (original.MessageAttributes is not null && original.MessageAttributes.TryGetValue(HeadersAttribute, out var existing)) attributes[HeadersAttribute] = new SqsAttribute { DataType = "String", StringValue = existing.StringValue };
        await _sqs!.SendMessageAsync(new SendMessageRequest { QueueUrl = queues.ParkingUrl, MessageBody = original.Body, MessageAttributes = attributes }, CancellationToken.None);
        await DeleteAsync(queues, original);
    }

    /// <summary>SQS refuses an empty attribute and a split surrogate pair: substitute a placeholder and cut on a character boundary.</summary>
    private static string Detail(string detail)
    {
        if (string.IsNullOrWhiteSpace(detail)) return "(no detail)";
        if (detail.Length <= 1024) return detail;
        var cut = char.IsHighSurrogate(detail[1023]) ? 1023 : 1024;
        return detail[..cut];
    }

    private async Task NotifyFailureAsync(ConsumerEndpoint endpoint, InboundTransportMessage inbound, InboundDisposition disposition)
    {
        if (endpoint.Handler is not IInboundFailureNotifier notifier) return;
        try { await notifier.NotifyFailureAsync(inbound, disposition, CancellationToken.None); }
        catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Could not notify the handler of a failed delivery"); }
    }

    private static int ReadRetryCount(IReadOnlyDictionary<string, string> headers) =>
        headers.TryGetValue(MessageHeaders.RetryCount, out var v) && int.TryParse(v, out var n) && n >= 0 ? n : 0;
}
