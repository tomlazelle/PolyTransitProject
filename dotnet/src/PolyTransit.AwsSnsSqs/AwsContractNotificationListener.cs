using System.Text;
using System.Text.Json;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Runtime;
using PolyTransit.Notifications;
using PolyTransit.Transport;

namespace PolyTransit.AwsSnsSqs;

/// <summary>
/// Listens for the registry's contract-published notifications on the SNS topic <c>pt-polytransit_pcontracts</c> (docs/contract-notifications-cloud-design.md). Every running instance owns a
/// queue <c>&lt;prefix&gt;&lt;application&gt;__contracts__&lt;16 hex&gt;</c> subscribed to it with raw delivery, so each one receives every announcement, like the exclusive queue on RabbitMQ. Like the reply
/// queues it is touched every 5 minutes, deleted with its subscription at a graceful stop, and the leftovers of crashed instances are removed at the next start of the same application once
/// untouched for 15 minutes. With <see cref="AwsSnsSqsOptions.NotificationQueue"/> it listens on an existing, already subscribed queue and creates nothing. Notifications are best effort:
/// duplicates and malformed bodies are dropped, and <c>onResync</c> runs after the listener starts and after a receive problem.
/// </summary>
public sealed class AwsContractNotificationListener(
    Func<ContractPublished, CancellationToken, Task> handler,
    Func<CancellationToken, Task>? onResync,
    ILogger<AwsContractNotificationListener> logger,
    int dedupeCapacity = 1024)
{
    private static readonly TimeSpan MaxIdle = TimeSpan.FromMinutes(15);
    private static readonly TimeSpan TouchEvery = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan ResyncDelay = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan MinResyncInterval = TimeSpan.FromMinutes(1);
    private readonly ContractNotificationDispatcher _dispatcher = new(handler, logger, dedupeCapacity);
    private CancellationTokenSource _stopping = new();
    private DateTimeOffset _lastResync = DateTimeOffset.MinValue;
    private IAmazonSQS? _sqs;
    private IAmazonSimpleNotificationService? _sns;
    private IAmazonSQS? _receiver;
    private AwsSnsSqsOptions? _options;
    private string? _topicArn, _application;
    private string? _ownedQueue, _queueUrl, _queueArn, _subscriptionArn;
    private Task _loop = Task.CompletedTask;
    private int _resyncScheduled;
    private bool _touchToggle;

    /// <summary>The queue this instance listens on, once started.</summary>
    public string? Queue { get; private set; }

    internal async Task StartAsync(IAmazonSQS sqs, IAmazonSimpleNotificationService sns, IAmazonSQS receiver, AwsSnsSqsOptions options, string topicArn, string applicationName, CancellationToken cancellationToken)
    {
        _stopping.Dispose();   // a transport that stops and starts again gets a live token, not the cancelled one of the previous run
        _stopping = new CancellationTokenSource();
        _lastResync = DateTimeOffset.MinValue;
        (_sqs, _sns, _receiver, _options, _topicArn, _application) = (sqs, sns, receiver, options, topicArn, applicationName);
        var topicName = topicArn[(topicArn.LastIndexOf(':') + 1)..];
        if (options.NotificationQueue is { Length: > 0 } named)
        {
            Queue = named;
            try { _queueUrl = (await sqs.GetQueueUrlAsync(named, cancellationToken)).QueueUrl; }
            catch (QueueDoesNotExistException ex) { throw new TransportResourceMissingException(named, $"The notification queue '{named}' does not exist; create it and subscribe it to the SNS topic '{topicName}' with raw message delivery.", ex); }
            catch (AmazonServiceException ex) when (AwsSnsSqsTransport.IsDenied(ex)) { throw Denied(named, "sqs:GetQueueUrl, sqs:ReceiveMessage and sqs:DeleteMessage", ex); }
        }
        else
        {
            await SweepAbandonedAsync(cancellationToken);
            await CreateOwnQueueAsync(cancellationToken);
        }
        _loop = Task.Run(() => ReceiveLoopAsync(_stopping.Token));
        logger.LogInformation("Listening for contract notifications on {Queue}", Queue);
        ScheduleResync();   // anything announced while no listener existed is repaired by reconciling now
    }

    internal async Task StopAsync()
    {
        _stopping.Cancel();
        try { await _loop; } catch (Exception ex) { logger.LogDebug(ex, "The notification loop ended with an error"); }
        await DeleteOwnQueueAsync();
    }

    private async Task CreateOwnQueueAsync(CancellationToken cancellationToken)
    {
        var options = _options!;
        var name = AwsSnsSqsNames.NotificationQueueFor(options.NamePrefix, _application!, Guid.NewGuid().ToString("N")[..16]);
        var arn = _topicArn!;
        var topicName = arn[(arn.LastIndexOf(':') + 1)..];
        try
        {
            var created = await _sqs!.CreateQueueAsync(new CreateQueueRequest
            {
                QueueName = name,
                Attributes = new Dictionary<string, string> { ["MessageRetentionPeriod"] = "600", ["VisibilityTimeout"] = "30" },
                Tags = new Dictionary<string, string> { ["polytransit:owner"] = _application! },
            }, cancellationToken);
            _queueUrl = created.QueueUrl;
            _ownedQueue = name;
            Queue = name;
            _queueArn = (await _sqs.GetQueueAttributesAsync(_queueUrl, ["QueueArn"], cancellationToken)).QueueARN;
            var policy = JsonSerializer.Serialize(new
            {
                Version = "2012-10-17",
                Statement = new[]
                {
                    new
                    {
                        Effect = "Allow", Principal = new { Service = "sns.amazonaws.com" }, Action = "sqs:SendMessage", Resource = _queueArn,
                        Condition = new { ArnEquals = new Dictionary<string, string> { ["aws:SourceArn"] = _topicArn! } },
                    },
                },
            });
            await _sqs.SetQueueAttributesAsync(new SetQueueAttributesRequest { QueueUrl = _queueUrl, Attributes = new Dictionary<string, string> { ["Policy"] = policy } }, cancellationToken);
            _subscriptionArn = (await _sns!.SubscribeAsync(new SubscribeRequest
            {
                TopicArn = _topicArn, Protocol = "sqs", Endpoint = _queueArn, Attributes = new Dictionary<string, string> { ["RawMessageDelivery"] = "true" },
            }, cancellationToken)).SubscriptionArn;
        }
        catch (Amazon.SimpleNotificationService.Model.NotFoundException ex)
        {
            await DeleteOwnQueueAsync();
            throw new TransportResourceMissingException(topicName, $"The SNS topic '{topicName}' does not exist; create it in your infrastructure code (the registry publishes to it, applications subscribe to it).", ex);
        }
        catch (AmazonServiceException ex) when (AwsSnsSqsTransport.IsDenied(ex))
        {
            await DeleteOwnQueueAsync();
            throw Denied(name, "sqs:CreateQueue, SetQueueAttributes, TagQueue, GetQueueAttributes, DeleteQueue, ListQueues on '" + AwsSnsSqsNames.NotificationQueuePrefixFor(options.NamePrefix, _application!) + "*' and sns:Subscribe, Unsubscribe, ListSubscriptionsByTopic on '" + topicName + "'", ex);
        }
        catch
        {
            await DeleteOwnQueueAsync();
            throw;
        }
    }

    private static TransportResourceMissingException Denied(string resource, string actions, Exception inner) =>
        new(resource, $"Not authorized for contract notifications on '{resource}': the identity needs {actions} (or name an existing, subscribed queue in AwsSnsSqsOptions.NotificationQueue).", inner);

    private async Task DeleteOwnQueueAsync()
    {
        var (sns, sqs) = (_sns, _sqs);
        if (_subscriptionArn is { } subscription && sns is not null)
        {
            _subscriptionArn = null;
            try { await sns.UnsubscribeAsync(subscription); }
            catch (Exception ex) { logger.LogDebug(ex, "Could not remove the notification subscription; the next start of this application removes it"); }
        }
        if (_ownedQueue is not null && _queueUrl is { } url && sqs is not null)
        {
            _ownedQueue = null;
            try { await sqs.DeleteQueueAsync(url); logger.LogInformation("Notification queue {Queue} deleted", Queue); }
            catch (Exception ex) { logger.LogDebug(ex, "Could not delete the notification queue {Queue}; the next start of this application removes it", Queue); }
        }
    }

    private async Task ReceiveLoopAsync(CancellationToken stop)
    {
        var lastTouch = DateTimeOffset.UtcNow;
        var failures = 0;
        while (!stop.IsCancellationRequested)
        {
            try
            {
                var response = await _receiver!.ReceiveMessageAsync(new ReceiveMessageRequest { QueueUrl = _queueUrl, MaxNumberOfMessages = 10, WaitTimeSeconds = _options!.WaitTimeSeconds }, stop);
                failures = 0;
                foreach (var message in response.Messages ?? [])
                {
                    await _dispatcher.OnReceivedAsync(Encoding.UTF8.GetBytes(message.Body), stop);
                    try { await _sqs!.DeleteMessageAsync(_queueUrl, message.ReceiptHandle, stop); }   // best effort: a notification is never retried
                    catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogDebug(ex, "Could not delete a notification message"); }
                }
                if (_ownedQueue is not null && DateTimeOffset.UtcNow - lastTouch >= TouchEvery)
                {
                    lastTouch = DateTimeOffset.UtcNow;
                    _touchToggle = !_touchToggle;   // a different value each time: SQS may not count an unchanged attribute as a modification
                    await _sqs!.SetQueueAttributesAsync(new SetQueueAttributesRequest { QueueUrl = _queueUrl, Attributes = new Dictionary<string, string> { ["VisibilityTimeout"] = _touchToggle ? "31" : "30" } }, stop);
                }
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { return; }
            catch (Exception ex) when (ex is QueueDoesNotExistException or AmazonServiceException { ErrorCode: "AWS.SimpleQueueService.NonExistentQueue" or "QueueDoesNotExist" })
            {
                if (_ownedQueue is not null)
                {
                    // Another instance swept it as abandoned (this one was suspended or cut off for 15 minutes): make a new queue and subscription, or this instance stays deaf.
                    logger.LogWarning("The notification queue {Queue} disappeared; creating a new one", Queue);
                    try
                    {
                        _subscriptionArn = null;
                        _ownedQueue = null;
                        await CreateOwnQueueAsync(stop);
                        lastTouch = DateTimeOffset.UtcNow;
                        ScheduleResync();
                        continue;
                    }
                    catch (OperationCanceledException) when (stop.IsCancellationRequested) { return; }
                    catch (Exception recreate) { logger.LogError(recreate, "Could not recreate the notification queue; trying again"); }
                }
                else logger.LogWarning("The notification queue {Queue} does not exist", Queue);
                try { await Task.Delay(TimeSpan.FromSeconds(30), stop); } catch (OperationCanceledException) { return; }
            }
            catch (Exception ex)
            {
                logger.LogWarning("Contract notification listener problem on {Queue}: {Reason}", Queue, ex.Message);
                ScheduleResync();   // reconcile for what was missed meanwhile (at most once a minute)
                failures++;
                try { await Task.Delay(TimeSpan.FromSeconds(Math.Min(60, 2 << Math.Min(failures, 5))), stop); } catch (OperationCanceledException) { return; }
            }
        }
    }

    /// <summary>Removes this application's notification queues that nothing has touched for 15 minutes, and their subscriptions: the leftovers of crashed instances. Best effort, never a startup failure.</summary>
    private async Task SweepAbandonedAsync(CancellationToken cancellationToken)
    {
        var sqs = _sqs!;
        try
        {
            var prefix = AwsSnsSqsNames.NotificationQueuePrefixFor(_options!.NamePrefix, _application!);
            string? next = null;
            do
            {
                var page = await sqs.ListQueuesAsync(new ListQueuesRequest { QueueNamePrefix = prefix, NextToken = next, MaxResults = 100 }, cancellationToken);
                foreach (var url in page.QueueUrls ?? [])
                {
                    var name = url[(url.LastIndexOf('/') + 1)..];
                    if (name.Length != prefix.Length + 16) continue;
                    try
                    {
                        var attributes = await sqs.GetQueueAttributesAsync(new GetQueueAttributesRequest { QueueUrl = url, AttributeNames = ["LastModifiedTimestamp", "QueueArn"] }, cancellationToken);
                        if (DateTimeOffset.UtcNow - attributes.LastModifiedTimestamp.ToUniversalTime() < MaxIdle) continue;
                        await UnsubscribeEndpointAsync(attributes.QueueARN, cancellationToken);
                        await sqs.DeleteQueueAsync(url, cancellationToken);
                        logger.LogInformation("Deleted the abandoned notification queue {Queue}", name);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogDebug(ex, "Could not clean up notification queue {Queue}", name); }
                }
                next = page.NextToken;
            }
            while (next is not null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning("Could not list this application's notification queues to remove abandoned ones (sqs:ListQueues, sqs:GetQueueAttributes, sqs:DeleteQueue on '{Prefix}*', sns:ListSubscriptionsByTopic, sns:Unsubscribe): {Reason}",
                AwsSnsSqsNames.NotificationQueuePrefixFor(_options!.NamePrefix, _application!), ex.Message);
        }
    }

    private async Task UnsubscribeEndpointAsync(string queueArn, CancellationToken cancellationToken)
    {
        string? next = null;
        do
        {
            var page = await _sns!.ListSubscriptionsByTopicAsync(new ListSubscriptionsByTopicRequest { TopicArn = _topicArn, NextToken = next }, cancellationToken);
            foreach (var subscription in page.Subscriptions ?? [])
                if (subscription.Endpoint == queueArn) await _sns.UnsubscribeAsync(subscription.SubscriptionArn, cancellationToken);
            next = page.NextToken;
        }
        while (next is not null);
    }

    private void ScheduleResync()
    {
        if (onResync is null || _stopping.IsCancellationRequested || DateTimeOffset.UtcNow - _lastResync < MinResyncInterval || Interlocked.Exchange(ref _resyncScheduled, 1) == 1) return;   // at most one reconcile a minute, however long a fault lasts
        _ = Task.Run(async () =>
        {
            try
            {
                await Task.Delay(ResyncDelay, _stopping.Token);
                _lastResync = DateTimeOffset.UtcNow;
                Volatile.Write(ref _resyncScheduled, 0);
                await onResync(_stopping.Token);
            }
            catch (OperationCanceledException) { }
            catch (Exception ex) { Volatile.Write(ref _resyncScheduled, 0); logger.LogError(ex, "Reconciling contracts after a notification listener problem failed"); }
        });
    }
}
