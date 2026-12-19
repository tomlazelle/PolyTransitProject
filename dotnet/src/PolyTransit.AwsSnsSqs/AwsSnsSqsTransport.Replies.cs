using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using Microsoft.Extensions.Logging;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.Transport;
using SqsAttribute = Amazon.SQS.Model.MessageAttributeValue;

namespace PolyTransit.AwsSnsSqs;

// Request/response (docs/request-response-cloud-design.md): SQS cannot receive "only my messages" from a shared queue, so every process owns a short-lived queue
// <prefix><application>__reply__<32 hex>, created when its first request starts and read only while a request is pending.
public sealed partial class AwsSnsSqsTransport
{
    /// <summary>A queue of a process that crashed is deleted by the next start of the same application once it is this old (a live process touches its queue more often).</summary>
    private static readonly TimeSpan ReplyQueueMaxIdle = TimeSpan.FromMinutes(15);
    private static readonly TimeSpan ReplyQueueTouchEvery = TimeSpan.FromMinutes(5);

    private readonly object _replyGate = new();
    private readonly SemaphoreSlim _replyQueueLock = new(1, 1);
    private readonly ConcurrentDictionary<string, DateTimeOffset> _pendingReplies = new();   // request message id -> deadline
    private readonly ConcurrentDictionary<string, string> _replyTargets = new();             // reply queue name -> url (queues of callers)
    private Func<InboundTransportMessage, Task>? _onReply;
    private string? _replyAddress;
    private string? _replyQueueName;
    private string? _replyQueueUrl;
    private Task _replyLoop = Task.CompletedTask;
    private Task _replyKeepAlive = Task.CompletedTask;
    private bool _replyRunning;   // guarded by _replyGate: a loop is reading, or about to
    private CancellationTokenSource _replyCts = new();
    private bool _touchToggle;

    public async Task<string> StartReplyConsumerAsync(Func<InboundTransportMessage, Task> onReply, CancellationToken cancellationToken)
    {
        if (_sqs is null) throw new InvalidOperationException("The AWS SNS/SQS transport has not been started.");
        var instance = Guid.NewGuid().ToString("N");   // new at every start
        var address = ReplyAddresses.QueueName(ApplicationName, instance);
        var queue = AwsSnsSqsNames.ReplyQueueFor(options.NamePrefix, address);   // validates the length now, not at the first request
        _onReply = onReply;
        _replyAddress = address;
        _replyQueueName = queue;
        _replyQueueUrl = null;
        await SweepAbandonedReplyQueuesAsync(queue, cancellationToken);
        logger.LogInformation("Reply address {Address} ready (the queue {Queue} is created by the first request)", address, queue);
        return address;
    }

    /// <summary>Called before a command leaves: when it is a request of this process, make sure its reply queue exists and is being read until the request's deadline.</summary>
    private async Task<string?> ArmReplyAsync(OutboundTransportMessage message, CancellationToken cancellationToken)
    {
        if (_replyAddress is null
            || message.Headers.GetValueOrDefault(MessageHeaders.MessageKind) != MessageHeaders.RequestKind
            || message.Headers.GetValueOrDefault(MessageHeaders.ReplyTo) != _replyAddress
            || message.Headers.GetValueOrDefault(MessageHeaders.MessageId) is not { Length: > 0 } id) return null;
        var deadline = message.Headers.TryGetValue(MessageHeaders.ExpiresAt, out var at)
            && DateTimeOffset.TryParse(at, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed) ? parsed : DateTimeOffset.UtcNow.AddMinutes(1);
        await EnsureReplyQueueAsync(cancellationToken);
        _pendingReplies[id.ToLowerInvariant()] = deadline;
        lock (_replyGate)
        {
            if (!_replyRunning)
            {
                _replyRunning = true;
                var token = _replyCts.Token;
                _replyLoop = Task.Run(() => ReplyLoopAsync(token));
            }
            if (_replyKeepAlive.IsCompleted)
            {
                var token = _replyCts.Token;
                _replyKeepAlive = Task.Run(() => KeepReplyQueueAliveAsync(token));
            }
        }
        return id.ToLowerInvariant();
    }

    /// <summary>Forgets a request that never left (its send failed): nothing can answer it, so nothing should be polled for it.</summary>
    private void Disarm(string? id)
    {
        if (id is not null) _pendingReplies.TryRemove(id, out _);
    }

    /// <summary>
    /// Touches the queue every few minutes for as long as the transport runs, so a sibling instance starting later never takes an idle but live process's queue for an abandoned one
    /// (the queue is only read while a request is pending, but it must stay alive in between).
    /// </summary>
    private async Task KeepReplyQueueAliveAsync(CancellationToken stop)
    {
        try
        {
            while (!stop.IsCancellationRequested)
            {
                await Task.Delay(ReplyQueueTouchEvery, stop);
                try
                {
                    // A different value each time: SQS may not count an unchanged attribute as a modification.
                    _touchToggle = !_touchToggle;
                    await _sqs!.SetQueueAttributesAsync(new SetQueueAttributesRequest { QueueUrl = _replyQueueUrl, Attributes = new Dictionary<string, string> { ["VisibilityTimeout"] = _touchToggle ? "31" : "30" } }, stop);
                }
                catch (Exception ex) when (ex is QueueDoesNotExistException || ex is AmazonServiceException { ErrorCode: "AWS.SimpleQueueService.NonExistentQueue" or "QueueDoesNotExist" })
                {
                    _replyQueueUrl = null;   // taken from under us: the next request creates it again
                }
                catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogDebug(ex, "Could not refresh the reply queue {Queue}", _replyQueueName); }
            }
        }
        catch (OperationCanceledException) { /* stopping */ }
    }

    private async Task EnsureReplyQueueAsync(CancellationToken cancellationToken)
    {
        if (_replyQueueUrl is not null) return;
        await _replyQueueLock.WaitAsync(cancellationToken);
        try
        {
            if (_replyQueueUrl is not null) return;
            var sqs = _sqs ?? throw new InvalidOperationException("The AWS SNS/SQS transport has not been started.");
            try
            {
                // Created even under VerifyExisting (the single exception, docs/request-response-cloud-design.md): a per-process queue cannot exist in infrastructure code.
                var response = await sqs.CreateQueueAsync(new CreateQueueRequest
                {
                    QueueName = _replyQueueName,
                    Attributes = new Dictionary<string, string>
                    {
                        ["MessageRetentionPeriod"] = "60",   // the SQS minimum: a reply is useless after the caller's wait
                        ["VisibilityTimeout"] = "30",
                    },
                    Tags = new Dictionary<string, string> { ["polytransit:owner"] = ApplicationName },
                }, cancellationToken);
                _replyQueueUrl = response.QueueUrl;
                logger.LogInformation("Reply queue {Queue} created", _replyQueueName);
            }
            catch (AmazonServiceException ex) when (IsDenied(ex))
            {
                throw new TransportResourceMissingException(_replyQueueName!, $"Not authorized to create the reply queue '{_replyQueueName}' (sqs:CreateQueue and sqs:TagQueue on '{AwsSnsSqsNames.ReplyQueuePrefixFor(options.NamePrefix, ApplicationName)}*'). A requesting application needs this even with VerifyExisting: its reply queue is private to the process and cannot be pre-created.", ex);
            }
            catch (Exception ex) when (IsUnreachable(ex)) { throw new TransportUnavailableException($"AWS could not be reached while creating the reply queue '{_replyQueueName}': {ex.Message}", ex); }
        }
        finally { _replyQueueLock.Release(); }
    }

    /// <summary>Reads the reply queue while any request is pending (long polling: nothing is received, and nothing is billed beyond one poll per wait, once none is).</summary>
    private async Task ReplyLoopAsync(CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            var now = DateTimeOffset.UtcNow;
            foreach (var (id, deadline) in _pendingReplies) if (deadline < now) _pendingReplies.TryRemove(id, out _);
            lock (_replyGate)
            {
                if (_pendingReplies.IsEmpty) { _replyRunning = false; return; }   // idle: no receive calls until the next request (decided under the lock, so a request arming now starts a new loop)
            }
            try
            {
                var response = await (_receiver ?? _sqs!).ReceiveMessageAsync(new ReceiveMessageRequest
                {
                    QueueUrl = _replyQueueUrl, MaxNumberOfMessages = 10, WaitTimeSeconds = options.WaitTimeSeconds, MessageAttributeNames = ["All"],
                }, stop);
                ClearProblem();
                foreach (var message in response.Messages ?? [])
                {
                    try
                    {
                        var headers = ReadHeaders(message);
                        if (headers is not null && headers.ContainsKey(MessageHeaders.MessageId))
                        {
                            if (headers.TryGetValue(MessageHeaders.InReplyTo, out var inReplyTo)) _pendingReplies.TryRemove(inReplyTo.ToLowerInvariant(), out _);
                            await _onReply!(new InboundTransportMessage(Encoding.UTF8.GetBytes(message.Body), headers));
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Could not process a reply from {Queue}", _replyQueueName); }
                    try { await _sqs!.DeleteMessageAsync(_replyQueueUrl, message.ReceiptHandle, stop); }   // a reply is never retried: a lost reply is a timeout
                    catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogDebug(ex, "Could not delete a reply message"); }
                }
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { lock (_replyGate) _replyRunning = false; return; }
            catch (Exception ex) when (ex is QueueDoesNotExistException || ex is AmazonServiceException { ErrorCode: "AWS.SimpleQueueService.NonExistentQueue" or "QueueDoesNotExist" })
            {
                // Taken from under us (an operator, a sweeper): create it again so the next reply can land; the replies already sent to it are lost and those requests time out.
                logger.LogWarning("The reply queue {Queue} disappeared; creating it again", _replyQueueName);
                _replyQueueUrl = null;
                try { await EnsureReplyQueueAsync(stop); }
                catch (Exception inner) when (inner is not OperationCanceledException) { logger.LogWarning(inner, "Could not create the reply queue {Queue} again", _replyQueueName); try { await Task.Delay(TimeSpan.FromSeconds(2), stop); } catch (OperationCanceledException) { lock (_replyGate) _replyRunning = false; return; } }
            }
            catch (Exception ex)
            {
                NoteProblem();
                logger.LogWarning(ex, "Receiving from the reply queue {Queue} failed; trying again shortly (pending requests time out if it does not recover)", _replyQueueName);
                try { await Task.Delay(TimeSpan.FromSeconds(2), stop); } catch (OperationCanceledException) { lock (_replyGate) _replyRunning = false; return; }
            }
        }
    }

    public async Task PublishReplyAsync(string replyTo, ReadOnlyMemory<byte> body, IReadOnlyDictionary<string, string> headers, CancellationToken cancellationToken)
    {
        var sqs = _sqs ?? throw new InvalidOperationException("The AWS SNS/SQS transport has not been started.");
        var queue = AwsSnsSqsNames.ReplyQueueFor(options.NamePrefix, replyTo);   // only ever a reply queue
        try
        {
            if (!_replyTargets.TryGetValue(queue, out var url))
            {
                url = (await sqs.GetQueueUrlAsync(new GetQueueUrlRequest { QueueName = queue, QueueOwnerAWSAccountId = options.CommandQueueOwnerAccountId is { Length: > 0 } owner ? owner : null }, cancellationToken)).QueueUrl;
                if (_replyTargets.Count > 1000) _replyTargets.Clear();
                _replyTargets[queue] = url;
            }
            await sqs.SendMessageAsync(new SendMessageRequest
            {
                QueueUrl = url,
                MessageBody = Encoding.UTF8.GetString(body.Span),
                MessageAttributes = new Dictionary<string, SqsAttribute> { [HeadersAttribute] = new() { DataType = "String", StringValue = JsonSerializer.Serialize(headers) } },
            }, cancellationToken);
            ClearProblem();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
        catch (Exception ex) when (ex is QueueDoesNotExistException or AmazonServiceException { ErrorCode: "AWS.SimpleQueueService.NonExistentQueue" or "QueueDoesNotExist" })
        {
            _replyTargets.TryRemove(queue, out _);
            logger.LogDebug("Dropped a reply to {ReplyTo}: the caller no longer exists", replyTo);   // nobody is waiting; as on RabbitMQ, not an error
        }
        catch (Exception ex) when (ex is AmazonServiceException or AmazonClientException or HttpRequestException or TimeoutException or TaskCanceledException or ObjectDisposedException or System.Net.Sockets.SocketException)
        {
            throw Translate(queue, ex, "SQS", "queue");
        }
    }

    /// <summary>Deletes this application's reply queues that nothing has touched for 15 minutes: the leftovers of crashed processes. Best effort, never a startup failure.</summary>
    private async Task SweepAbandonedReplyQueuesAsync(string ownQueue, CancellationToken cancellationToken)
    {
        var sqs = _sqs!;
        try
        {
            var prefix = AwsSnsSqsNames.ReplyQueuePrefixFor(options.NamePrefix, ApplicationName);
            string? next = null;
            do
            {
                var page = await sqs.ListQueuesAsync(new ListQueuesRequest { QueueNamePrefix = prefix, NextToken = next, MaxResults = 100 }, cancellationToken);
                foreach (var url in page.QueueUrls ?? [])
                {
                    var name = url[(url.LastIndexOf('/') + 1)..];
                    if (name == ownQueue || name.Length != prefix.Length + 32) continue;
                    try
                    {
                        var attributes = await sqs.GetQueueAttributesAsync(new GetQueueAttributesRequest { QueueUrl = url, AttributeNames = ["LastModifiedTimestamp"] }, cancellationToken);
                        if (DateTimeOffset.UtcNow - attributes.LastModifiedTimestamp.ToUniversalTime() < ReplyQueueMaxIdle) continue;
                        await sqs.DeleteQueueAsync(url, cancellationToken);
                        logger.LogInformation("Deleted the abandoned reply queue {Queue}", name);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogDebug(ex, "Could not clean up reply queue {Queue}", name); }
                }
                next = page.NextToken;
            }
            while (next is not null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "Could not list this application's reply queues to remove abandoned ones (sqs:ListQueues, sqs:GetQueueAttributes, sqs:DeleteQueue on '{Prefix}*'); they expire on their own only if deleted by hand", AwsSnsSqsNames.ReplyQueuePrefixFor(options.NamePrefix, ApplicationName));
        }
    }

    /// <summary>At a graceful stop: stop reading and delete this process's reply queue.</summary>
    private async Task StopRepliesAsync()
    {
        _replyCts.Cancel();
        try { await Task.WhenAll(_replyLoop, _replyKeepAlive); } catch (Exception ex) { logger.LogDebug(ex, "The reply loop ended with an error"); }
        _replyCts.Dispose();
        _replyCts = new CancellationTokenSource();
        lock (_replyGate) { _replyRunning = false; }
        _pendingReplies.Clear();
        _replyTargets.Clear();
        if (_replyQueueUrl is { } url && _sqs is { } sqs)
        {
            try { await sqs.DeleteQueueAsync(url); logger.LogInformation("Reply queue {Queue} deleted", _replyQueueName); }
            catch (Exception ex) { logger.LogDebug(ex, "Could not delete the reply queue {Queue}; the next start of this application removes it", _replyQueueName); }
        }
        _replyQueueUrl = null;
        _replyAddress = null;
    }
}
