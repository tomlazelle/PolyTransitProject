using System.Collections.Concurrent;
using System.Text.Json;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Configuration;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Transport;

namespace PolyTransit.AzureServiceBus;

/// <summary>
/// The Azure Service Bus event transport (docs/azure-service-bus.md, ADR 016): events go to a topic named after the contract, each consuming application owns a subscription of that
/// name on it, and workers of one application compete on that subscription. No Service Bus type escapes this assembly's public surface except the options' credential.
/// Commands (PT-804) go to one queue per endpoint and contract, <c>&lt;endpoint&gt;/&lt;contract&gt;._command</c>, where the workers of that endpoint compete; a command to a queue that does not exist is an
/// <see cref="EndpointNotFoundException"/>. Request/response (docs/request-response-cloud-design.md): one session-enabled queue <c>&lt;application&gt;._reply</c>, one session per process; a reply is a message in that session.
/// </summary>
public sealed class AzureServiceBusTransport(
    MessagingOptions messagingOptions,
    AzureServiceBusOptions options,
    ILogger<AzureServiceBusTransport> logger,
    AzureContractNotificationListener? notifications = null) : IMessageTransport, IConsumerTransport, IRequestTransport, ICommandTransport, IEventRouteTransport, ITransportStatus, ITransportCapabilities, ITransportDestinations
{
    private readonly ConcurrentDictionary<string, Lazy<ServiceBusSender>> _senders = new();
    private readonly ConcurrentDictionary<string, bool> _topics = new();
    private readonly List<(ServiceBusProcessor Processor, string Subscription)> _processors = [];
    private ServiceBusClient? _client;
    private ServiceBusAdministrationClient? _admin;
    private RetrySchedule _retry = new(5, TimeSpan.Zero, TimeSpan.Zero, 1, false);
    private CancellationTokenSource _stopping = new();
    private long _lastProblemTicks;   // UTC ticks of the last connection problem; 0 = none
    private int _inFlight;
    private ServiceBusSessionProcessor? _replyProcessor;

    public string Provider => "azure-service-bus";

    public string EventDestination(string contractName) => AzureServiceBusNames.TopicFor(contractName);

    public string CommandDestination(string endpoint, string contractName) => AzureServiceBusNames.CommandQueueFor(endpoint, contractName);

    /// <summary>Events, consuming, commands and route provisioning come from the interfaces. The adapter creates topics and subscriptions when asked and works against pre-created ones.</summary>
    public TransportCapabilities Capabilities => TransportCapabilities.CreatesResources | TransportCapabilities.PreprovisionedResources | TransportCapabilities.FailedMessageInspect | TransportCapabilities.FailedMessageCount | TransportCapabilities.FailedMessageReplay | (notifications is not null ? TransportCapabilities.ContractNotifications : TransportCapabilities.None);

    private string ApplicationName => messagingOptions.ApplicationName ?? "messaging";

    /// <summary>The window after a connection problem during which the transport reports itself disconnected (the SDK reconnects by itself and gives no positive signal on an idle subscription).</summary>
    private static readonly TimeSpan ProblemWindow = TimeSpan.FromSeconds(30);

    /// <summary>False before start, after stop, when a processor has stopped, and for 30 seconds after the last connection problem a receiver or sender reported.</summary>
    public bool IsConnected =>
        _client is { IsClosed: false }
        && _processors.All(p => p.Processor.IsProcessing)
        && DateTime.UtcNow.Ticks - Interlocked.Read(ref _lastProblemTicks) > ProblemWindow.Ticks;

    private void NoteProblem() => Interlocked.Exchange(ref _lastProblemTicks, DateTime.UtcNow.Ticks);

    private void ClearProblem() => Interlocked.Exchange(ref _lastProblemTicks, 0);

    private ServiceBusSender Sender(string topic) => _senders.GetOrAdd(topic, t => new Lazy<ServiceBusSender>(() => _client!.CreateSender(t))).Value;

    /// <summary>A failure that says the namespace could not be reached right now: startup may retry it.</summary>
    private static bool IsUnreachable(Exception ex) =>
        ex is ServiceBusException { Reason: ServiceBusFailureReason.ServiceCommunicationProblem or ServiceBusFailureReason.ServiceTimeout or ServiceBusFailureReason.ServiceBusy }
            or HttpRequestException or TimeoutException or System.Net.Sockets.SocketException
        || ex is Azure.RequestFailedException { Status: 0 or >= 500 };

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        options.Validate();
        await DisposeClientsAsync();   // a retried start must not leak the previous attempt's client
        _stopping = new CancellationTokenSource();
        var clientOptions = new ServiceBusClientOptions
        {
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = options.MaxRetries, TryTimeout = options.OperationTimeout, Mode = ServiceBusRetryMode.Exponential },
            Identifier = ApplicationName.Length > 0 ? "polytransit-" + ApplicationName : null,
        };
        if (options.ConnectionString is { Length: > 0 } cs)
        {
            _client = new ServiceBusClient(cs, clientOptions);
            if (options.UseManagementApi) _admin = new ServiceBusAdministrationClient(cs);
        }
        else
        {
            _client = new ServiceBusClient(options.FullyQualifiedNamespace, options.Credential, clientOptions);
            if (options.UseManagementApi) _admin = new ServiceBusAdministrationClient(options.FullyQualifiedNamespace, options.Credential);
        }

        // A publisher declares its topics when it starts, as the RabbitMQ transport declares its exchanges.
        try
        {
            foreach (var type in messagingOptions.Publishers)
                await EnsureEventRouteAsync(ContractMetadata.GetIdentity(type).Name, cancellationToken);
            if (notifications is not null) await notifications.StartAsync(_client, _admin, options, ApplicationName, cancellationToken);
        }
        catch
        {
            await DisposeClientsAsync();   // startup failed: do not keep a half-started client (a retry starts again)
            throw;
        }
    }

    private async Task DisposeReplyProcessorAsync()
    {
        if (Interlocked.Exchange(ref _replyProcessor, null) is not { } reply) return;
        try { await reply.StopProcessingAsync(CancellationToken.None); } catch (Exception ex) { logger.LogDebug(ex, "Error stopping the reply processor"); }
        try { await reply.DisposeAsync(); } catch (Exception ex) { logger.LogDebug(ex, "Error disposing the reply processor"); }
    }

    private async Task DisposeClientsAsync()
    {
        await DisposeReplyProcessorAsync();
        foreach (var sender in _senders.Values.Where(l => l.IsValueCreated).Select(l => l.Value))
            try { await sender.DisposeAsync(); } catch (Exception ex) { logger.LogDebug(ex, "Error disposing a sender"); }
        _senders.Clear();
        _topics.Clear();
        if (_client is not null)
            try { await _client.DisposeAsync(); } catch (Exception ex) { logger.LogDebug(ex, "Error disposing the Service Bus client"); }
        _client = null;
        _admin = null;
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        // Stop taking new deliveries; handlers already running get ShutdownTimeout, then they are cancelled and their messages are given back.
        if (notifications is not null) await notifications.StopAsync();
        await DisposeReplyProcessorAsync();
        var drained = Task.WhenAll(_processors.Select(p => p.Processor.StopProcessingAsync(CancellationToken.None)));
        if (await Task.WhenAny(drained, Task.Delay(options.ShutdownTimeout, cancellationToken)) != drained)
        {
            logger.LogWarning("{Count} message(s) still running after the shutdown timeout; cancelling them (the broker will deliver them again)", Volatile.Read(ref _inFlight));
            _stopping.Cancel();
            // A handler that ignores its token cannot hold the host forever: wait a bounded grace period, then close everything (its message is delivered again).
            if (await Task.WhenAny(drained, Task.Delay(TimeSpan.FromSeconds(10), cancellationToken)) != drained)
                logger.LogError("A handler did not stop after being cancelled; closing the connection anyway");
        }
        if (drained.IsCompleted)
        {
            try { await drained; }
            catch (Exception ex) { logger.LogWarning(ex, "Error while stopping Service Bus processors"); }
        }
        _stopping.Cancel();
        foreach (var (processor, _) in _processors)
            try { await processor.DisposeAsync(); } catch (Exception ex) { logger.LogDebug(ex, "Error disposing a processor"); }
        _processors.Clear();
        await DisposeClientsAsync();
    }

    // ---- provisioning -------------------------------------------------------------------------------------------

    public async Task EnsureEventRouteAsync(string contractName, CancellationToken cancellationToken)
    {
        var topic = AzureServiceBusNames.TopicFor(contractName);
        if (_topics.ContainsKey(topic)) return;
        if (_admin is not null)
        {
          try
          {
            if (options.ProvisioningMode == TransportProvisioningMode.CreateIfMissing)
            {
                try
                {
                    await _admin.CreateTopicAsync(new CreateTopicOptions(topic), cancellationToken);
                    logger.LogInformation("Topology created: topic {Topic}", topic);
                }
                catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityAlreadyExists) { }
                catch (UnauthorizedAccessException ex) { throw Unauthorized(topic, "create", ex); }
            }
            else
            {
                bool exists;
                try { exists = await _admin.TopicExistsAsync(topic, cancellationToken); }
                catch (UnauthorizedAccessException ex) { throw Unauthorized(topic, "check", ex); }
                if (!exists) throw new TransportResourceMissingException(topic, $"The Service Bus topic '{topic}' does not exist. Create it (and a subscription per consuming application), or set ProvisioningMode to CreateIfMissing.");
            }
          }
          catch (Exception ex) when (IsUnreachable(ex)) { throw new TransportUnavailableException($"Azure Service Bus could not be reached while preparing topic '{topic}': {ex.Message}", ex); }
        }
        _topics[topic] = true;
    }

    private async Task EnsureQueueAsync(string queue, CancellationToken cancellationToken, bool replyQueue = false)
    {
        try
        {
            if (options.ProvisioningMode == TransportProvisioningMode.CreateIfMissing)
            {
                if (_admin is null) throw new InvalidOperationException("CreateIfMissing needs the management API: set UseManagementApi to true.");
                try
                {
                    var create = new CreateQueueOptions(queue) { LockDuration = options.LockDuration, MaxDeliveryCount = options.MaxDeliveryCount };
                    if (replyQueue)
                    {
                        // The longest request lives one hour; a reply to a caller that is gone expires unread, never dead-lettered (nobody would look).
                        create.RequiresSession = true;
                        create.MaxDeliveryCount = 1;
                        create.DefaultMessageTimeToLive = TimeSpan.FromHours(1);
                        create.DeadLetteringOnMessageExpiration = false;
                    }
                    await _admin.CreateQueueAsync(create, cancellationToken);
                    logger.LogInformation("Topology created: queue {Queue}", queue);
                }
                catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityAlreadyExists) { }   // never altered afterwards
                catch (UnauthorizedAccessException ex) { throw Unauthorized(queue, "create", ex); }
                if (replyQueue) await VerifyReplyQueueAsync(queue, cancellationToken);   // an existing queue is never altered, so one without sessions must fail now, not at the first timeout
                return;
            }

            if (replyQueue)
            {
                await VerifyReplyQueueAsync(queue, cancellationToken);
                return;
            }
            // VerifyExisting: a read-only look at the queue on the data plane (Listen is enough); nothing is created.
            await using var probe = _client!.CreateReceiver(queue);
            try { await probe.PeekMessageAsync(cancellationToken: cancellationToken); }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound)
            {
                throw new TransportResourceMissingException(queue, $"The Service Bus queue '{queue}' does not exist. Create it, or set ProvisioningMode to CreateIfMissing.", ex);
            }
            catch (UnauthorizedAccessException ex) { throw Unauthorized(queue, "listen on", ex); }
        }
        catch (Exception ex) when (IsUnreachable(ex)) { throw new TransportUnavailableException($"Azure Service Bus could not be reached while preparing queue '{queue}': {ex.Message}", ex); }
    }

    /// <summary>
    /// Checks that the reply queue exists and requires sessions, on the data plane (Listen is enough, as for every other queue): a session is opened on a random id. A queue without
    /// sessions refuses it, so a misconfigured queue fails startup instead of timing out every request.
    /// </summary>
    private async Task VerifyReplyQueueAsync(string queue, CancellationToken cancellationToken)
    {
        string Missing(string what) => $"The Service Bus reply queue '{queue}' {what}. Create it with RequiresSession = true, or set ProvisioningMode to CreateIfMissing.";
        try
        {
            await using var probe = await _client!.AcceptSessionAsync(queue, Guid.NewGuid().ToString("N"), cancellationToken: cancellationToken);
        }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { throw new TransportResourceMissingException(queue, Missing("does not exist"), ex); }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.SessionCannotBeLocked) { }   // a session of that id is open: the queue has sessions
        catch (ServiceBusException ex) when (ex.Reason is not (ServiceBusFailureReason.ServiceCommunicationProblem or ServiceBusFailureReason.ServiceTimeout or ServiceBusFailureReason.ServiceBusy))
        {
            throw new TransportResourceMissingException(queue, Missing($"could not be opened as a session queue ({ex.Reason})"), ex);
        }
        catch (InvalidOperationException ex) { throw new TransportResourceMissingException(queue, Missing("does not require sessions"), ex); }
        catch (UnauthorizedAccessException ex) { throw Unauthorized(queue, "listen on", ex); }
    }

    // ---- request/response -----------------------------------------------------------------------------------------

    public async Task<string> StartReplyConsumerAsync(Func<InboundTransportMessage, Task> onReply, CancellationToken cancellationToken)
    {
        var client = _client ?? throw new InvalidOperationException("The Azure Service Bus transport has not been started.");
        var queue = AzureServiceBusNames.ReplyQueueFor(ApplicationName);
        await EnsureQueueAsync(queue, cancellationToken, replyQueue: true);
        var instance = Guid.NewGuid().ToString("N");   // one session per process, new at every start
        var processor = client.CreateSessionProcessor(queue, new ServiceBusSessionProcessorOptions
        {
            SessionIds = { instance },
            MaxConcurrentSessions = 1,
            MaxConcurrentCallsPerSession = options.MaxConcurrentCalls,
            AutoCompleteMessages = true,   // a reply is never retried: a lost reply is a timeout
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
        });
        processor.ProcessMessageAsync += async args =>
        {
            ClearProblem();
            try { await onReply(new InboundTransportMessage(args.Message.Body.ToMemory(), ReadHeaders(args.Message.ApplicationProperties))); }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Could not process a reply from {Queue}", queue); }
        };
        processor.ProcessErrorAsync += args =>
        {
            if (args.Exception is ServiceBusException { Reason: ServiceBusFailureReason.ServiceCommunicationProblem or ServiceBusFailureReason.ServiceTimeout }) NoteProblem();
            logger.LogWarning(args.Exception, "Service Bus error on reply queue {Queue} ({Source})", args.EntityPath, args.ErrorSource);
            return Task.CompletedTask;
        };
        await DisposeReplyProcessorAsync();   // a second start replaces the first, it never leaks it
        await processor.StartProcessingAsync(cancellationToken);
        _replyProcessor = processor;
        var address = PolyTransit.Publishing.ReplyAddresses.QueueName(ApplicationName, instance);
        logger.LogInformation("Reply queue {Queue} session {Address} ready", queue, address);
        return address;
    }

    public async Task PublishReplyAsync(string replyTo, ReadOnlyMemory<byte> body, IReadOnlyDictionary<string, string> headers, CancellationToken cancellationToken)
    {
        var client = _client ?? throw new InvalidOperationException("The Azure Service Bus transport has not been started.");
        var (queue, session) = AzureServiceBusNames.ReplyTargetFor(replyTo);
        var message = ToServiceBusMessage(new OutboundTransportMessage(string.Empty, body, headers));
        message.SessionId = session;
        // A live caller receives a reply in milliseconds; the TTL only bounds one to a caller that is gone. A response carries no x-expires-at today, so one minute applies; when present it bounds the reply (1 second to 1 hour).
        var left = headers.TryGetValue(MessageHeaders.ExpiresAt, out var at) && DateTimeOffset.TryParse(at, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AssumeUniversal, out var expires)
            ? expires - DateTimeOffset.UtcNow : TimeSpan.FromMinutes(1);
        message.TimeToLive = left < TimeSpan.FromSeconds(1) ? TimeSpan.FromSeconds(1) : left > TimeSpan.FromHours(1) ? TimeSpan.FromHours(1) : left;
        try
        {
            await Sender(queue).SendMessageAsync(message, cancellationToken);
            ClearProblem();
        }
        catch (OperationCanceledException) { throw; }
        catch (Exception ex) when (ex is ServiceBusException or UnauthorizedAccessException or TimeoutException or InvalidOperationException or ObjectDisposedException)
        {
            if (ex is ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound })
            {
                // The caller's application has no reply queue (never created, or deleted): nobody is waiting. Dropped, as RabbitMQ drops a reply to a gone queue, and never created here.
                _senders.TryRemove(queue, out _);
                logger.LogWarning("Dropped a reply to {ReplyTo}: the reply queue {Queue} does not exist", replyTo, queue);
                return;
            }
            throw Translate(queue, ex);
        }
    }

    private static TransportResourceMissingException Unauthorized(string resource, string action, Exception inner) =>
        new(resource, $"Not authorized to {action} '{resource}'. CreateIfMissing needs Manage rights; VerifyExisting needs Send and Listen (and Manage only to check topics through the management API).", inner);

    private async Task EnsureSubscriptionAsync(string topic, string subscription, CancellationToken cancellationToken)
    {
        try { await EnsureSubscriptionCoreAsync(topic, subscription, cancellationToken); }
        catch (Exception ex) when (IsUnreachable(ex)) { throw new TransportUnavailableException($"Azure Service Bus could not be reached while preparing subscription '{topic}/{subscription}': {ex.Message}", ex); }
    }

    private async Task EnsureSubscriptionCoreAsync(string topic, string subscription, CancellationToken cancellationToken)
    {
        if (options.ProvisioningMode == TransportProvisioningMode.CreateIfMissing)
        {
            if (_admin is null) throw new InvalidOperationException("CreateIfMissing needs the management API: set UseManagementApi to true.");
            try
            {
                await _admin.CreateTopicAsync(new CreateTopicOptions(topic), cancellationToken);
                logger.LogInformation("Topology created: topic {Topic}", topic);
            }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityAlreadyExists) { }
            try
            {
                // The target rule replaces the default match-everything rule: untargeted events and redelivery copies addressed to this application only.
                await _admin.CreateSubscriptionAsync(
                    new CreateSubscriptionOptions(topic, subscription) { LockDuration = options.LockDuration, MaxDeliveryCount = options.MaxDeliveryCount },
                    new CreateRuleOptions(AzureServiceBusNames.TargetRuleName, new SqlRuleFilter(AzureServiceBusNames.TargetFilter(ApplicationName))), cancellationToken);
                logger.LogInformation("Topology created: subscription {Topic}/{Subscription}", topic, subscription);
            }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityAlreadyExists) { }   // never altered afterwards
            catch (UnauthorizedAccessException ex) { throw Unauthorized($"{topic}/{subscription}", "create", ex); }
            return;
        }

        // VerifyExisting: a read-only look at the subscription on the data plane (Listen is enough); nothing is created.
        await using var probe = _client!.CreateReceiver(topic, subscription);
        try { await probe.PeekMessageAsync(cancellationToken: cancellationToken); }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound)
        {
            throw new TransportResourceMissingException($"{topic}/{subscription}",
                $"The Service Bus subscription '{subscription}' on topic '{topic}' does not exist. Create it (with the '{AzureServiceBusNames.TargetRuleName}' rule from docs/azure-service-bus.md), or set ProvisioningMode to CreateIfMissing.", ex);
        }
        catch (UnauthorizedAccessException ex) { throw Unauthorized($"{topic}/{subscription}", "listen on", ex); }
    }

    // ---- publishing -----------------------------------------------------------------------------------------------

    public async Task PublishAsync(OutboundTransportMessage message, CancellationToken cancellationToken)
    {
        var client = _client ?? throw new InvalidOperationException("The Azure Service Bus transport has not been started.");
        var endpoint = message.Endpoint;
        var topic = endpoint is null ? AzureServiceBusNames.TopicFor(message.ContractName) : AzureServiceBusNames.CommandQueueFor(endpoint, message.ContractName);
        var sender = Sender(topic);
        try
        {
            await sender.SendMessageAsync(ToServiceBusMessage(message), cancellationToken);
            ClearProblem();
            AzureServiceBusTelemetry.Published.Add(1, new KeyValuePair<string, object?>("topic", topic));
        }
        catch (OperationCanceledException) { throw; }
        catch (Exception ex) when (ex is ServiceBusException or UnauthorizedAccessException or TimeoutException or InvalidOperationException or ObjectDisposedException)
        {
            throw await TranslateAsync(topic, endpoint, ex);
        }
    }

    /// <summary>A command to a queue that does not exist is an <see cref="EndpointNotFoundException"/>; everything else is <see cref="Translate"/>d.</summary>
    private Task<Exception> TranslateAsync(string topic, string? endpoint, Exception ex)
    {
        if (endpoint is not null && ex is ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound })
        {
            // A command to a queue that does not exist: reported, never dropped and never sent as an event. The cached sender is discarded so a queue created later is found.
            _senders.TryRemove(topic, out _);   // not disposed: a concurrent send may still hold it, and the client closes it at stop
            AzureServiceBusTelemetry.PublishFailed.Add(1, new KeyValuePair<string, object?>("topic", topic), new KeyValuePair<string, object?>("outcome", "unroutable"));
            return Task.FromResult<Exception>(new EndpointNotFoundException(endpoint,
                $"Service Bus has no queue '{topic}': the endpoint '{endpoint}' does not exist for this contract (no worker of it has provisioned it), so the command was not sent."));
        }
        return Task.FromResult(Translate(topic, ex));
    }

    /// <summary>Puts a Service Bus failure into PolyTransit's publish-outcome vocabulary. A failure that leaves it unclear whether the broker took the message is reported as unknown.</summary>
    private Exception Translate(string topic, Exception ex)
    {
        string outcome;
        Exception result;
        switch (ex)
        {
            case ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound }:
                outcome = "not_sent";
                result = new TransportResourceMissingException(topic, $"The Service Bus topic '{topic}' does not exist. Create it, or set ProvisioningMode to CreateIfMissing.", ex);
                break;
            case UnauthorizedAccessException:
                outcome = "rejected";
                result = new PublishRejectedException($"Not authorized to send to '{topic}': {ex.Message}");
                break;
            case ServiceBusException { Reason: ServiceBusFailureReason.MessageSizeExceeded }:
                outcome = "rejected";
                result = new PublishRejectedException($"Service Bus refused the message for '{topic}': {ex.Message}");
                break;
            case ServiceBusException { Reason: ServiceBusFailureReason.ServiceBusy or ServiceBusFailureReason.QuotaExceeded }:   // transient: clears when the load or the backlog drains
                outcome = "not_sent";
                result = new TransportUnavailableException($"Service Bus did not accept the message for '{topic}' ({ex.Message}); try again later.", ex);
                break;
            case ObjectDisposedException:
                outcome = "not_sent";
                result = new TransportUnavailableException("The Azure Service Bus transport is stopped.", ex);
                break;
            default:   // a timeout or a communication problem: the message may or may not have been accepted
                NoteProblem();
                outcome = "unknown";
                result = new PublishOutcomeUnknownException($"Service Bus did not confirm the message for '{topic}' ({ex.Message}). It may or may not have been accepted.", ex);
                break;
        }
        AzureServiceBusTelemetry.PublishFailed.Add(1, new KeyValuePair<string, object?>("topic", topic), new KeyValuePair<string, object?>("outcome", outcome));
        return result;
    }

    private static ServiceBusMessage ToServiceBusMessage(OutboundTransportMessage message)
    {
        var sb = new ServiceBusMessage(message.Body)
        {
            ContentType = "application/json",
            MessageId = message.Headers.GetValueOrDefault(MessageHeaders.MessageId),
            CorrelationId = message.Headers.GetValueOrDefault(MessageHeaders.CorrelationId),
        };
        if (message.Expiration is { } ttl && ttl > TimeSpan.Zero) sb.TimeToLive = ttl;   // a request: the broker drops it when the caller has given up
        foreach (var (key, value) in message.Headers) sb.ApplicationProperties[key] = value;
        return sb;
    }

    // ---- consuming ------------------------------------------------------------------------------------------------

    public async Task StartConsumingAsync(IReadOnlyCollection<ConsumerEndpoint> endpoints, CancellationToken cancellationToken)
    {
        options.Validate();
        var client = _client ?? throw new InvalidOperationException("The Azure Service Bus transport has not been started.");
        _retry = messagingOptions.CreateRetrySchedule();   // validates the retry settings before anything starts
        var subscription = endpoints.Any(e => !e.IsCommand) ? AzureServiceBusNames.SubscriptionFor(ApplicationName) : ApplicationName;   // a command-only application needs no subscription name

        // Phase 1 verifies or creates every subscription, so a missing one fails startup before any handler runs; phase 2 starts receiving.
        foreach (var endpoint in endpoints)
        {
            if (endpoint.IsCommand) await EnsureQueueAsync(AzureServiceBusNames.CommandQueueFor(ApplicationName, endpoint.Contract.Name), cancellationToken);
            else await EnsureSubscriptionAsync(AzureServiceBusNames.TopicFor(endpoint.Contract.Name), subscription, cancellationToken);
        }
        var created = new List<ServiceBusProcessor>();
        var succeeded = false;
        try
        {
            foreach (var endpoint in endpoints)
            {
                var topic = endpoint.IsCommand ? AzureServiceBusNames.CommandQueueFor(ApplicationName, endpoint.Contract.Name) : AzureServiceBusNames.TopicFor(endpoint.Contract.Name);
                var processorOptions = new ServiceBusProcessorOptions
                {
                    ReceiveMode = ServiceBusReceiveMode.PeekLock,
                    AutoCompleteMessages = false,
                    MaxConcurrentCalls = options.MaxConcurrentCalls,
                    PrefetchCount = options.PrefetchCount,
                    MaxAutoLockRenewalDuration = options.MaxAutoLockRenewalDuration,
                };
                var processor = endpoint.IsCommand ? client.CreateProcessor(topic, processorOptions) : client.CreateProcessor(topic, subscription, processorOptions);
                created.Add(processor);
                processor.ProcessMessageAsync += args => OnMessageAsync(args, endpoint, topic, subscription);
                processor.ProcessErrorAsync += args => OnErrorAsync(args, subscription);
                await processor.StartProcessingAsync(cancellationToken);
                _processors.Add((processor, subscription));
                if (endpoint.IsCommand) logger.LogInformation("Command consumer started on queue {Queue} for contract {Contract}", topic, endpoint.Contract);
                else logger.LogInformation("Consumer started on {Topic}/{Subscription} for contract {Contract}", topic, subscription, endpoint.Contract);
            }
            succeeded = true;
        }
        finally
        {
            if (!succeeded)   // all-or-nothing: every processor created so far is stopped and disposed, started or not
                foreach (var processor in created)
                {
                    try { await processor.StopProcessingAsync(CancellationToken.None); } catch { /* not started, or already stopped */ }
                    try { await processor.DisposeAsync(); } catch { /* best effort: the original error is what matters */ }
                    _processors.RemoveAll(p => p.Processor == processor);
                }
        }
    }

    private Task OnErrorAsync(ProcessErrorEventArgs args, string subscription)
    {
        if (args.Exception is ServiceBusException { Reason: ServiceBusFailureReason.ServiceCommunicationProblem or ServiceBusFailureReason.ServiceTimeout }) NoteProblem();
        if (args.Exception is ServiceBusException { Reason: ServiceBusFailureReason.MessageLockLost })
            AzureServiceBusTelemetry.LockLost.Add(1, new KeyValuePair<string, object?>("subscription", subscription));
        logger.LogWarning(args.Exception, "Service Bus error on {Entity} ({Source})", args.EntityPath, args.ErrorSource);
        return Task.CompletedTask;
    }

    private async Task OnMessageAsync(ProcessMessageEventArgs args, ConsumerEndpoint endpoint, string topic, string subscription)
    {
        ClearProblem();
        Interlocked.Increment(ref _inFlight);
        var message = args.Message;
        var stopping = _stopping.Token;
        var tags = new KeyValuePair<string, object?>("subscription", subscription);
        try
        {
            var headers = ReadHeaders(message.ApplicationProperties);
            // A redelivery copy addressed to another application (the subscription rule normally keeps these out): not ours, drop our copy.
            if (!endpoint.IsCommand && headers.Remove(AzureServiceBusNames.TargetApplicationProperty, out var target) && !string.Equals(target, ApplicationName, StringComparison.Ordinal))
            {
                await CompleteAsync(args, message);
                return;
            }

            var inbound = new InboundTransportMessage(message.Body.ToMemory(), headers);
            var result = await endpoint.Handler.HandleAsync(inbound, stopping);
            switch (result.Disposition)
            {
                case InboundDisposition.Ack:
                    await CompleteAsync(args, message);
                    break;

                case InboundDisposition.Retry:
                {
                    // Wait in the broker, not here: a copy addressed to this application's subscription is scheduled for the delay, then the original is completed.
                    var failedAttempt = ReadRetryCount(headers) + 1;
                    var extra = new Dictionary<string, string>
                    {
                        [MessageHeaders.RetryCount] = failedAttempt.ToString(),
                        [MessageHeaders.RetryReason] = result.Reason ?? "consumer failed",
                        [MessageHeaders.RetryTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
                    };
                    await RedeliverAsync(topic, !endpoint.IsCommand, message, headers, extra, TimeSpan.FromMilliseconds(_retry.DelayMs(failedAttempt)));
                    await CompleteAsync(args, message);
                    break;
                }

                case InboundDisposition.Defer:
                {
                    var delay = TimeSpan.FromMilliseconds(_retry.DelayMs(Math.Max(1, ReadRetryCount(headers))));
                    if (delay <= TimeSpan.Zero) delay = TimeSpan.FromSeconds(1);
                    await RedeliverAsync(topic, !endpoint.IsCommand, message, headers, new Dictionary<string, string> { [MessageHeaders.RetryReason] = result.Reason ?? "deferred" }, delay);
                    await CompleteAsync(args, message);
                    break;
                }

                case InboundDisposition.Invalid:
                    await args.DeadLetterMessageAsync(message, new Dictionary<string, object>
                    {
                        [MessageHeaders.InvalidErrors] = JsonSerializer.Serialize((result.Errors ?? []).Select(e => new { path = e.Path, message = e.Message })),
                        [MessageHeaders.InvalidTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
                        [MessageHeaders.InvalidConsumer] = ApplicationName,
                    }, DeadLetterReasons.Invalid, result.Reason ?? "invalid message", CancellationToken.None);
                    logger.LogWarning("Invalid message dead-lettered on {Topic}/{Subscription}: {Reason}", topic, subscription, result.Reason);
                    await NotifyFailureAsync(endpoint, inbound, result.Disposition);
                    break;

                case InboundDisposition.Fault:
                    await args.DeadLetterMessageAsync(message, new Dictionary<string, object>
                    {
                        [MessageHeaders.ErrorTimestamp] = DateTimeOffset.UtcNow.ToString("O"),
                        [MessageHeaders.ErrorConsumer] = ApplicationName,
                    }, DeadLetterReasons.Fault, result.Reason ?? "consumer failed", CancellationToken.None);
                    logger.LogError("Message dead-lettered on {Topic}/{Subscription} after repeated consumer failures: {Reason}", topic, subscription, result.Reason);
                    await NotifyFailureAsync(endpoint, inbound, result.Disposition);
                    break;

                default: // Discard
                    await CompleteAsync(args, message);
                    await NotifyFailureAsync(endpoint, inbound, result.Disposition);
                    break;
            }
            AzureServiceBusTelemetry.Settled.Add(1, tags, new KeyValuePair<string, object?>("disposition", result.Disposition.ToString()));
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            // Shutdown timeout elapsed mid-handler: give the message back so another instance gets it now, not when the lock expires.
            await AbandonQuietlyAsync(args, message, subscription);
        }
        catch (Exception ex)
        {
            // Includes a lost lock or connection mid-flight: the broker delivers it again. Pause so a broken dependency cannot cause a hot redelivery loop.
            logger.LogError(ex, "Failed to complete delivery from {Topic}/{Subscription}; it will be delivered again", topic, subscription);
            try { await Task.Delay(TimeSpan.FromSeconds(1), stopping); } catch (OperationCanceledException) { }
            await AbandonQuietlyAsync(args, message, subscription);
        }
        finally { Interlocked.Decrement(ref _inFlight); }
    }

    internal static class DeadLetterReasons
    {
        public const string Invalid = "invalid";
        public const string Fault = "fault";
    }

    private static Task CompleteAsync(ProcessMessageEventArgs args, ServiceBusReceivedMessage message) => args.CompleteMessageAsync(message, CancellationToken.None);

    private async Task AbandonQuietlyAsync(ProcessMessageEventArgs args, ServiceBusReceivedMessage message, string subscription)
    {
        try
        {
            await args.AbandonMessageAsync(message, cancellationToken: CancellationToken.None);
            AzureServiceBusTelemetry.Abandoned.Add(1, new KeyValuePair<string, object?>("subscription", subscription));
        }
        catch (Exception ex) { logger.LogDebug(ex, "Could not abandon a delivery (its lock is probably lost); the broker delivers it again"); }
    }

    /// <summary>A copy of the delivery, addressed to this application's subscription only, becoming visible after <paramref name="delay"/>.</summary>
    private async Task RedeliverAsync(string topic, bool addressToApplication, ServiceBusReceivedMessage original, Dictionary<string, string> headers, Dictionary<string, string> extra, TimeSpan delay)
    {
        // A fresh broker message id: a topic with duplicate detection would drop a copy that reused the original's. The PolyTransit id stays in the x-message-id property.
        var copy = new ServiceBusMessage(original.Body) { ContentType = original.ContentType, MessageId = Guid.NewGuid().ToString("N"), CorrelationId = original.CorrelationId };
        foreach (var (key, value) in headers) copy.ApplicationProperties[key] = value;
        foreach (var (key, value) in extra) copy.ApplicationProperties[key] = value;
        if (addressToApplication) copy.ApplicationProperties[AzureServiceBusNames.TargetApplicationProperty] = ApplicationName;   // a command queue belongs to one endpoint already
        // A request keeps its deadline across a retry: the copy lives only for what is left of the original's time to live.
        if (headers.TryGetValue(MessageHeaders.MessageKind, out var kind) && kind == MessageHeaders.RequestKind)
        {
            var left = original.ExpiresAt - DateTimeOffset.UtcNow;
            copy.TimeToLive = left < TimeSpan.FromSeconds(1) ? TimeSpan.FromSeconds(1) : left;
        }
        var sender = Sender(topic);
        if (delay <= TimeSpan.Zero) await sender.SendMessageAsync(copy, CancellationToken.None);
        else await sender.ScheduleMessageAsync(copy, DateTimeOffset.UtcNow + delay, CancellationToken.None);
    }

    private async Task NotifyFailureAsync(ConsumerEndpoint endpoint, InboundTransportMessage inbound, InboundDisposition disposition)
    {
        if (endpoint.Handler is not IInboundFailureNotifier notifier) return;
        try { await notifier.NotifyFailureAsync(inbound, disposition, CancellationToken.None); }
        catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Could not notify the handler of a failed delivery"); }
    }

    private static int ReadRetryCount(IReadOnlyDictionary<string, string> headers) =>
        headers.TryGetValue(MessageHeaders.RetryCount, out var v) && int.TryParse(v, out var n) && n >= 0 ? n : 0;

    private static Dictionary<string, string> ReadHeaders(IReadOnlyDictionary<string, object> properties)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (key, value) in properties)
            headers[key] = Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty;
        return headers;
    }
}
