using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Runtime;
using PolyTransit.Notifications;
using PolyTransit.Transport;

namespace PolyTransit.AzureServiceBus;

/// <summary>
/// Listens for the registry's contract-published notifications on the Service Bus topic <c>polytransit.contracts</c> (docs/contract-notifications-cloud-design.md). Every running
/// instance gets its own subscription (<c>ntf-&lt;32 hex&gt;</c>, deleted at a graceful stop, removed by the broker after an hour idle), so each one receives every announcement, like
/// the exclusive queue on RabbitMQ; creating it needs <see cref="TransportProvisioningMode.CreateIfMissing"/> and Manage on the topic. With
/// <see cref="AzureServiceBusOptions.NotificationSubscription"/> it listens on an existing subscription instead and creates nothing. Notifications are best effort: duplicates and
/// malformed bodies are dropped, and <c>onResync</c> runs after the listener (re)starts and after a connection problem, so the owner can reconcile with the registry.
/// </summary>
public sealed class AzureContractNotificationListener(
    Func<ContractPublished, CancellationToken, Task> handler,
    Func<CancellationToken, Task>? onResync,
    ILogger<AzureContractNotificationListener> logger,
    int dedupeCapacity = 1024)
{
    private static readonly TimeSpan ResyncDelay = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan MinResyncInterval = TimeSpan.FromMinutes(1);
    private readonly ContractNotificationDispatcher _dispatcher = new(handler, logger, dedupeCapacity);
    private CancellationTokenSource _stopping = new();
    private DateTimeOffset _lastResync = DateTimeOffset.MinValue;
    private ServiceBusProcessor? _processor;
    private ServiceBusAdministrationClient? _admin;
    private string? _createdSubscription;
    private int _resyncScheduled;
    private ServiceBusClient? _client;
    private AzureServiceBusOptions? _startOptions;
    private string? _application;

    /// <summary>The subscription this instance listens on, once started.</summary>
    public string? Subscription { get; private set; }

    internal Task StartAsync(ServiceBusClient client, ServiceBusAdministrationClient? admin, AzureServiceBusOptions options, string applicationName, CancellationToken cancellationToken)
    {
        _stopping.Dispose();   // a transport that stops and starts again gets a live token, not the cancelled one of the previous run
        _stopping = new CancellationTokenSource();
        _lastResync = DateTimeOffset.MinValue;
        return StartCoreAsync(client, admin, options, applicationName, cancellationToken);
    }

    private async Task StartCoreAsync(ServiceBusClient client, ServiceBusAdministrationClient? admin, AzureServiceBusOptions options, string applicationName, CancellationToken cancellationToken)
    {
        var topic = ContractPublished.ExchangeName;
        (_client, _admin, _startOptions, _application) = (client, admin, options, applicationName);
        string subscription;
        if (options.NotificationSubscription is { Length: > 0 } named)
            subscription = named;
        else
        {
            if (options.ProvisioningMode != TransportProvisioningMode.CreateIfMissing || admin is null)
                throw new TransportResourceMissingException(topic,
                    "Contract notifications on Azure Service Bus need a subscription of their own per instance, which needs ProvisioningMode CreateIfMissing with the management API (Manage on the topic " +
                    $"'{topic}'), or an existing subscription named in AzureServiceBusOptions.NotificationSubscription (created by your infrastructure code).");
            subscription = "ntf-" + Guid.NewGuid().ToString("N");
            try
            {
                await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(topic, subscription)
                {
                    AutoDeleteOnIdle = TimeSpan.FromHours(1),
                    DefaultMessageTimeToLive = TimeSpan.FromMinutes(10),
                    LockDuration = TimeSpan.FromSeconds(30),
                    MaxDeliveryCount = 3,
                    DeadLetteringOnMessageExpiration = false,
                    UserMetadata = applicationName,
                }, cancellationToken);
            }
            catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessagingEntityNotFound)
            {
                throw new TransportResourceMissingException(topic, $"The Service Bus topic '{topic}' does not exist; create it in your infrastructure code (the registry announces on it, applications listen on it).", ex);
            }
            catch (Azure.RequestFailedException ex) when (ex.Status == 404)
            {
                throw new TransportResourceMissingException(topic, $"The Service Bus topic '{topic}' does not exist; create it in your infrastructure code (the registry announces on it, applications listen on it).", ex);
            }
            catch (Exception ex) when (ex is UnauthorizedAccessException || ex is Azure.RequestFailedException { Status: 401 or 403 })
            {
                throw new TransportResourceMissingException(topic, $"Not authorized to create a notification subscription on '{topic}': the identity needs Manage on that topic (or name an existing subscription in NotificationSubscription).", ex);
            }
            _createdSubscription = subscription;
        }
        Subscription = subscription;
        try
        {
            await StartProcessorAsync(client, topic, subscription, cancellationToken);
        }
        catch
        {
            await CleanUpAsync();   // nothing may stay behind after a failed start: neither the processor nor the subscription created for it
            throw;
        }
        logger.LogInformation("Listening for contract notifications on {Topic}/{Subscription}", topic, subscription);
        ScheduleResync();   // anything announced while no listener existed is repaired by reconciling now
    }

    private async Task StartProcessorAsync(ServiceBusClient client, string topic, string subscription, CancellationToken cancellationToken)
    {
        _processor = client.CreateProcessor(topic, subscription, new ServiceBusProcessorOptions { MaxConcurrentCalls = 1, PrefetchCount = 0, AutoCompleteMessages = true, ReceiveMode = ServiceBusReceiveMode.PeekLock });
        _processor.ProcessMessageAsync += args => _dispatcher.OnReceivedAsync(args.Message.Body.ToMemory(), _stopping.Token);
        _processor.ProcessErrorAsync += OnErrorAsync;
        try
        {
            // Prove the subscription exists and may be read before reporting success, so a missing entity or right is reported at startup, not swallowed.
            await using var probe = client.CreateReceiver(topic, subscription);
            await probe.PeekMessageAsync(cancellationToken: cancellationToken);
        }
        catch (Exception ex) when (ex is ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound } || ex is Azure.RequestFailedException { Status: 404 })
        {
            throw new TransportResourceMissingException($"{topic}/Subscriptions/{subscription}", $"The Service Bus subscription '{subscription}' on topic '{topic}' does not exist.", ex);
        }
        catch (Exception ex) when (ex is UnauthorizedAccessException)
        {
            throw new TransportResourceMissingException($"{topic}/Subscriptions/{subscription}", $"Not authorized to listen on subscription '{subscription}' of topic '{topic}': the identity needs Listen (Azure Service Bus Data Receiver).", ex);
        }
        catch (Exception ex) when (ex is ServiceBusException { Reason: ServiceBusFailureReason.ServiceCommunicationProblem or ServiceBusFailureReason.ServiceBusy } or HttpRequestException or System.Net.Sockets.SocketException)
        {
            throw new TransportUnavailableException($"Azure Service Bus could not be reached while checking the notification subscription '{subscription}': {ex.Message}", ex);
        }
        catch (ServiceBusException ex)
        {
            // The emulator reports a missing subscription as a timeout, so a timeout is reported as missing or unreachable; the operator must know which entity.
            throw new TransportResourceMissingException($"{topic}/Subscriptions/{subscription}",
                $"Could not read the notification subscription '{subscription}' on topic '{topic}' ({ex.Reason}: {ex.Message}). It may not exist, the identity may lack Listen, or the namespace may be unreachable.", ex);
        }
        await _processor.StartProcessingAsync(cancellationToken);
    }

    internal async Task StopAsync()
    {
        _stopping.Cancel();
        await CleanUpAsync();
    }

    private int _recreating;

    private async Task RecreateAsync()
    {
        if (Interlocked.Exchange(ref _recreating, 1) == 1) return;
        try
        {
            await Task.Delay(ResyncDelay, _stopping.Token);
            logger.LogWarning("The notification subscription {Subscription} disappeared; creating a new one", Subscription);
            _createdSubscription = null;   // already gone: nothing to delete
            await CleanUpAsync();
            _createdSubscription = null;
            await StartCoreAsync(_client!, _admin, _startOptions!, _application!, _stopping.Token);
        }
        catch (OperationCanceledException) { }
        catch (Exception ex) { logger.LogError(ex, "Could not recreate the notification subscription; contract notifications are off until the next restart"); }
        finally { Volatile.Write(ref _recreating, 0); }
    }

    private async Task CleanUpAsync()
    {
        if (_processor is { } processor)
        {
            _processor = null;
            try { await processor.StopProcessingAsync(CancellationToken.None); } catch (Exception ex) { logger.LogDebug(ex, "Error stopping the notification processor"); }
            try { await processor.DisposeAsync(); } catch (Exception ex) { logger.LogDebug(ex, "Error disposing the notification processor"); }
        }
        if (_createdSubscription is { } created && _admin is { } admin)
        {
            _createdSubscription = null;
            try { await admin.DeleteSubscriptionAsync(ContractPublished.ExchangeName, created, CancellationToken.None); }
            catch (Exception ex) { logger.LogWarning("Could not delete the notification subscription {Subscription} (the broker removes it after an hour idle): {Reason}", created, ex.Message); }
        }
    }

    private Task OnErrorAsync(ProcessErrorEventArgs args)
    {
        logger.LogWarning("Contract notification listener problem ({Source}): {Reason}", args.ErrorSource, args.Exception.Message);
        if (args.Exception is ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound } && _createdSubscription is not null && _client is not null)
            _ = Task.Run(RecreateAsync);   // the broker removed our idle subscription: make a new one, or the listener stays deaf until a restart
        else if (args.Exception is ServiceBusException { IsTransient: true } or TimeoutException) ScheduleResync();   // the SDK reconnects by itself; reconcile for what was missed meanwhile
        return Task.CompletedTask;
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
