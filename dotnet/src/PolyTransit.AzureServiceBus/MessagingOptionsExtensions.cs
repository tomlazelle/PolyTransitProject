using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Runtime;
using PolyTransit.Notifications;
using PolyTransit.Transport;

namespace PolyTransit.AzureServiceBus;

public static class MessagingOptionsExtensions
{
    /// <summary>
    /// Uses Azure Service Bus as the transport for events, commands and request/response. Values come from the "AzureServiceBus" subsection of the Messaging configuration (when present), then <paramref name="configure"/>
    /// overrides them. Scheduling and registry notifications are not supported by this transport.
    /// </summary>
    public static MessagingOptions UseAzureServiceBus(this MessagingOptions options, Action<AzureServiceBusOptions>? configure = null)
    {
        var bus = new AzureServiceBusOptions();
        if (options.Configuration?.GetSection("AzureServiceBus") is { } section) bus.ReadFrom(section);
        configure?.Invoke(bus);
        bus.Validate();   // fail at configuration time, before any connection

        return options.ConfigureServices(services =>
        {
            services.TryAddSingleton(bus);
            services.TryAddSingleton<AzureServiceBusTransport>();
            services.TryAddSingleton<IMessageTransport>(sp => sp.GetRequiredService<AzureServiceBusTransport>());
        });
    }

    /// <summary>
    /// Subscribes this instance to the registry's contract-published notifications on the Service Bus topic <c>polytransit.contracts</c>
    /// (docs/contract-notifications-cloud-design.md). Each running instance gets its own subscription (needs <c>CreateIfMissing</c> and Manage on that topic), or listens on
    /// <see cref="AzureServiceBusOptions.NotificationSubscription"/>. Notifications are hints, never schema bytes: fetch the authoritative contract from the registry. They can be
    /// duplicated (dropped here), delayed, out of order or lost; <paramref name="onResync"/> runs after the listener starts and after a connection problem.
    /// </summary>
    public static MessagingOptions UseAzureContractNotifications(this MessagingOptions options,
        Func<ContractPublished, CancellationToken, Task> handler,
        Func<CancellationToken, Task>? onResync = null) =>
        options.ConfigureServices(services => services.TryAddSingleton(sp =>
            new AzureContractNotificationListener(handler, onResync, sp.GetRequiredService<ILogger<AzureContractNotificationListener>>())));

    /// <summary>
    /// Refreshes a configured contract when the registry announces it, and reconciles every configured contract after the listener starts or the connection had a problem
    /// (docs/contract-refresh.md). A notification only hints; the contract is fetched from the registry, checked and added. Use this instead of
    /// <see cref="UseAzureContractNotifications"/>, or call <c>MessagingRuntime.OnContractPublishedAsync</c> from your own handler.
    /// </summary>
    public static MessagingOptions RefreshContractsOnAzureNotification(this MessagingOptions options) =>
        options.ConfigureServices(services => services.TryAddSingleton(sp =>
            new AzureContractNotificationListener(
                (published, ct) => sp.GetRequiredService<MessagingRuntime>().OnContractPublishedAsync(published, ct),
                async ct => await sp.GetRequiredService<MessagingRuntime>().ReconcileContractsAsync(ct),
                sp.GetRequiredService<ILogger<AzureContractNotificationListener>>())));
}
