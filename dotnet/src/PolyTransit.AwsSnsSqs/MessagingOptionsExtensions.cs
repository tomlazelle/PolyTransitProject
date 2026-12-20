using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Runtime;
using PolyTransit.Notifications;
using PolyTransit.Transport;

namespace PolyTransit.AwsSnsSqs;

public static class MessagingOptionsExtensions
{
    /// <summary>
    /// Uses AWS SNS and SQS (Standard) as the event transport. Values come from the "AwsSnsSqs" subsection of the Messaging configuration (when present), then <paramref name="configure"/> overrides them.
    /// Commands, request/response, FIFO and scheduling are not supported by this transport.
    /// </summary>
    public static MessagingOptions UseAwsSnsSqs(this MessagingOptions options, Action<AwsSnsSqsOptions>? configure = null)
    {
        var aws = new AwsSnsSqsOptions();
        if (options.Configuration?.GetSection("AwsSnsSqs") is { } section) aws.ReadFrom(section);
        configure?.Invoke(aws);
        aws.Validate();   // fail at configuration time, before any connection

        return options.ConfigureServices(services =>
        {
            services.TryAddSingleton(aws);
            services.TryAddSingleton<AwsSnsSqsTransport>();
            services.TryAddSingleton<IMessageTransport>(sp => sp.GetRequiredService<AwsSnsSqsTransport>());
        });
    }

    /// <summary>
    /// Subscribes this instance to the registry's contract-published notifications on the SNS topic <c>pt-polytransit_pcontracts</c> (docs/contract-notifications-cloud-design.md). Each
    /// running instance gets a queue and a subscription of its own (needs the rights listed in <see cref="AwsSnsSqsOptions.NotificationQueue"/>), or listens on that queue. Notifications
    /// are hints, never schema bytes: fetch the authoritative contract from the registry. They can be duplicated (dropped here), delayed, out of order or lost;
    /// <paramref name="onResync"/> runs after the listener starts and after a receive problem.
    /// </summary>
    public static MessagingOptions UseAwsContractNotifications(this MessagingOptions options,
        Func<ContractPublished, CancellationToken, Task> handler,
        Func<CancellationToken, Task>? onResync = null) =>
        options.ConfigureServices(services => services.TryAddSingleton(sp =>
            new AwsContractNotificationListener(handler, onResync, sp.GetRequiredService<ILogger<AwsContractNotificationListener>>())));

    /// <summary>
    /// Refreshes a configured contract when the registry announces it, and reconciles every configured contract after the listener starts or has a problem (docs/contract-refresh.md). A
    /// notification only hints; the contract is fetched from the registry, checked and added. Use this instead of <see cref="UseAwsContractNotifications"/>, or call
    /// <c>MessagingRuntime.OnContractPublishedAsync</c> from your own handler.
    /// </summary>
    public static MessagingOptions RefreshContractsOnAwsNotification(this MessagingOptions options) =>
        options.ConfigureServices(services => services.TryAddSingleton(sp =>
            new AwsContractNotificationListener(
                (published, ct) => sp.GetRequiredService<MessagingRuntime>().OnContractPublishedAsync(published, ct),
                async ct => await sp.GetRequiredService<MessagingRuntime>().ReconcileContractsAsync(ct),
                sp.GetRequiredService<ILogger<AwsContractNotificationListener>>())));
}
