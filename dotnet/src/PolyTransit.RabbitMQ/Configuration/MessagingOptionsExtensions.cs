using PolyTransit.Client.Configuration;
using PolyTransit.RabbitMQ.Connections;
using PolyTransit.RabbitMQ.Publishing;
using PolyTransit.Transport;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace PolyTransit.RabbitMQ.Configuration;

public static class MessagingOptionsExtensions
{
    /// <summary>
    /// Uses RabbitMQ as the transport. Values come from the "RabbitMq" subsection of the Messaging configuration
    /// (when present), then <paramref name="configure"/> overrides them.
    /// </summary>
    public static MessagingOptions UseRabbitMq(this MessagingOptions options, Action<RabbitMqOptions>? configure = null)
    {
        var rabbit = new RabbitMqOptions();
        if (options.Configuration?.GetSection("RabbitMq") is { } section)
        {
            if (section["Host"] is { Length: > 0 } host) rabbit.Host = host;
            if (int.TryParse(section["Port"], out var port)) rabbit.Port = port;
            if (section["VirtualHost"] is { Length: > 0 } vhost) rabbit.VirtualHost = vhost;
            if (section["UserName"] is { Length: > 0 } user) rabbit.UserName = user;
            if (section["Password"] is { Length: > 0 } pass) rabbit.Password = pass;
        }
        configure?.Invoke(rabbit);

        return options.ConfigureServices(services =>
        {
            services.TryAddSingleton(rabbit);
            services.TryAddSingleton<RabbitMqConnection>();
            services.TryAddSingleton<RabbitMqTransport>();
            services.TryAddSingleton<IMessageTransport>(sp => sp.GetRequiredService<RabbitMqTransport>());
        });
    }

    /// <summary>
    /// Subscribes this instance to contract-published notifications from the registry (docs/contract-notifications.md). Each running
    /// instance receives every notification. They are hints, never schema bytes: fetch the authoritative contract from the registry.
    /// Notifications can be duplicated (dropped here), delayed, out of order or lost; <paramref name="onResync"/> is called after every
    /// broker reconnect so you can reconcile anything missed.
    /// </summary>
    public static MessagingOptions UseContractNotifications(this MessagingOptions options,
        Func<PolyTransit.Notifications.ContractPublished, CancellationToken, Task> handler,
        Func<CancellationToken, Task>? onResync = null) =>
        options.ConfigureServices(services => services.TryAddSingleton(sp =>
            new ContractNotificationListener(handler, onResync,
                sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<ContractNotificationListener>>())));
}
