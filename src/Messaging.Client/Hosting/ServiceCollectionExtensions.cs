using Messaging.Client.Configuration;
using Messaging.Client.Runtime;
using Messaging.Client.Serialization;
using Messaging.ContractRegistry.Client.Http;
using Messaging.Client.Consuming;
using Messaging.Client.Publishing;
using Messaging.Publishing;
using Messaging.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Messaging.Client.Hosting;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddMessaging(this IServiceCollection services, Action<MessagingOptions> configure) =>
        services.AddMessaging(configuration: null, configure);

    /// <summary>
    /// Reads <c>ApplicationName</c> and <c>ContractRegistry:BaseUrl</c> from the given section (typically "Messaging"),
    /// then applies <paramref name="configure"/>, which wins.
    /// </summary>
    public static IServiceCollection AddMessaging(
        this IServiceCollection services, IConfiguration? configuration, Action<MessagingOptions>? configure = null)
    {
        var options = new MessagingOptions { Configuration = configuration };
        if (configuration is not null)
        {
            options.ApplicationName = configuration["ApplicationName"];
            var url = configuration["ContractRegistry:BaseUrl"];
            if (!string.IsNullOrWhiteSpace(url)) options.UseContractRegistry(url);
        }
        configure?.Invoke(options);
        foreach (var registration in options.ServiceRegistrations) registration(services);

        // Consumers are resolved per message from a scope (M5), so register them scoped.
        foreach (var consumer in options.Consumers) services.TryAddScoped(consumer.ConsumerType);

        services.TryAddSingleton(sp =>
        {
            options.ApplicationName ??= sp.GetRequiredService<IHostEnvironment>().ApplicationName;
            return options;
        });
        services.TryAddSingleton<IMessageSerializer, SystemTextJsonMessageSerializer>();

        services.AddHttpClient<IContractRegistryClient, HttpContractRegistryClient>((sp, http) =>
        {
            var o = sp.GetRequiredService<MessagingOptions>();
            if (Uri.TryCreate(o.ContractRegistryBaseUrl, UriKind.Absolute, out var baseUri))
                http.BaseAddress = new Uri(baseUri.AbsoluteUri.TrimEnd('/') + "/");
            http.Timeout = o.ContractRegistryTimeout;
        });

        services.TryAddSingleton<IConsumerEndpointFactory, ConsumerEndpointFactory>();
        services.TryAddSingleton<MessagingRuntime>();
        services.TryAddSingleton<IMessagePublisher, MessagePublisher>();
        services.AddHostedService<MessagingHostedService>();
        return services;
    }
}
