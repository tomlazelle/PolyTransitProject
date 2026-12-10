using PolyTransit.Client.Configuration;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Client.Consuming;
using PolyTransit.Client.Publishing;
using PolyTransit.Publishing;
using PolyTransit.Serialization;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace PolyTransit.Client.Hosting;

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
            var token = configuration["ContractRegistry:Token"];
            if (!string.IsNullOrWhiteSpace(token)) options.ContractRegistryToken = token;
            if (TimeSpan.TryParse(configuration["StartupRetryTimeout"], System.Globalization.CultureInfo.InvariantCulture, out var retry))
                options.StartupRetryTimeout = retry;
            if (TimeSpan.TryParse(configuration["ContractRefreshInterval"], System.Globalization.CultureInfo.InvariantCulture, out var refresh))
                options.ContractRefreshInterval = refresh;
            if (bool.TryParse(configuration["Tracing"], out var tracing)) options.Tracing = tracing;
            if (int.TryParse(configuration["MaxConsumerAttempts"], out var attempts)) options.MaxConsumerAttempts = attempts;
            var inv = System.Globalization.CultureInfo.InvariantCulture;
            if (TimeSpan.TryParse(configuration["RetryInitialDelay"], inv, out var initial)) options.RetryInitialDelay = initial;
            if (TimeSpan.TryParse(configuration["RetryMaxDelay"], inv, out var max)) options.RetryMaxDelay = max;
            if (double.TryParse(configuration["RetryBackoffFactor"], System.Globalization.NumberStyles.Float, inv, out var factor)) options.RetryBackoffFactor = factor;
            if (bool.TryParse(configuration["RetryJitter"], out var jitter)) options.RetryJitter = jitter;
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
        }).AddHttpMessageHandler(sp => new RegistryBearerTokenHandler(sp.GetRequiredService<MessagingOptions>()));

        services.TryAddSingleton<IConsumerEndpointFactory, ConsumerEndpointFactory>();
        services.TryAddSingleton<MessagingRuntime>();
        services.TryAddSingleton<MessagePublisher>();
        services.TryAddSingleton<IMessagePublisher>(sp => sp.GetRequiredService<MessagePublisher>());
        services.TryAddSingleton<ICommandSender>(sp => sp.GetRequiredService<MessagePublisher>());
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<RequestCorrelator>();
        services.TryAddSingleton<RequestReplier>();
        services.TryAddSingleton<RequestSender>();
        services.TryAddSingleton<IRequestSender>(sp => sp.GetRequiredService<RequestSender>());
        services.AddHostedService<MessagingHostedService>();
        return services;
    }
}
