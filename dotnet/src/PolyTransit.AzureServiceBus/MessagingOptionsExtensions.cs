using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Client.Configuration;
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
}
