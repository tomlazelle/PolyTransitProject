using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Scheduling;
using PolyTransit.Serialization;

namespace PolyTransit.Scheduling.Gateway;

public static class GatewaySchedulingServiceCollectionExtensions
{
    /// <summary>
    /// Schedules through the HTTP scheduling gateway: registers one <see cref="GatewayMessageScheduler"/> as <see cref="IMessageScheduler"/> (replacing any other scheduling provider, there is one
    /// scheduler per application) and a hosted service that opens it at start, so a gateway for another transport or API version stops the host. A gateway that is merely unreachable at start does
    /// not: it is retried on first use. The application's <see cref="IMessageSerializer"/> is used when registered. No messaging transport is needed in this process to schedule.
    /// </summary>
    public static IServiceCollection AddGatewayScheduling(this IServiceCollection services, Action<GatewaySchedulingOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var options = new GatewaySchedulingOptions();
        configure(options);
        options.Validate();

        services.RemoveAll<IMessageScheduler>();
        services.RemoveAll<GatewayMessageScheduler>();
        services.AddSingleton(sp => new GatewayMessageScheduler(
            new HttpClient(new SocketsHttpHandler { PooledConnectionLifetime = TimeSpan.FromMinutes(2) }), options, sp.GetService<IMessageSerializer>(), ownsClient: true));
        services.AddSingleton<IMessageScheduler>(sp => sp.GetRequiredService<GatewayMessageScheduler>());
        services.AddHostedService(sp => new GatewaySchedulerOpener(sp.GetRequiredService<GatewayMessageScheduler>(), sp.GetService<ILogger<GatewayMessageScheduler>>()));
        return services;
    }

    private sealed class GatewaySchedulerOpener(GatewayMessageScheduler scheduler, ILogger? logger) : IHostedService
    {
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            try { await scheduler.OpenAsync(cancellationToken); }
            catch (SchedulerUnavailableException ex)
            {
                // Publishing and consuming do not depend on the gateway, so a gateway that is down at start does not stop the host; the first scheduling call opens it again.
                logger?.LogWarning(ex, "The scheduling gateway is not reachable at start; scheduling will retry on first use.");
            }
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
