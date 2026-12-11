using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Client.Scheduling;

namespace PolyTransit.Scheduling.Quartz;

public static class QuartzSchedulingExtensions
{
    /// <summary>
    /// Uses Quartz.NET as the scheduling provider. Call after <c>AddMessaging</c> and Quartz's own <c>AddQuartz(...)</c> (with a persistent job store for
    /// production): your Quartz scheduler does the timing, so no PolyTransit scheduler is deployed. Processes that only schedule use the same store without
    /// starting a scheduler (<c>AddQuartz</c> without <c>AddQuartzHostedService</c>); the process that runs Quartz needs <c>AddMessaging</c> too, and
    /// <c>AddJob&lt;QuartzDispatchJob&gt;</c> is not required (jobs are stored with their type; Quartz's DI job factory creates them).
    /// </summary>
    public static IServiceCollection AddQuartzScheduling(
        this IServiceCollection services, Action<QuartzSchedulingOptions>? configure = null, Action<SchedulingOptions>? configureScheduling = null)
    {
        var options = new QuartzSchedulingOptions();
        configure?.Invoke(options);
        options.Validate();
        services.RemoveAll<QuartzSchedulingOptions>();
        services.AddSingleton(options);
        services.TryAddSingleton<QuartzScheduleStore>();
        services.TryAddTransient<QuartzDispatchJob>();
        services.AddHostedService<QuartzCleanupService>();
        return services.AddMessageScheduling<QuartzScheduleProvider>(configureScheduling);
    }
}
