using Hangfire;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Client.Scheduling;

namespace PolyTransit.Scheduling.Hangfire;

public static class HangfireSchedulingExtensions
{
    /// <summary>
    /// Uses Hangfire as the scheduling provider. Call after <c>AddMessaging</c> and Hangfire's own <c>AddHangfire(...)</c>: your Hangfire storage and
    /// workers do the timing, so no PolyTransit scheduler is deployed. Processes that only schedule need <c>AddHangfire</c> with the shared storage but no
    /// <c>AddHangfireServer</c>; the process that runs the Hangfire server must also have <c>AddMessaging</c> configured (it publishes).
    /// </summary>
    public static IServiceCollection AddHangfireScheduling(
        this IServiceCollection services, Action<HangfireSchedulingOptions>? configure = null, Action<SchedulingOptions>? configureScheduling = null)
    {
        var options = new HangfireSchedulingOptions();
        configure?.Invoke(options);
        options.Validate();
        services.RemoveAll<HangfireSchedulingOptions>();
        services.AddSingleton(options);
        services.TryAddSingleton<HangfireScheduleStore>();
        services.TryAddTransient<HangfireDispatchJob>();
        return services.AddMessageScheduling<HangfireScheduleProvider>(configureScheduling);
    }
}
