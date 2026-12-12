using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Client.Publishing;
using PolyTransit.Scheduling;

namespace PolyTransit.Client.Scheduling;

public static class SchedulingServiceCollectionExtensions
{
    /// <summary>
    /// Adds <see cref="IMessageScheduler"/> backed by <typeparamref name="TProvider"/> (a singleton). Call after AddMessaging. Without a provider
    /// registration nothing resolves: there is no default scheduler and no fallback to immediate publish.
    /// </summary>
    public static IServiceCollection AddMessageScheduling<TProvider>(this IServiceCollection services, Action<SchedulingOptions>? configure = null)
        where TProvider : class, IScheduleProvider
    {
        services.RemoveAll<IScheduleProvider>();   // one provider: the last call wins, deterministically
        services.AddSingleton<IScheduleProvider, TProvider>();
        return services.AddCore(configure);
    }

    /// <summary>Adds <see cref="IMessageScheduler"/> backed by the provider the factory returns.</summary>
    public static IServiceCollection AddMessageScheduling(this IServiceCollection services, Func<IServiceProvider, IScheduleProvider> providerFactory, Action<SchedulingOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(providerFactory);
        services.RemoveAll<IScheduleProvider>();
        services.AddSingleton(providerFactory);
        return services.AddCore(configure);
    }

    /// <summary>
    /// Keeps large scheduled bodies in <paramref name="storeFactory"/>'s store instead of the scheduling engine (see <see cref="SchedulingOptions.InlineMaxBytes"/>).
    /// Register it in every process that schedules <i>and</i> every process that dispatches (scheduler worker, Hangfire server, Quartz node).
    /// </summary>
    public static IServiceCollection AddScheduledBodyStore(this IServiceCollection services, Func<IServiceProvider, IScheduledBodyStore> storeFactory)
    {
        ArgumentNullException.ThrowIfNull(storeFactory);
        services.RemoveAll<IScheduledBodyStore>();
        services.AddSingleton<IScheduledBodyStore>(sp => new MeteredBodyStore(storeFactory(sp)));   // metrics on every store
        return services;
    }

    /// <summary>
    /// Runs the <see cref="ScheduledBodySweeper"/> in this process: it removes stored bodies of dispatched or cancelled schedules and orphans.
    /// Needs <see cref="AddScheduledBodyStore"/> and a scheduling provider in the same process.
    /// </summary>
    public static IServiceCollection AddScheduledBodySweeper(this IServiceCollection services, Action<BodySweeperOptions>? configure = null)
    {
        var options = new BodySweeperOptions();
        configure?.Invoke(options);
        options.Validate();
        services.RemoveAll<BodySweeperOptions>();
        services.AddSingleton(options);
        services.AddHostedService(sp => new ScheduledBodySweeper(
            sp.GetRequiredService<IScheduledBodyStore>(), sp.GetRequiredService<IScheduleProvider>(), options,
            sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<ScheduledBodySweeper>>(), sp.GetService<TimeProvider>()));
        return services;
    }

    private static IServiceCollection AddCore(this IServiceCollection services, Action<SchedulingOptions>? configure)
    {
        var options = new SchedulingOptions();
        configure?.Invoke(options);
        services.RemoveAll<SchedulingOptions>();
        services.AddSingleton(options);
        services.TryAddSingleton<IScheduledMessageDispatcher, ScheduledMessageDispatcher>();
        services.RemoveAll<IMessageScheduler>();
        services.RemoveAll<IRawMessageScheduler>();
        services.AddSingleton(sp => new MessageScheduler(
            sp.GetRequiredService<MessagePublisher>(), sp.GetRequiredService<IScheduleProvider>(), sp.GetRequiredService<SchedulingOptions>(),
            sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<MessageScheduler>>(), sp.GetService<TimeProvider>(), sp.GetService<IScheduledBodyStore>()));
        services.AddSingleton<IMessageScheduler>(sp => sp.GetRequiredService<MessageScheduler>());
        services.AddSingleton<IRawMessageScheduler>(sp => sp.GetRequiredService<MessageScheduler>());
        return services;
    }
}
