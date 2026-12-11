using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;
using PolyTransit.Client.Scheduling;

namespace PolyTransit.Scheduling.Postgres;

public static class PostgresSchedulingExtensions
{
    private const string DataSourceKey = "polytransit.scheduling";

    /// <summary>
    /// Adds the first-party scheduler backed by PostgreSQL: <see cref="IMessageScheduler"/> plus, unless <paramref name="runWorker"/> is false, the hosted
    /// worker that dispatches due schedules. Call after <c>AddMessaging</c>. A service that only schedules passes <c>runWorker: false</c>; run the worker
    /// in a separate process (or several). The table is created on first use unless <paramref name="createSchema"/> is false.
    /// </summary>
    public static IServiceCollection AddPostgresScheduling(
        this IServiceCollection services, string connectionString, Action<NativeSchedulerOptions>? configure = null,
        Action<SchedulingOptions>? configureScheduling = null, bool runWorker = true, bool createSchema = true)
    {
        var options = new NativeSchedulerOptions();
        configure?.Invoke(options);
        options.Validate();

        // A data source of its own (keyed): the scheduler must use this connection string even when the application registered another NpgsqlDataSource
        // (for the inbox or the outbox), and the container disposes it.
        services.AddKeyedSingleton(DataSourceKey, (_, _) => NpgsqlDataSource.Create(connectionString));
        services.TryAddSingleton(sp => new PostgresScheduleStore(sp.GetRequiredKeyedService<NpgsqlDataSource>(DataSourceKey), createSchema));
        services.AddMessageScheduling<PostgresScheduleProvider>(configureScheduling);
        if (runWorker)
        {
            services.TryAddSingleton(options);
            services.TryAddSingleton<ScheduleDispatchRound>();
            services.AddHostedService<PostgresSchedulerWorker>();
        }
        return services;
    }
}
