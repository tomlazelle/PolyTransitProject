using Hangfire;
using Hangfire.PostgreSql;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.Extensions.Options;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Scheduling;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.Hangfire;
using PolyTransit.Scheduling.Postgres;
using PolyTransit.Scheduling.Quartz;
using Quartz;

namespace PolyTransit.SchedulingGateway;

/// <summary>The gateway's composition, separate from <c>Program</c> so tests can host it in process with their own configuration.</summary>
public static class GatewayApp
{
    /// <summary>Reads the configuration and registers everything. Call <c>builder.Build()</c> afterwards, then <see cref="Map"/>.</summary>
    public static void Compose(WebApplicationBuilder builder)
    {
        // Both are required choices with no default: the gateway never starts unauthenticated by accident or without knowing which engine it fronts.
        var gateway = GatewayOptions.From(builder.Configuration);
        var auth = GatewayAuthOptions.From(builder.Configuration, builder.Environment);
        builder.Services.AddSingleton(gateway);
        builder.Services.AddSingleton(auth);
        builder.Services.AddSingleton<GatewayAccess>();

        builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
    {
        options.Use(gateway.Transport);
        foreach (var contract in gateway.Contracts) options.AddDynamicContract(contract.Name, contract.Version);
    });

        builder.Services.AddSchedulingTransportCheck(gateway.ConnectionString, gateway.Transport.Id());   // a worker or gateway configured for another broker refuses to start
        var (configureScheduling, hasBodyStore) = BodyStorage.Configure(builder.Services, builder.Configuration);

        switch (gateway.Backend)
        {
            case GatewayBackend.Postgres:
                builder.Services.AddPostgresScheduling(gateway.ConnectionString, configureScheduling: configureScheduling, runWorker: gateway.Dispatch);
                break;
            case GatewayBackend.Hangfire:
                builder.Services.AddHangfire(config => config.UsePostgreSqlStorage(storage => storage.UseNpgsqlConnection(gateway.ConnectionString)));
                if (gateway.Dispatch) builder.Services.AddHangfireServer(o => o.SchedulePollingInterval = TimeSpan.FromSeconds(1));
                builder.Services.AddHangfireScheduling(configureScheduling: configureScheduling);
                break;
            case GatewayBackend.Quartz:
                builder.Services.AddQuartz(q =>
                {
                    q.ConfigureScheduler(o => { o.InstanceName = "polytransit"; o.GenerateInstanceId = true; o.IdleWaitTime = TimeSpan.FromSeconds(1); });
                    q.UsePersistentStore(store =>
                    {
                        store.ConfigureStore(o => o.StoreJobDataAsStrings = true);
                        store.UsePostgres(gateway.ConnectionString);
                        store.UseSystemTextJsonSerializer();
                        store.UseClustering();
                        store.ProvisionSchema();
                    });
                });
                if (gateway.Dispatch) builder.Services.AddQuartzHostedService(o => o.WaitForJobsToComplete = true);
                builder.Services.AddQuartzScheduling(configureScheduling: configureScheduling);
                break;
        }

        builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme).AddJwtBearer();
        builder.Services.AddOptions<JwtBearerOptions>(JwtBearerDefaults.AuthenticationScheme).Configure<GatewayAuthOptions>((o, a) => a.Configure(o));
        builder.Services.AddAuthorization();
        var health = builder.Services.AddHealthChecks().AddMessaging();
        if (hasBodyStore) health.AddScheduledBodyStoreCheck();   // a configured body store is part of readiness
    }

    /// <summary>Adds authentication, the health checks and the v1 endpoints.</summary>
    public static void Map(WebApplication app)
    {
        var auth = app.Services.GetRequiredService<GatewayAuthOptions>();
        if (auth.Mode == AuthMode.Jwt)
        {
            _ = app.Services.GetRequiredService<IOptionsMonitor<JwtBearerOptions>>().Get(JwtBearerDefaults.AuthenticationScheme);   // an invalid setting fails startup now
            app.UseAuthentication();
            app.UseAuthorization();
        }
        else
            app.Logger.LogWarning("Gateway authentication is DISABLED (Auth:Mode=Disabled). Development only: anyone who can reach this port can schedule messages.");

        app.MapHealthChecks("/health/ready").AllowAnonymous();   // 200 only once contracts are loaded and the broker is connected
        app.MapSchedulingGateway();
    }
}
