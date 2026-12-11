// A Quartz.NET scheduler node that dispatches PolyTransit schedules (docs/adr/011-quartz-scheduling-provider.md). This is an ordinary Quartz setup (your
// job store, your scheduler); PolyTransit only adds AddQuartzScheduling(). The node needs messaging because it publishes the stored messages.
// Configuration (environment variables use __ for ':'):
//   Messaging:ApplicationName, Messaging:RabbitMq:*          the broker
//   Scheduling:ConnectionString                              the PostgreSQL database Quartz uses
using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Scheduling.Quartz;
using Quartz;

var builder = Host.CreateApplicationBuilder(args);

var connection = builder.Configuration["Scheduling:ConnectionString"]
    ?? throw new InvalidOperationException("Set Scheduling:ConnectionString (env Scheduling__ConnectionString) to the PostgreSQL connection string.");

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options => options.UseRabbitMq());
builder.Services.AddQuartz(q =>
{
    q.ConfigureScheduler(o => { o.InstanceName = "polytransit"; o.GenerateInstanceId = true;
        // How long an idle node sleeps before looking for new triggers. Schedules stored by another process cannot wake it, so this bounds the lateness (Quartz default: 30 s).
        o.IdleWaitTime = TimeSpan.FromSeconds(1);
    });
    q.UsePersistentStore(store =>
    {
        store.ConfigureStore(o => o.StoreJobDataAsStrings = true);   // PolyTransit keeps strings only in the job data map
        store.UsePostgres(connection);
        store.UseSystemTextJsonSerializer();
        store.UseClustering();                                       // run as many of these nodes as you like; each schedule fires on one
        store.ProvisionSchema();                                     // creates Quartz's tables if missing (or run docs/scheduling-quartz-postgres.sql yourself)
    });
});
builder.Services.AddQuartzHostedService(o => o.WaitForJobsToComplete = true);
builder.Services.AddQuartzScheduling();

await builder.Build().RunAsync();
