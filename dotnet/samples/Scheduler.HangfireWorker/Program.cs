// A Hangfire server that dispatches PolyTransit schedules (docs/adr/010-hangfire-scheduling-provider.md). This is an ordinary Hangfire setup (your storage,
// your server); PolyTransit only adds AddHangfireScheduling(). The server needs messaging because it publishes the stored messages. Configuration
// (environment variables use __ for ':'):
//   Messaging:ApplicationName, Messaging:RabbitMq:*          the broker
//   Scheduling:ConnectionString                              the PostgreSQL database Hangfire uses
using Hangfire;
using Hangfire.PostgreSql;
using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Scheduling.Hangfire;

var builder = Host.CreateApplicationBuilder(args);

var connection = builder.Configuration["Scheduling:ConnectionString"]
    ?? throw new InvalidOperationException("Set Scheduling:ConnectionString (env Scheduling__ConnectionString) to the PostgreSQL connection string.");

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options => options.UseRabbitMq());
builder.Services.AddHangfire(config => config.UsePostgreSqlStorage(storage => storage.UseNpgsqlConnection(connection)));
// SchedulePollingInterval is how often Hangfire looks for due scheduled jobs (default 15 s): it bounds how late a schedule can start.
builder.Services.AddHangfireServer(options => options.SchedulePollingInterval = TimeSpan.FromSeconds(1));
builder.Services.AddHangfireScheduling();

await builder.Build().RunAsync();
