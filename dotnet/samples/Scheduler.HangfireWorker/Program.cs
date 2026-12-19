// A Hangfire server that dispatches PolyTransit schedules (ADR 010). This is an ordinary Hangfire setup (your storage,
// your server); PolyTransit only adds AddHangfireScheduling(). The server needs messaging because it publishes the stored messages. Configuration
// (environment variables use __ for ':'):
//   Scheduling:Transport                                     rabbitmq | azureservicebus: the same value as the gateway's Gateway:Transport (a different one refuses to start)
//   Messaging:ApplicationName, Messaging:RabbitMq:* or Messaging:AzureServiceBus:*   the broker
//   Scheduling:ConnectionString                              the PostgreSQL database Hangfire uses
using Hangfire;
using Hangfire.PostgreSql;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Scheduling.Postgres;
using PolyTransit.Scheduling.Hangfire;

var builder = Host.CreateApplicationBuilder(args);

var connection = builder.Configuration["Scheduling:ConnectionString"]
    ?? throw new InvalidOperationException("Set Scheduling:ConnectionString (env Scheduling__ConnectionString) to the PostgreSQL connection string.");

// One transport per deployment, the same as the gateway's; the database records it and a process configured differently refuses to start.
var transport = builder.Configuration["Scheduling:Transport"]?.Trim().ToLowerInvariant() switch
{
    "rabbitmq" => "rabbitmq",
    "azureservicebus" => "azureservicebus",
    var other => throw new InvalidOperationException($"Set Scheduling:Transport (env Scheduling__Transport) to 'rabbitmq' or 'azureservicebus' (got '{other}')."),
};
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options => { if (transport == "rabbitmq") options.UseRabbitMq(); else options.UseAzureServiceBus(); });
builder.Services.AddSchedulingTransportCheck(connection, transport);
builder.Services.AddHangfire(config => config.UsePostgreSqlStorage(storage => storage.UseNpgsqlConnection(connection)));
// SchedulePollingInterval is how often Hangfire looks for due scheduled jobs (default 15 s): it bounds how late a schedule can start.
builder.Services.AddHangfireServer(options => options.SchedulePollingInterval = TimeSpan.FromSeconds(1));
builder.Services.AddHangfireScheduling();

await builder.Build().RunAsync();
