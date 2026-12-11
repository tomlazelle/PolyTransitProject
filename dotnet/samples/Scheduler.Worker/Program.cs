// The native scheduler's dispatch worker (docs/adr/009-native-postgres-scheduler.md). Run one or several: they share one PostgreSQL database and
// never dispatch the same schedule twice while a claim holds. It declares no message types: it publishes the frozen messages other services
// scheduled, creating the event route on first use. Configuration (environment variables use __ for ':'):
//   Messaging:ApplicationName, Messaging:RabbitMq:*          the broker
//   Scheduling:ConnectionString                              the PostgreSQL database holding the schedules
using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Scheduling.Postgres;

var builder = Host.CreateApplicationBuilder(args);

var connection = builder.Configuration["Scheduling:ConnectionString"]
    ?? throw new InvalidOperationException("Set Scheduling:ConnectionString (env Scheduling__ConnectionString) to the PostgreSQL connection string.");

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options => options.UseRabbitMq());
builder.Services.AddPostgresScheduling(connection, runWorker: true);

await builder.Build().RunAsync();
