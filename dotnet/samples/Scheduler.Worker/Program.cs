// The native scheduler's dispatch worker (ADR 009). Run one or several: they share one PostgreSQL database and
// never dispatch the same schedule twice while a claim holds. It declares no message types: it publishes the frozen messages other services
// scheduled. On RabbitMQ it creates the event route on first use; on Azure Service Bus (VerifyExisting, the default) the topics and command queues must already exist and a missing one fails the dispatch. Configuration (environment variables use __ for ':'):
//   Scheduling:Transport                                     rabbitmq | azureservicebus | awssnssqs: the same value as the gateway's Gateway:Transport (a different one refuses to start)
//   Messaging:ApplicationName, Messaging:RabbitMq:* or Messaging:AzureServiceBus:* or Messaging:AwsSnsSqs:*   the broker
//   Scheduling:ConnectionString                              the PostgreSQL database holding the schedules
using PolyTransit.AwsSnsSqs;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Scheduling.Postgres;

var builder = Host.CreateApplicationBuilder(args);

var connection = builder.Configuration["Scheduling:ConnectionString"]
    ?? throw new InvalidOperationException("Set Scheduling:ConnectionString (env Scheduling__ConnectionString) to the PostgreSQL connection string.");

// One transport per deployment, the same as the gateway's; the database records it and a process configured differently refuses to start.
var transport = builder.Configuration["Scheduling:Transport"]?.Trim().ToLowerInvariant() switch
{
    "rabbitmq" => "rabbitmq",
    "azureservicebus" => "azureservicebus",
    "awssnssqs" => "awssnssqs",
    var other => throw new InvalidOperationException($"Set Scheduling:Transport (env Scheduling__Transport) to 'rabbitmq', 'azureservicebus' or 'awssnssqs' (got '{other}')."),
};
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options => { switch (transport) { case "rabbitmq": options.UseRabbitMq(); break; case "azureservicebus": options.UseAzureServiceBus(); break; default: options.UseAwsSnsSqs(); break; } });
builder.Services.AddSchedulingTransportCheck(connection, transport);
builder.Services.AddPostgresScheduling(connection, runWorker: true);

await builder.Build().RunAsync();
