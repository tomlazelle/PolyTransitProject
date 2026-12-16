// A dedicated outbox dispatcher (docs/outbox.md, ADR 014). The application writes outbox rows in its own database transaction and runs no dispatcher
// (OutboxMode.WriterOnly); this process reads the same outbox database and publishes the committed rows. It declares no message types. Run one or
// several (they never claim the same row), per outbox scope. Configuration (environment variables use __ for ':'):
//   Messaging:ApplicationName                           this worker's application name
//   Messaging:Transport                                 rabbitmq (default) | azure | aws: the broker the rows are published to
//   Messaging:RabbitMq:*                                the RabbitMQ broker (a separate credential from the database one)
//   Messaging:AzureServiceBus:*                         ConnectionString (or FullyQualifiedNamespace), ProvisioningMode (docs/azure-service-bus.md)
//   Messaging:AwsSnsSqs:*                               Region, ServiceUrl, NamePrefix, ProvisioningMode (docs/aws-sns-sqs.md); credentials from the AWS default chain
//   Outbox:ConnectionString                             the application's database; needs SELECT/UPDATE/DELETE on polytransit_outbox, no DDL
//   Outbox:Scope                                        the one logical outbox this worker serves (default: the default scope)
// GET /health/live (process) and /health/ready (broker + dispatcher can reach the database).
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using PolyTransit.AwsSnsSqs;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox.Postgres;
using PolyTransit.RabbitMQ.Configuration;

var builder = WebApplication.CreateBuilder(args);

var connection = builder.Configuration["Outbox:ConnectionString"]
    ?? throw new InvalidOperationException("Set Outbox:ConnectionString (env Outbox__ConnectionString) to the application's PostgreSQL connection string.");
var scope = builder.Configuration["Outbox:Scope"] ?? "";

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    switch ((builder.Configuration["Messaging:Transport"] ?? "rabbitmq").ToLowerInvariant())
    {
        case "rabbitmq": options.UseRabbitMq(); break;
        case "azure": options.UseAzureServiceBus(); break;   // events only; the topic is provisioned per ProvisioningMode
        case "aws": options.UseAwsSnsSqs(); break;           // events only
        case var other: throw new InvalidOperationException($"Messaging:Transport '{other}' must be rabbitmq, azure or aws.");
    }
    // The table is created by the application's migration, never by the worker: createSchema false keeps its database role free of DDL rights.
    options.UseOutbox(outbox => outbox.UsePostgres(connection, createSchema: false, scope: scope), x =>
    {
        builder.Configuration.GetSection("Outbox:Dispatch").Bind(x);   // BatchSize, Lease, MaxAttempts, Retention, ...
        x.Mode = OutboxMode.DispatcherOnly;                             // set last: configuration must not turn the worker into something else
    });
});
builder.Services.AddHealthChecks().AddMessaging(tags: ["ready"]).AddOutboxDispatcherCheck(tags: ["ready"]);

var app = builder.Build();
app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = c => c.Tags.Contains("ready") });
await app.RunAsync();
