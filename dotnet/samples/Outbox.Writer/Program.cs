// A sample application that commits business rows and outbox rows in ONE database transaction and runs no dispatcher (OutboxMode.WriterOnly).
// Run Outbox.Worker against the same database to deliver the messages after commit. POST /orders {"total":125.5} stores an order and its
// OrderSubmitted message; add ?rollback=true to see that a rolled-back order never publishes. Configuration (env vars use __ for ':'):
//   Messaging:ApplicationName, Messaging:ContractRegistry:BaseUrl, Messaging:RabbitMq:*
//   Outbox:ConnectionString   the application's PostgreSQL database (business tables and the outbox live together)
//   Outbox:Scope              the logical outbox this application writes to (must match its worker)
using Npgsql;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;
using PolyTransit.Outbox.Postgres;
using PolyTransit.RabbitMQ.Configuration;
using Sample.Contracts;

var builder = WebApplication.CreateBuilder(args);

var connection = builder.Configuration["Outbox:ConnectionString"]
    ?? throw new InvalidOperationException("Set Outbox:ConnectionString (env Outbox__ConnectionString) to the application's PostgreSQL connection string.");
var scope = builder.Configuration["Outbox:Scope"] ?? "";

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();
    options.UseOutbox(outbox => outbox.UsePostgres(connection, scope: scope), x => x.Mode = OutboxMode.WriterOnly);   // creates the table on first use; use a migration in production
});
builder.Services.AddSingleton(NpgsqlDataSource.Create(connection));   // the application's own data source: business tables live here too
builder.Services.AddHealthChecks().AddMessaging(tags: ["ready"]);

var app = builder.Build();
await app.Services.GetRequiredService<PostgresOutboxStore>().EnsureSchemaAsync();   // create the table at startup so a worker started now finds it (production: your migration)
await using (var cmd = app.Services.GetRequiredService<NpgsqlDataSource>().CreateCommand("CREATE TABLE IF NOT EXISTS sample_orders (id uuid PRIMARY KEY, total numeric NOT NULL)"))
    await cmd.ExecuteNonQueryAsync();   // the business table: once at startup, not in a request transaction
app.MapHealthChecks("/health/ready");
app.MapPost("/orders", async (OrderRequest request, bool? rollback, NpgsqlDataSource data, IMessageOutbox outbox) =>
{
    var order = new OrderSubmitted(Guid.NewGuid(), request.Total, DateTimeOffset.UtcNow);
    await using var conn = await data.OpenConnectionAsync();
    await using var tx = await conn.BeginTransactionAsync();
    await using (var cmd = new NpgsqlCommand("INSERT INTO sample_orders VALUES ($1, $2)", conn, tx))
    {
        cmd.Parameters.AddWithValue(order.OrderId);
        cmd.Parameters.AddWithValue(request.Total);
        await cmd.ExecuteNonQueryAsync();
    }
    await outbox.EnqueueAsync(tx, order, new OutboxEnqueueOptions { OrderingKey = $"order-{order.OrderId}" });   // same transaction as the order row
    if (rollback == true) { await tx.RollbackAsync(); return Results.Ok(new { orderId = order.OrderId, committed = false }); }
    await tx.CommitAsync();
    return Results.Ok(new { orderId = order.OrderId, committed = true });
});
await app.RunAsync();

internal sealed record OrderRequest(decimal Total);
