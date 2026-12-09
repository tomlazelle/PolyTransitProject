# .NET quickstart

.NET 10. Prerequisite: the broker and registry from the [quickstart overview](README.md). Packages: `PolyTransit.Client`
and `PolyTransit.RabbitMQ` (plus `PolyTransit.Abstractions`, pulled in transitively).

## Define the message

A C# type *implements* a contract. The attribute only says which one; it never goes on the wire, and the schema stays the
source of truth.

```csharp
using PolyTransit.Contracts;

[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);
```

Startup fails with a clear message if the type does not match the registered contract's name and version.

## Publish

```csharp
using PolyTransit.Client.Hosting;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();               // declare what this app publishes
});

var app = builder.Build();

app.MapPost("/orders", async (decimal total, IMessagePublisher publisher, CancellationToken ct) =>
{
    await publisher.PublishAsync(new OrderSubmitted(Guid.NewGuid(), total, DateTimeOffset.UtcNow), ct);
    return Results.Accepted();                            // returned once the broker confirmed it
});

app.Run();
```

A message that breaks the contract (for example a negative total) throws `ContractValidationException` before anything is sent.

## Consume

```csharp
using PolyTransit.Consumers;

public sealed class OrderSubmittedConsumer(ILogger<OrderSubmittedConsumer> logger) : IMessageConsumer<OrderSubmitted>
{
    // Only validated messages arrive here; throw to have the message retried, then moved to the error queue.
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct)
    {
        logger.LogInformation("Order {OrderId} total {Total} from {Source}",
            context.Message.OrderId, context.Message.Total, context.Source);
        return Task.CompletedTask;
    }
}

// in Program.cs:
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();   // a new DI scope per message
});
```

## Configuration

```json
{ "Messaging": {
    "ApplicationName": "order-service",
    "ContractRegistry": { "BaseUrl": "http://localhost:5050" },
    "RabbitMq": { "Host": "localhost", "Port": 5672, "UserName": "guest", "Password": "guest" } } }
```

Complete runnable versions: [`dotnet/samples/Sample.Producer`](../../dotnet/samples/Sample.Producer) and
[`Sample.Consumer`](../../dotnet/samples/Sample.Consumer). Behaviour options (retry, concurrency, health checks):
[README](../../README.md#configuration).
