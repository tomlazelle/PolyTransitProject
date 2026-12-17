# PolyTransit.Client

The PolyTransit runtime for .NET: contract cache, local JSON Schema validation, the publish and consume pipelines, retries, health checks, and the dependency-injection and hosting integration.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

This is the package every .NET service installs first. Add one transport package next to it (`PolyTransit.RabbitMQ`, `PolyTransit.AzureServiceBus` or `PolyTransit.AwsSnsSqs`). A transactional outbox, an inbox or scheduling are separate packages you add only when you need them.

## Requirements

- Runtime: .NET 10 (`net10.0`).
- A broker through one transport package (for example `PolyTransit.RabbitMQ`) and a reachable Contract Registry (see "Before you run it").
- Runnable example: the [.NET first-use sample](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use/dotnet) (validated publish, consume and refusal, one command).

## Install

```bash
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.RabbitMQ --prerelease
```

## Quick start

```csharp
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.RabbitMQ.Configuration;

[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);

public sealed class OrderSubmittedConsumer(ILogger<OrderSubmittedConsumer> logger) : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct)
    {
        logger.LogInformation("Order {OrderId} total {Total}", context.Message.OrderId, context.Message.Total);
        return Task.CompletedTask;
    }
}

// Program.cs
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();                          // inject IMessagePublisher to publish
    options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();   // a new DI scope per message
});
```

## Good to know

- Contracts are fetched once at startup from the Contract Registry, which runs as a separate service (see below); startup fails if what you declare does not match the registered contract.
- Publishing returns once the broker has confirmed the message, and a payload that breaks its contract is refused before anything is sent. A handler that throws is retried with a delay and then moved to an `_error` queue.

## Before you run it

The **Contract Registry is a separate service**, not part of this package. Applications fetch their contracts from it at startup, so it must be running and reachable. Run the published Docker image:

```bash
docker volume create polytransit-registry-data
docker run -d --name polytransit-registry -p 127.0.0.1:5050:8080 \
  -e ASPNETCORE_ENVIRONMENT=Development -e Auth__Mode=Disabled \
  -e Registry__Storage__Provider=sqlite -e Registry__Storage__ConnectionString="Data Source=/data/contracts.db" \
  -v polytransit-registry-data:/data \
  tomlazellegmail/polytransit-registry:latest
```

That is a development setup without authentication. Tell your application where it is and what it is called, in `appsettings.json` (or `Messaging__ContractRegistry__BaseUrl` and `Messaging__ApplicationName` as environment variables):

```json
{
  "Messaging": {
    "ApplicationName": "orders",
    "ContractRegistry": { "BaseUrl": "http://localhost:5050" }
  }
}
```

See [Contract registry](https://tomlazelle.github.io/PolyTransitProject/operations/registry) for authentication, storage and production use.

## Documentation

- [Quickstart](https://tomlazelle.github.io/PolyTransitProject/getting-started/quickstart)
- [Run the .NET first-use sample](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use/dotnet) (validated publish, consume and refusal, one command)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
