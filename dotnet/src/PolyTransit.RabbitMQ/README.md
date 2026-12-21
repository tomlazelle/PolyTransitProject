# PolyTransit.RabbitMQ

The RabbitMQ transport for PolyTransit .NET: topology, confirmed publishing, consuming, retry and error queues, and the `_invalid` queue for messages that fail validation.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

This is the default and most complete transport. It supports events, commands, request/reply, notifications and scheduling, of which the Azure Service Bus and AWS SNS/SQS adapters lack only native scheduling (they schedule through the gateway) and the `polytransit-admin` command (they have a failed-message admin library instead).

## Requirements

- Runtime: .NET 10 (`net10.0`).
- A RabbitMQ broker, and `PolyTransit.Client` plus a reachable Contract Registry.
- Runnable example: the [.NET first-use sample](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use/dotnet) (validated publish, consume and refusal, one command).

## Install

```bash
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.RabbitMQ --prerelease
```

## Quick start

```csharp
using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq(r =>
    {
        r.Host = "rabbit.internal";
        r.Port = 5672;
        r.VirtualHost = "/";
        r.UserName = "orders";
        r.Password = builder.Configuration["Rabbit:Password"]!;
    });
    options.AddPublisher<OrderSubmitted>();
});
```

## Good to know

- Queues default to the broker's queue type; set `r.QueueType = "quorum"` for quorum queues, with `r.ContractQueueTypes["orders.order-submitted"] = "classic"` as a per-contract override.
- `PolyTransit.Admin` (a dotnet tool) inspects and replays the `_error` and `_invalid` queues this transport creates.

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

- [RabbitMQ transport](https://tomlazelle.github.io/PolyTransitProject/transports/rabbitmq)
- [Run the .NET first-use sample](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use/dotnet) (validated publish, consume and refusal, one command)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
