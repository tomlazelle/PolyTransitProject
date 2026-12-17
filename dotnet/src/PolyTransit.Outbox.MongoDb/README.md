# PolyTransit.Outbox.MongoDb

The MongoDB transactional outbox for PolyTransit .NET: messages are written in the same multi-document transaction (`IClientSessionHandle`) as your business change and published afterwards with retries.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

A transactional outbox writes the message as a row in the same database transaction as your business change; a dispatcher publishes committed rows afterwards and retries until the broker confirms. Delivery is at-least-once under a stable message id, so consumers should deduplicate (see `PolyTransit.Inbox.Postgres`). MongoDB multi-document transactions need a replica set or a sharded cluster; the host fails to start with an actionable message on a standalone server.

## Requirements

- Runtime: .NET 10 (`net10.0`).
- MongoDB as a replica set or sharded cluster (multi-document transactions; a standalone server is refused at startup), and `PolyTransit.Client` with a transport.
- Guide: [Transactional outbox](https://tomlazelle.github.io/PolyTransitProject/guide/outbox).

## Install

```bash
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.RabbitMQ --prerelease
dotnet add package PolyTransit.Outbox.MongoDb --prerelease
```

## Quick start

```csharp
using PolyTransit.Client.Hosting;
using PolyTransit.Outbox;
using PolyTransit.Outbox.MongoDb;
using PolyTransit.RabbitMQ.Configuration;

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();
    options.UseOutbox(b => b.UseMongoDb(connectionString, "orders", scope: "orders"));   // or UseMongoDb(existingClient, "orders")
});

// enqueue inside a transaction of your IClientSessionHandle:
await outbox.EnqueueAsync(session, new OrderSubmitted(orderId, total, DateTimeOffset.UtcNow));
```

## Good to know

- Enqueueing with a session that has no active transaction throws; a message is never silently written outside your transaction.
- Use a majority write concern for your transactions so a failover cannot lose a committed message.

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

- [Transactional outbox](https://tomlazelle.github.io/PolyTransitProject/guide/outbox)
- [Outbox reference (.NET)](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox.md)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
