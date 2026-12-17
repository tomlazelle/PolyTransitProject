# PolyTransit.Outbox.SqlServer

The SQL Server transactional outbox for PolyTransit .NET: messages are written in the same `SqlTransaction` as your business change and published afterwards with retries.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

A transactional outbox writes the message as a row in the same database transaction as your business change; a dispatcher publishes committed rows afterwards and retries until the broker confirms. Delivery is at-least-once under a stable message id, so consumers should deduplicate (see `PolyTransit.Inbox.Postgres`).

## Requirements

- Runtime: .NET 10 (`net10.0`).
- A SQL Server database for the outbox table, and `PolyTransit.Client` with a transport.
- Guide: [Transactional outbox](https://tomlazelle.github.io/PolyTransitProject/guide/outbox).

## Install

```bash
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.RabbitMQ --prerelease
dotnet add package PolyTransit.Outbox.SqlServer --prerelease
```

## Quick start

```csharp
using PolyTransit.Client.Hosting;
using PolyTransit.Outbox;
using PolyTransit.Outbox.SqlServer;
using PolyTransit.RabbitMQ.Configuration;

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();
    options.UseOutbox(b => b.UseSqlServer(connectionString, createSchema: false, scope: "orders"));
});

// enqueue with your own SqlTransaction, then commit it:
await outbox.EnqueueAsync(sqlTransaction, new OrderSubmitted(orderId, total, DateTimeOffset.UtcNow));
```

## Good to know

- Set `createSchema: false` in production and apply the SQL from the documentation as a migration.
- Unlike the PostgreSQL store, an outage counts against the attempt limit on this provider.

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
- [SQL Server schema](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-sqlserver.sql)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
