# PolyTransit.Inbox.Postgres

The PostgreSQL inbox store for PolyTransit .NET: durable duplicate suppression for consumers.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

Delivery is at-least-once, so a handler can see the same message id twice. The inbox records processed message ids so a duplicate is dropped before your handler runs, and survives a restart. Use it with any transport and pair it with an outbox on the publishing side.

## Requirements

- Runtime: .NET 10 (`net10.0`).
- A PostgreSQL database for the inbox table, and `PolyTransit.Client` with a transport.
- Guide: [Idempotency and the inbox](https://tomlazelle.github.io/PolyTransitProject/guide/idempotency).

## Install

```bash
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.RabbitMQ --prerelease
dotnet add package PolyTransit.Inbox.Postgres --prerelease
```

## Quick start

```csharp
using PolyTransit.Client.Hosting;
using PolyTransit.Inbox.Postgres;
using PolyTransit.RabbitMQ.Configuration;

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
    options.UseInboxPostgres(connectionString, i => i.Retention = TimeSpan.FromDays(14));
});
```

## Good to know

- Records are kept for the retention you set; pass `createSchema: false` to manage the table yourself with the SQL from the documentation.
- For exactly-once *effects*, complete the inbox record in the same database transaction as your handler's own writes.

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

- [Idempotency and the inbox](https://tomlazelle.github.io/PolyTransitProject/guide/idempotency)
- [Inbox table SQL](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/inbox-postgres.sql)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
