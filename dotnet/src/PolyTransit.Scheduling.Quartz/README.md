# PolyTransit.Scheduling.Quartz

The Quartz.NET scheduling provider for PolyTransit .NET: schedule events and commands with your existing Quartz scheduler and job store.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

Scheduling lets you publish an event or send a command at a future time. In .NET you register one scheduling provider next to your transport; `IMessageScheduler` then schedules, reads the status of, cancels and reschedules messages. Scheduling needs a transport that supports it (RabbitMQ). Choose this when you already run Quartz.NET; Quartz never drops a missed or past-due schedule and dispatches it as soon as a node is back.

## Requirements

- Runtime: .NET 10 (`net10.0`).
- A durable Quartz job store, and `PolyTransit.Client` with a transport.
- Guide: [Scheduling](https://tomlazelle.github.io/PolyTransitProject/guide/scheduling).

## Install

```bash
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.RabbitMQ --prerelease
dotnet add package PolyTransit.Scheduling.Quartz --prerelease
```

## Quick start

```csharp
using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.Quartz;

services.AddMessaging(o => { o.UseRabbitMq(); o.AddPublisher<OrderCancelled>(); });
services.AddQuartzScheduling();   // next to your Quartz job store and scheduler nodes

// in your code, with IMessageScheduler injected:
var due = DateTimeOffset.UtcNow.AddHours(1);
var result = await scheduler.ScheduleEventAsync(
    new OrderCancelled(orderId, "payment window expired", due), due,
    new ScheduleOptions { IdempotencyKey = $"payment-window:{orderId}" });
```

## Good to know

- `QuartzSchedulingOptions` sets `MaxAttempts`, the retry backoff, `Retention` and `CleanupInterval`; a failed dispatch retries and then ends `Failed`.
- Use a durable Quartz job store (not RAM) so schedules survive a restart.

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

- [Scheduling](https://tomlazelle.github.io/PolyTransitProject/guide/scheduling)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
