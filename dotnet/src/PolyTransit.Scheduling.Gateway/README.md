# PolyTransit.Scheduling.Gateway

The scheduling gateway client for PolyTransit .NET: schedule events and commands through the HTTP scheduling gateway, the same way the Python, TypeScript and Go SDKs do.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

`IMessageScheduler` backed by the scheduling gateway service instead of an in-process engine. Use it when one gateway serves several applications or languages, or when the application should not host a scheduler. The gateway validates and stores the message and its workers publish it at the due time on the gateway's transport (RabbitMQ, Azure Service Bus or AWS SNS/SQS; one per deployment). A 202 means the schedule is durable, not delivered; delivery is at-least-once and never early.

## Requirements

- Runtime: .NET 10 (`net10.0`).
- A running scheduling gateway (`PolyTransit.SchedulingGateway`) and a bearer token for it.
- Guide: [Scheduling](https://tomlazelle.github.io/PolyTransitProject/guide/scheduling).

## Install

```bash
dotnet add package PolyTransit.Scheduling.Gateway --prerelease
```

## Quick start

```csharp
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.Gateway;

services.AddGatewayScheduling(o =>
{
    o.BaseUrl = "https://scheduling.internal";
    o.TokenProvider = ct => ValueTask.FromResult<string?>(GetToken());
    o.ExpectedTransport = "rabbitmq";   // refuse a gateway that dispatches to another broker
});

// with IMessageScheduler injected (the message type needs [MessageContract]):
var result = await scheduler.ScheduleEventAsync(new OrderCancelled(orderId, "late", DateTimeOffset.UtcNow),
    DateTimeOffset.UtcNow.AddHours(1), new ScheduleOptions { IdempotencyKey = "cancel-" + orderId });
```

Host start-up reads `GET /v1/capabilities` and stops on an unsupported API version or a transport mismatch; a gateway that is only unreachable at start is retried on the first call. Errors: `SchedulerAuthException`, `ScheduleRejectedException`, `SchedulerUnavailableException` (`MaybeApplied` says whether a write may have taken effect), `SchedulerTransportMismatchException`, `ScheduleConflictException` and `ContractValidationException`.

## Status

Pre-release (0.1 alpha). This client is tested against the in-process gateway on RabbitMQ and against gateways dispatching to the Service Bus emulator and LocalStack. The gateway itself has also been run against a real Azure Service Bus namespace and a real AWS account (`docs/live-cloud.md`, #403), but with the Python scheduling client, not this one.
