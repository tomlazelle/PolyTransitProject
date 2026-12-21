# PolyTransit.AwsSnsSqs

The AWS SNS/SQS transport for PolyTransit .NET (events and commands): SNS topics fanned out to one SQS Standard queue per consuming application, confirmed publishing, long-polling consuming, visibility extension, parking queues and retry settlement.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

Use it when your events must travel over AWS instead of RabbitMQ. The wire format is the same as on RabbitMQ, so Python, TypeScript and Go services using their own AWS adapters interoperate with it. Request/reply is supported (a short-lived reply queue per process), and so are registry notifications (`UseAwsContractNotifications`, `RefreshContractsOnAwsNotification`), and `AwsFailedMessageAdmin` inspects, counts and replays parked messages. Native scheduling and FIFO are not supported on this transport and fail with an explicit error rather than degrading; schedule through the scheduling gateway instead (`PolyTransit.Scheduling.Gateway`).

## Requirements

- Runtime: .NET 10 (`net10.0`).
- An AWS account (or LocalStack) with SNS and SQS, and `PolyTransit.Client` plus a reachable Contract Registry.
- Guide: [AWS SNS/SQS](https://tomlazelle.github.io/PolyTransitProject/transports/aws-sns-sqs).

## Install

```bash
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.AwsSnsSqs --prerelease
```

## Quick start

```csharp
using PolyTransit.AwsSnsSqs;
using PolyTransit.Client.Hosting;
using PolyTransit.Transport;

builder.Services.AddMessaging(o =>
{
    o.ApplicationName = "billing";
    o.UseContractRegistry("https://registry.example.com");
    o.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
    o.UseAwsSnsSqs(a =>
    {
        a.Region = "eu-west-1";
        a.ProvisioningMode = TransportProvisioningMode.VerifyExisting;   // default
        a.MaxConcurrentCalls = 4;
    });
});
```

## Good to know

- Topics are named `pt-` plus the escaped contract, queues `pt-<app>__<contract>`, each with a `__dlq` parking queue. With `VerifyExisting` (the default) the adapter checks that they exist and never alters them.
- A missing topic is reported as *not sent*, a timeout as an *unknown outcome* and a missing permission as *rejected*.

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

- [AWS SNS/SQS](https://tomlazelle.github.io/PolyTransitProject/transports/aws-sns-sqs)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
