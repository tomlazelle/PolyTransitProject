# PolyTransit.Scheduling.BodyStore.Azure

An Azure Blob Storage body store for PolyTransit scheduling: it keeps large scheduled message bodies in a blob container instead of the scheduling engine's tables.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

A scheduled message's body is normally kept in the scheduling engine's tables. A body store keeps large bodies elsewhere and leaves only a reference in the engine, which keeps those tables small. Register it next to a scheduling provider (`PolyTransit.Scheduling.Postgres`, `.Hangfire` or `.Quartz`).

## Requirements

- Runtime: .NET 10 (`net10.0`).
- An Azure Blob Storage container for large scheduled message bodies, used with one of the scheduling packages.
- Guide: [Scheduled body storage](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-body-storage.md).

## Install

```bash
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.Scheduling.Postgres --prerelease
dotnet add package PolyTransit.Scheduling.BodyStore.Azure --prerelease
```

## Quick start

```csharp
using PolyTransit.Scheduling.BodyStore.Azure;

services.AddAzureBlobBodyStore(o =>
{
    o.ServiceUri = new Uri("https://myaccount.blob.core.windows.net");   // uses DefaultAzureCredential
    // or: o.ConnectionString = "...";
    o.Container = "polytransit-schedule-bodies";                          // the default
    o.CreateContainerIfMissing = true;                                    // the default
});
```

## Good to know

- The identity needs the Storage Blob Data Contributor role on the container (read, write, delete, list); creating the container on first write also needs permission to create containers.

## Documentation

- [Scheduled body storage](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-body-storage.md)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
