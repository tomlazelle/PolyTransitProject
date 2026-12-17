# PolyTransit.Scheduling.BodyStore.FileSystem

A server-storage body store for PolyTransit scheduling: it keeps large scheduled message bodies in a local or mounted directory instead of the scheduling engine's tables.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

A scheduled message's body is normally kept in the scheduling engine's tables. A body store keeps large bodies elsewhere and leaves only a reference in the engine, which keeps those tables small. Register it next to a scheduling provider (`PolyTransit.Scheduling.Postgres`, `.Hangfire` or `.Quartz`). Every process that schedules or dispatches must see the same directory (a mounted volume).

## Requirements

- Runtime: .NET 10 (`net10.0`).
- A directory on a disk that every scheduler and worker can read (a shared volume when they run on different machines), used with one of the scheduling packages.
- Guide: [Scheduled body storage](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-body-storage.md).

## Install

```bash
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.Scheduling.Postgres --prerelease
dotnet add package PolyTransit.Scheduling.BodyStore.FileSystem --prerelease
```

## Quick start

```csharp
using PolyTransit.Scheduling.BodyStore.FileSystem;

services.AddFileSystemBodyStore(o => o.Path = "/var/lib/polytransit/schedule-bodies");
```

## Good to know

- Use durable storage, and the same directory for every process that schedules or dispatches. Each process needs read, write and delete rights on it.

## Documentation

- [Scheduled body storage](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-body-storage.md)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
