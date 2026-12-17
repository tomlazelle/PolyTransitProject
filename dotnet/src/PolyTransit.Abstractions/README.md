# PolyTransit.Abstractions

The language-neutral contracts, message envelope and interfaces of PolyTransit. It has no transport, database or HTTP dependency.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

You rarely install this on its own: `PolyTransit.Client` and every transport and store package already depend on it. Reference it directly from a shared library that only needs to *declare* messages (for example a `Contracts` project) without taking on the runtime.

## Requirements

- Runtime: .NET 10 (`net10.0`).
- Needs no broker or database: it holds the contract and transport interfaces your code and the other packages share.
- Runnable example: the [.NET first-use sample](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use/dotnet) (validated publish, consume and refusal, one command).

## Install

```bash
dotnet add package PolyTransit.Abstractions --prerelease
```

## Quick start

```csharp
using PolyTransit.Contracts;

// A C# type implements a contract; the attribute only names it and never goes on the wire.
[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);
```

## Good to know

- Message handlers implement `IMessageConsumer<T>` (namespace `PolyTransit.Consumers`); publishing goes through `IMessagePublisher` (`PolyTransit.Publishing`).
- The transport, outbox, inbox and scheduling extension points (`PolyTransit.Transport`, `PolyTransit.Outbox`, `PolyTransit.Inbox`, `PolyTransit.Scheduling`) live here, so a new provider needs only this package.

## Documentation

- [Defining contracts](https://tomlazelle.github.io/PolyTransitProject/guide/contracts)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
