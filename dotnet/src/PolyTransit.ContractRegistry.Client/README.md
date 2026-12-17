# PolyTransit.ContractRegistry.Client

The HTTP client for the PolyTransit Contract Registry. It loads contracts once at startup so the runtime can validate messages locally.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

`PolyTransit.Client` already references this package, so a service that uses `AddMessaging` does not install it separately. Reference it directly only for a tool or service that has to talk to the registry's HTTP API without the messaging runtime.

## Requirements

- Runtime: .NET 10 (`net10.0`).
- A reachable Contract Registry (the published Docker image `tomlazellegmail/polytransit-registry`).
- Runnable example: the [.NET first-use sample](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use/dotnet) (validated publish, consume and refusal, one command).

## Install

```bash
dotnet add package PolyTransit.ContractRegistry.Client --prerelease
```

## Good to know

- In a normal service you point the runtime at the registry with `options.UseContractRegistry("https://registry.example.com")`, or with the `Messaging` configuration section; the client is registered for you.
- For publishing contracts from CI use the `PolyTransit.ContractCli` tool instead.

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

- [Contract registry](https://tomlazelle.github.io/PolyTransitProject/operations/registry)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
