# PolyTransit.ContractCli

The `polytransit-contracts` command-line tool for CI: lint, validate, diff, check compatibility, publish contracts to a Contract Registry, and generate C#, Python, TypeScript and Go types from the contract files.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); APIs can still change before 1.0.

## About PolyTransit

[PolyTransit](https://github.com/tomlazelle/PolyTransitProject) is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports. Messages are defined by JSON Schema contracts held in a Contract Registry, so a message published from one language is validated and consumed by any other.

## What this package is for

Contracts are JSON Schema files laid out as `<domain>/<message-name>/<version>.json`. This tool checks them offline, asks the registry whether a change is compatible, and publishes new versions, so a breaking change fails a pull request instead of production. It is a .NET tool, so it needs the .NET SDK or runtime on the machine that runs it.

## Requirements

- Runtime: .NET 10 (`net10.0`).
- Installed as a .NET tool, so the .NET SDK or runtime; `compatibility` and `publish` also need a reachable Contract Registry.
- Guide: [Contract CI](https://tomlazelle.github.io/PolyTransitProject/tooling/contract-ci).

## Install

```bash
dotnet tool install --global PolyTransit.ContractCli --prerelease
```

## Quick start

```bash
polytransit-contracts lint --contracts contracts
polytransit-contracts compatibility --contracts contracts --registry-url https://registry.example.com
polytransit-contracts publish --contracts contracts --registry-url https://registry.example.com --token-file ./registry.token

polytransit-contracts generate --language csharp --contracts contracts --out src/Contracts --namespace MyCompany.Contracts
polytransit-contracts generate --language python --contracts contracts --out my_service/contracts --check
```

## Good to know

- Exit codes: 0 ok, 1 a check failed, 2 usage error, 3 registry unavailable or the credentials were rejected.
- `generate --check` writes nothing and exits 1 when a generated file is missing or differs, so stale generated code fails CI.
- There is deliberately no `--token` option: a command line shows up in process lists and CI logs. Use `--token-file` or `POLYTRANSIT_REGISTRY_TOKEN`.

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

- [Contract CI](https://tomlazelle.github.io/PolyTransitProject/tooling/contract-ci)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

## License

Apache-2.0. Copyright (c) PolyTransit contributors.
