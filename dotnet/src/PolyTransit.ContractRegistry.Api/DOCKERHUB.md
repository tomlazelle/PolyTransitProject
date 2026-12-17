# PolyTransit Contract Registry

The Contract Registry is the service that stores the JSON Schema **contracts** every [PolyTransit](https://github.com/tomlazelle/PolyTransitProject) application validates its messages against. PolyTransit is a language-neutral, contract-first messaging SDK for .NET, Python, TypeScript and Go: RabbitMQ, with optional Azure Service Bus and AWS SNS/SQS transports.

> **Pre-release.** PolyTransit is at version 0.1 (alpha); the interfaces can still change before 1.0.

**The registry is a separate service, not part of the SDK packages.** Applications fetch their contracts from it once at startup, so it must be running and reachable before they start.

## Quick start (development)

No authentication, SQLite in a Docker volume, bound to localhost only:

```sh
docker volume create polytransit-registry-data
docker run -d --name polytransit-registry -p 127.0.0.1:5050:8080 \
  -e ASPNETCORE_ENVIRONMENT=Development -e Auth__Mode=Disabled \
  -e Registry__Storage__Provider=sqlite -e Registry__Storage__ConnectionString="Data Source=/data/contracts.db" \
  -v polytransit-registry-data:/data \
  tomlazellegmail/polytransit-registry:latest
curl -f http://localhost:5050/health
```

Point your applications at `http://localhost:5050` (.NET: `Messaging:ContractRegistry:BaseUrl`; Python `registry_url`; TypeScript `registryUrl`; Go `RegistryURL`). Add `-e Catalog__Enabled=true` to browse the contracts at `http://localhost:5050/catalog/`.

## Try it with a sample

The [first-use fixture](https://github.com/tomlazelle/PolyTransitProject/tree/main/examples/first-use) runs this image with RabbitMQ and a seeded contract, and its samples for .NET, Python, TypeScript and Go each publish a validated message, consume it and show an invalid one refused.

## Tags

| Tag | Meaning |
| --- | --- |
| a version, for example `0.1.0-alpha.1` | An exact release; it never changes. See the Tags tab for the list. |
| `latest` | The most recent release, including pre-releases. Pin a version for anything shared. |

Images are multi-architecture (`linux/amd64`, `linux/arm64`), run as an unprivileged user, listen on port `8080` and have a built-in health check (`GET /health`).

## Configuration

Everything is an environment variable (`__` stands for `:`); the image contains no storage, authentication or secret default.

| Setting | Meaning |
| --- | --- |
| `Registry__Storage__Provider` | `sqlite`, `postgres`, or `memory` (Development only). Required outside Development. |
| `Registry__Storage__ConnectionString` | `Data Source=/data/contracts.db` for `sqlite`, or an Npgsql connection string for `postgres`. |
| `Auth__Mode` | `Jwt`, or `Disabled` (Development only). Required. With `Jwt`, also `Auth__Jwt__Audience` and `Auth__Jwt__Authority` (or `Auth__Jwt__SymmetricKey`). |
| `Catalog__Enabled` | `true` serves the contract catalog UI under `/catalog/`. |
| `Compatibility__Mode` | Compatibility enforced when a version is registered (`none`, `backward`, ...). |
| `Notifications__AmqpUrl` | Optional: announce published contracts on the RabbitMQ control exchange. |
| `Seeding__Directory` | Optional, local bootstrap only: publish the schema files in this folder at startup. |

A production-shaped run:

```sh
docker run -d --name polytransit-registry -p 8080:8080 \
  -e Auth__Mode=Jwt -e Auth__Jwt__Authority=https://idp.example -e Auth__Jwt__Audience=polytransit-registry \
  -e Registry__Storage__Provider=postgres \
  -e Registry__Storage__ConnectionString="Host=db;Database=registry;Username=registry;Password=..." \
  tomlazellegmail/polytransit-registry:<version>   # an exact tag from the Tags tab
```

Never run `Auth__Mode=Disabled` outside development; the registry refuses it in Production. Serve it over HTTPS behind a reverse proxy, supply passwords from a secret, and run one replica with `sqlite` or several with `postgres`.

## Publishing contracts

Publish contract versions from CI with the `polytransit-contracts` tool (`dotnet tool install --global PolyTransit.ContractCli --prerelease`), which lints, checks compatibility and publishes against this registry.

## Links

- [Registry operations guide](https://tomlazelle.github.io/PolyTransitProject/operations/registry)
- [Running the registry with Docker (all settings)](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-docker.md)
- [Registry security](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-security.md)
- [Getting started](https://tomlazelle.github.io/PolyTransitProject/getting-started/installation)
- [Source and issues](https://github.com/tomlazelle/PolyTransitProject)

License: Apache-2.0.
