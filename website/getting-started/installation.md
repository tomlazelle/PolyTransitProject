# Installation

After this page you can add the PolyTransit SDK for your language to a project, and you know which optional pieces (cloud transports, outbox, tooling) are separate installs.

::: warning Alpha
Every SDK is at `0.1.0-alpha.2` (Python `0.1.0a2`). The release workflow publishes NuGet, PyPI and npm packages and tags the Go module
when a GitHub Release is made, but installing from the public feeds is not exercised until a release exists
([releasing](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/releasing.md#not-verified-here)). If a command below does not
find a package, install from a clone of the repository as shown under each language.
:::

::: code-group

```bash [.NET]
dotnet add package PolyTransit.Client
dotnet add package PolyTransit.RabbitMQ
```

```bash [Python]
pip install polytransit
```

```bash [TypeScript]
npm install polytransit
```

```bash [Go]
go get github.com/tomlazelle/PolyTransitProject/go
```

:::

## What you also need to run

An SDK package is only one half. PolyTransit needs these running next to your services:

| Component | Required? | Why |
| --- | --- | --- |
| A broker (RabbitMQ, or Azure Service Bus or AWS SNS/SQS on the transports that support them) | Yes | it carries the messages |
| The **Contract Registry** (a service, not a package) | Yes, for validated contracts (the default) | each service fetches its contracts from it once at startup and validates locally; with no registry reachable, startup fails |

The registry is a small HTTP service published as a Docker image. It is not installed from NuGet, PyPI, npm or Go: you run it, and every service is pointed at it with the registry URL setting.

```bash
docker volume create polytransit-registry-data
docker run -d --name polytransit-registry -p 127.0.0.1:5050:8080 \
  -e ASPNETCORE_ENVIRONMENT=Development -e Auth__Mode=Disabled \
  -e Registry__Storage__Provider=sqlite -e Registry__Storage__ConnectionString="Data Source=/data/contracts.db" \
  -v polytransit-registry-data:/data \
  tomlazellegmail/polytransit-registry:latest
```

That is a development setup: no authentication, bound to `127.0.0.1` only, never to be exposed. For anything shared run the registry with `Auth__Mode=Jwt` behind TLS ([Contract registry](/operations/registry)). To see it work end to end first, [run a ready-made sample](/getting-started/quickstart#fastest-path-run-a-ready-made-sample). From a clone of the repository, `docker compose up -d rabbitmq contract-registry` starts the registry with RabbitMQ and seeds the sample contracts ([Local environment](/getting-started/local-environment)).

You can opt out of the registry per contract, explicitly, for prototypes: nothing is fetched or validated and the registry URL becomes optional ([Quickstart](/getting-started/quickstart#without-a-registered-contract)).

## Requirements

| SDK | Runtime |
| --- | --- |
| .NET | .NET 10 |
| Python | 3.11+ (`aio-pika`, `jsonschema`) |
| TypeScript | Node 20+, ESM (`amqplib`, `ajv`) |
| Go | Go 1.26+ (`amqp091-go`, `jsonschema`) |

## .NET

Each broker, store and tool is its own package, so an application pulls in only what it uses. `PolyTransit.Abstractions` arrives transitively.

| Package | Use it for |
| --- | --- |
| `PolyTransit.Client` | the core: `AddMessaging`, publishing, consuming (no broker SDK) |
| `PolyTransit.RabbitMQ` | RabbitMQ transport |
| `PolyTransit.AzureServiceBus` | Azure Service Bus transport |
| `PolyTransit.AwsSnsSqs` | AWS SNS/SQS transport |
| `PolyTransit.ContractRegistry.Client` | registry client |
| `PolyTransit.Outbox.Postgres`, `.SqlServer`, `.MongoDb`, `.RavenDb` | transactional outbox stores |
| `PolyTransit.Inbox.Postgres` | consumer idempotency store |
| `PolyTransit.Scheduling.Postgres`, `.Hangfire`, `.Quartz` | scheduling providers |
| `PolyTransit.Scheduling.BodyStore.Aws`, `.Azure`, `.FileSystem` | scheduled message body storage |
| `PolyTransit.Admin` | dotnet tool `polytransit-admin` |
| `PolyTransit.ContractCli` | dotnet tool `polytransit-contracts` |

To build from source: `cd dotnet && dotnet build` (and `dotnet pack -c Release -o artifacts` for local packages).

## Python

The base install covers RabbitMQ. Extras add optional pieces:

```bash
pip install "polytransit[postgres]"   # outbox and inbox (asyncpg)
pip install "polytransit[azure]"      # Azure Service Bus transport
pip install "polytransit[aws]"        # AWS SNS/SQS transport
pip install "polytransit[otel]"       # OpenTelemetry spans
```

From a clone: `pip install -e python`. The package also installs the `polytransit-admin` command.

## TypeScript

`polytransit` is an ES module. Optional features are subpath exports with optional peer dependencies, so install the peer only when you import the subpath:

| Import | Install the peer |
| --- | --- |
| `polytransit/outbox`, `polytransit/inbox` | `pg` |
| `polytransit/azure-servicebus` | `@azure/service-bus`, `@azure/identity` |
| `polytransit/aws-sns-sqs` | `@aws-sdk/client-sns`, `@aws-sdk/client-sqs`, `@aws-sdk/client-sts` |
| tracing | `@opentelemetry/api` |

From a clone: `cd typescript && npm ci && npm run build`. The package ships the `polytransit-admin` command.

## Go

```bash
go get github.com/tomlazelle/PolyTransitProject/go
```

The core module lists no cloud SDK. The Azure Service Bus and AWS SNS/SQS adapters are **separate Go modules**,
`github.com/tomlazelle/PolyTransitProject/go/azureservicebus` and `.../go/awssnssqs`, so the cloud SDKs stay out of your build unless you
import them. A release tags the core and both adapters with the same version, so you install an adapter at the version of the core:

```bash
go get github.com/tomlazelle/PolyTransitProject/go/azureservicebus@<version>
go get github.com/tomlazelle/PolyTransitProject/go/awssnssqs@<version>
```

No release has been cut yet, so these commands do not resolve until the first one is published; until then depend on a checkout of the
repository (the adapters use a `replace` directive to `../` there).

::: warning Support
Cloud adapters exist for Python, TypeScript and Go (events and commands), but only .NET supports every transport feature. Check the
[feature matrix](/reference/feature-matrix) before you pick a broker.
:::

## Next

- [Local environment](/getting-started/local-environment)
- [Quickstart](/getting-started/quickstart)
- [Transports](/transports/overview)

## Going deeper

- [Releasing and verifying packages](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/releasing.md)
