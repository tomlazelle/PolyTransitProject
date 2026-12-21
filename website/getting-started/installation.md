# Installation

After this page you can add the PolyTransit SDK for your language to a project, and you know which optional pieces (cloud transports, outbox, tooling) are separate installs.

::: warning Alpha
Every SDK is at `0.1.0-alpha.3` (Python `0.1.0a3`) on NuGet, PyPI, npm and as Go module tags. Every published version is a pre-release,
so the commands below ask for one explicitly: a plain `pip install polytransit` finds nothing, and `npm install polytransit` installs the older
`latest` tag (`0.1.0-alpha.2`). Installing from the public feeds is not part of the release checks
([releasing](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/releasing.md#not-verified-here)). If a command does not find a
package, install from a clone of the repository as shown under each language.
:::

::: code-group

```bash [.NET]
dotnet add package PolyTransit.Client --prerelease
dotnet add package PolyTransit.RabbitMQ --prerelease
```

```bash [Python]
pip install --pre polytransit
```

```bash [TypeScript]
npm install polytransit@next
```

```bash [Go]
go get github.com/tomlazelle/PolyTransitProject/go@v0.1.0-alpha.3
```

:::

## What you also need to run

An SDK package is only one half. PolyTransit needs these running next to your services:

| Component | Required? | Why |
| --- | --- | --- |
| A broker (RabbitMQ, or Azure Service Bus or AWS SNS/SQS on the transports that support them) | Yes | it carries the messages |
| The **Contract Registry** (a service, not a package) | Yes, for validated contracts (the default) | each service fetches its contracts from it once at startup and validates locally; with no registry reachable, startup fails |
| The **scheduling gateway** (a service, not a package) | Only to schedule messages from Python, TypeScript or Go, or from .NET through `PolyTransit.Scheduling.Gateway` | the scheduling engine and its workers; run it with `docker compose --profile gateway up -d --build --wait` ([Scheduling](/guide/scheduling)) |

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
| `PolyTransit.Scheduling.Gateway` | client for the scheduling gateway (`AddGatewayScheduling`), the way every SDK schedules through it |
| `PolyTransit.Scheduling.BodyStore.Aws`, `.Azure`, `.FileSystem` | scheduled message body storage |
| `PolyTransit.Admin` | dotnet tool `polytransit-admin` |
| `PolyTransit.ContractCli` | dotnet tool `polytransit-contracts` |

Add `--prerelease` to every `dotnet add package` command while only pre-releases are published. To build from source: `cd dotnet && dotnet build` (and `dotnet pack -c Release -o artifacts` for local packages).

## Python

The base install covers RabbitMQ. Extras add optional pieces:

```bash
pip install --pre "polytransit[postgres]"   # outbox and inbox (asyncpg)
pip install --pre "polytransit[azure]"      # Azure Service Bus transport
pip install --pre "polytransit[aws]"        # AWS SNS/SQS transport
pip install --pre "polytransit[otel]"       # OpenTelemetry spans
```

From a clone: `pip install -e python`. The package also installs the `polytransit-admin` command.

## TypeScript

`polytransit` is an ES module. Optional features are subpath exports with optional peer dependencies, so install the peer only when you import the subpath:

| Import | Install the peer |
| --- | --- |
| `polytransit/admin` (and the `polytransit-admin` command) | none |
| `polytransit/outbox`, `polytransit/inbox` | `pg` |
| `polytransit/azure-servicebus` | `@azure/service-bus`, `@azure/identity` |
| `polytransit/aws-sns-sqs` | `@aws-sdk/client-sns`, `@aws-sdk/client-sqs`, `@aws-sdk/client-sts` |
| tracing | `@opentelemetry/api` |

The outbox and the inbox are also exported from `polytransit` itself, and the guides import them from there; the subpath only matters for which peer you install. Use `npm install polytransit@next` until a version is tagged `latest`. From a clone: `cd typescript && npm ci && npm run build`. The package ships the `polytransit-admin` command.

## Go

```bash
go get github.com/tomlazelle/PolyTransitProject/go@v0.1.0-alpha.3
```

The core module lists no cloud SDK. The Azure Service Bus and AWS SNS/SQS adapters are **separate Go modules**,
`github.com/tomlazelle/PolyTransitProject/go/azureservicebus` and `.../go/awssnssqs`, so the cloud SDKs stay out of your build unless you
import them. A release tags the core and both adapters with the same version, so you install an adapter at the version of the core:

```bash
go get github.com/tomlazelle/PolyTransitProject/go/azureservicebus@v0.1.0-alpha.3
go get github.com/tomlazelle/PolyTransitProject/go/awssnssqs@v0.1.0-alpha.3
```

The tags `go/v0.1.0-alpha.1` to `-alpha.3`, `go/azureservicebus/v...` and `go/awssnssqs/v...` exist. Inside the repository the adapters use a `replace` directive to `../`; a release commit does not, so your build resolves the published core.

Optional pieces, none of which add a dependency to the core module:

- **Inbox and outbox.** They use `database/sql` and bring no driver: import your own PostgreSQL driver ([outbox](/guide/outbox), [idempotency](/guide/idempotency)).
- **Failed-message command.** `go install github.com/tomlazelle/PolyTransitProject/go/cmd/polytransit-admin@v0.1.0-alpha.3` (RabbitMQ; the cloud admins are libraries in the adapter modules).
- **Models from contracts.** `polytransit-contracts` is the .NET tool listed above; it can generate Go models.
- **OpenTelemetry.** The API is already a dependency of the core module, so there is nothing extra to install.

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
