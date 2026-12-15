# Installation

After this page you can add the PolyTransit SDK for your language to a project, and you know which optional pieces (cloud transports, outbox, tooling) are separate installs.

::: warning Alpha
Every SDK is at `0.1.0-alpha.1` (Python `0.1.0a1`). The release workflow publishes NuGet, PyPI and npm packages and tags the Go module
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
