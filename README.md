<p align="center"><img src="website/public/logo.png" alt="PolyTransitProject: contract first messaging" width="480"></p>

# PolyTransit: a contract-governed, language-neutral messaging framework

[Apache-2.0](LICENSE)

A messaging framework with the developer experience of MassTransit, but whose **contracts and wire protocol are
language-neutral from day one**. This repository holds the wire protocol, a shared conformance suite, and SDKs for **.NET**
(the reference implementation), **Python**, **TypeScript** and **Go**. All four speak RabbitMQ; the .NET SDK also runs over **Azure Service Bus** and
**AWS SNS/SQS** (Python, TypeScript and Go ship optional cloud adapters for some of this, in their own packages or modules; see the [feature matrix](docs/feature-matrix.md)). Any other language can interoperate by
following [docs/protocol.md](docs/protocol.md) and passing [`conformance/`](conformance/README.md).

```text
Contract Registry ──(contracts fetched once, at startup)──┐
       ▲                                                  ▼
       │ canonical JSON Schema            Producer ──validate locally──▶ RabbitMQ ──▶ Consumer ──validate locally──▶ handler
       │ (contracts/ folder)               (publish)    fanout exchange   queue per app   (invalid ──▶ <queue>._invalid)
```

Core ideas: JSON Schema is the source of truth (C# types *implement* contracts); validation is always local (no registry
call per message); invalid messages are never published and never reach handlers; nothing .NET-specific is on the wire.

## Documentation

There are two documentation sets. The **[developer documentation](https://tomlazelle.github.io/PolyTransitProject/)** (`website/`, published with GitHub Pages) is for people who use PolyTransit: concepts, task-based guides with .NET, Python, TypeScript and Go examples, transports, operations and tooling. The documents in [`docs/`](docs) are the **implementation documentation**: the wire protocol, delivery semantics, per-transport mappings, ADRs and conformance. Build the site locally with `cd website && npm ci && npm run dev`.

## Quickstart: define, publish, consume

Short, copy-pasteable examples of defining a message, publishing it and consuming it, in each language (the same contract,
so they interoperate):

The [quickstart](https://tomlazelle.github.io/PolyTransitProject/getting-started/quickstart) shows the same three steps in a tab per language: a C# record with `AddPublisher<T>()` and `IMessageConsumer<T>`; `Messaging(...)`, `publishes(...)` and `consumes(...)` in Python and TypeScript; `polytransit.New(...)`, `Publishes`, `Consumes` and `Start(ctx)` in Go. The [local environment](https://tomlazelle.github.io/PolyTransitProject/getting-started/local-environment) page covers the contract file and a local broker; or jump to the Compose demo below.

The quickstart uses RabbitMQ. In .NET, choosing another broker is one line in the same registration (each is its own package; nothing you do not use is pulled in):

```csharp
options.UseRabbitMq();                          // PolyTransit.RabbitMQ
options.UseAzureServiceBus(o => o.ConnectionString = "...");   // PolyTransit.AzureServiceBus
options.UseAwsSnsSqs();                         // PolyTransit.AwsSnsSqs (AWS SDK credential chain)
```

What each transport supports (events, commands, request/response, provisioning modes, limits): [docs/transports.md](docs/transports.md), [Azure Service Bus](docs/azure-service-bus.md), [AWS SNS/SQS](docs/aws-sns-sqs.md).

## Run it

Prerequisite: Docker.

```bash
docker compose up --build
```

| Service | URL |
| --- | --- |
| RabbitMQ management | http://localhost:15672 (guest / guest) |
| Contract Registry | http://localhost:5050/contracts |
| Sample Producer | http://localhost:5051 (`POST /orders`, `GET /health/ready`) |

```bash
# publish a valid order: 202, then watch the consumer receive it
curl -H 'content-type: application/json' -d '{"total":125.50}' http://localhost:5051/orders
docker compose logs -f sample-consumer

# an invalid one is rejected locally by the contract (total >= 0) and never reaches RabbitMQ: 422
curl -H 'content-type: application/json' -d '{"total":-5}' http://localhost:5051/orders
```

The registry also serves an optional contract catalog at <http://localhost:5050/catalog/> ([Contract Catalog (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Catalog)): search contracts, read schemas, copy examples, see what changed between versions.

**A message can only be validated against a registered contract**, so register it first. Pub/sub without a contract is allowed only as an
explicit, per-contract opt-in (.NET `AllowUnvalidated<T>()`, Python `validate=False`, TypeScript `{ validate: false }`, Go
`polytransit.Unvalidated()`): nothing is fetched or validated, the registry URL becomes optional, and a warning is logged at startup.

For local development, the canonical schemas in [`contracts/`](contracts) are seeded into the registry at startup (idempotent;
changing an already-registered version fails loudly). That is a bootstrap, not the production path: contracts are schema files that
are reviewed in a pull request, registered by CI with a namespace-scoped credential, verified, and only then deployed against.
Services only ever read the registry. See [Contract Lifecycle](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Lifecycle).

To see invalid-message handling, publish garbage straight to the exchange from the RabbitMQ UI
(exchange `message.orders.order-submitted`) and inspect queue `sample-consumer.orders.order-submitted._invalid`: the
original body and headers are preserved with `x-invalid-*` headers explaining why.

### Try the coffee shop

A fuller example: order a drink and watch it flow through five services in four languages (.NET order and pickup,
Python payment, TypeScript barista, Go loyalty), over seven contracts, with a declined-payment branch and contract rejection at the edge.

```bash
docker compose --profile coffee up -d --build --wait

curl -s -X POST localhost:5060/orders -H 'content-type: application/json' -d '{
  "customerName": "Ada", "paymentToken": "tok_visa",
  "items": [{"drink":"latte","size":"grande","milk":"oat","extraShots":1}] }'

curl -s localhost:5060/orders/<orderId>        # status, per-drink state and the event timeline
python3 samples/coffee-shop/smoke.py            # end-to-end check (CI runs it too)
docker compose --profile coffee down
```

Details, the architecture diagram and things to try: [`samples/coffee-shop/README.md`](samples/coffee-shop/README.md).

## Develop

Requires the .NET 10 SDK. The integration tests start a real RabbitMQ with Testcontainers, so Docker must be running.

```bash
cd dotnet
dotnet build
dotnet test                                  # everything
dotnet test tests/PolyTransit.Client.Tests   # fast, no Docker needed
dotnet pack -c Release -o artifacts          # all the NuGet packages
```

The target framework, version and shared package metadata are set in one place, [`dotnet/Directory.Build.props`](dotnet/Directory.Build.props). What a release ships and how packages are verified before it: [docs/releasing.md](docs/releasing.md).

## Language SDKs

| SDK | Path | Install / use | Status |
| --- | --- | --- | --- |
| .NET (reference) | [`dotnet/`](dotnet) | 19 NuGet packages (`PolyTransit.*`), see the .NET projects below | alpha |
| Python 3.11+ | [`python/`](python/README.md) | `pip install -e python` (aio-pika, jsonschema) | alpha |
| TypeScript / Node 20+ | [`typescript/`](typescript/README.md) | `npm ci && npm run build` in `typescript/` (amqplib, ajv) | alpha |
| Go 1.26+ | [`go/`](go/README.md) | `go get github.com/tomlazelle/PolyTransitProject/go` (amqp091-go, jsonschema) | alpha |

All four pass the same conformance suite and are tested against each other ([ADR 006](docs/adr/006-fourth-language-go.md) for Go). They are **not** at feature parity.

The [SDK feature matrix](docs/feature-matrix.md) lists every SDK × transport × feature combination, limitations, source/test references and separate real-cloud evidence.
Its [JSON source](docs/feature-matrix.json) is validated in CI and generates the documentation, so capability claims have one maintained inventory.
All four SDKs have pluggable transport abstractions and RabbitMQ adapters; Azure Service Bus and AWS SNS/SQS adapters are .NET-only except that Go has an optional Azure Service Bus **events and commands** adapter ([guide](docs/azure-service-bus-go.md)) and an optional AWS SNS/SQS **events and commands** adapter ([guide](docs/aws-sns-sqs-go.md)), each in its own module, and TypeScript has an optional Azure Service Bus **events and commands** adapter ([guide](docs/azure-service-bus-typescript.md)) and an optional AWS SNS/SQS **events and commands** adapter ([guide](docs/aws-sns-sqs-typescript.md)) and Python has an optional Azure Service Bus **events and commands** adapter ([guide](docs/azure-service-bus-python.md)) and an optional AWS SNS/SQS **events and commands** adapter ([guide](docs/aws-sns-sqs-python.md)), and transactional PostgreSQL outboxes exist in all four SDKs (.NET also has SQL Server, MongoDB and RavenDB).
Python, TypeScript and Go scheduling uses the HTTP gateway, whose shipped host selects RabbitMQ. Contract model generation uses the shared .NET CLI.

Parity work is tracked in the [open issues](https://github.com/tomlazelle/PolyTransitProject/issues).

### Cross-language interop

[`interop/run.py`](interop/run.py) runs a 4 x 4 matrix against the Compose stack: the .NET sample and the Python, TypeScript and Go SDKs
each publish both sample contracts, and each consumes what all four published, checking the message and its
`source`; commands and request/response are checked the same way. CI runs it on every push. Releases (NuGet, PyPI, npm, and a tag for the Go module) go through [`release.yml`](.github/workflows/release.yml),
which uses OIDC trusted publishing behind a protected `release` environment and only runs when a GitHub Release is published.

## Delivery semantics

Publishing is at-least-once and never exactly-once: success means the broker confirmed the message, an unknown outcome is
reported distinctly (a retry may duplicate), and unroutable messages are an opt-in error. The full table, per SDK, with
retry and deduplication guidance: [`docs/delivery-semantics.md`](docs/delivery-semantics.md).

## Programming model

```csharp
// 1. A C# type implements a canonical contract. The attribute is SDK metadata and never goes on the wire.
[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);

// 2. Declare what this app publishes and consumes. That determines which contracts are loaded at startup.
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();
    options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
});

// 3. Publish
await publisher.PublishAsync(new OrderSubmitted(Guid.NewGuid(), 125.50m, DateTimeOffset.UtcNow));

// 4. Consume (a new DI scope per message; only validated messages arrive)
public sealed class OrderSubmittedConsumer : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct) { /* ... */ }
}

// 5. Readiness (optional)
builder.Services.AddHealthChecks().AddMessaging();
app.MapHealthChecks("/health/ready");
```

`Enumeration` (smart-enum base class) values are supported in messages and serialize as their display name.

### Configuration

Standard .NET configuration; environment variables override (`Messaging__RabbitMq__Password=…`).

```json
{ "Messaging": {
    "ApplicationName": "sample-producer",
    "ContractRegistry": { "BaseUrl": "http://contract-registry:8080" },
    "RabbitMq": { "Host": "rabbitmq", "Port": 5672, "VirtualHost": "/", "UserName": "guest", "Password": "guest" } } }
```

A secured registry also needs `"ContractRegistry": { "Token": "…" }` or a token provider ([docs/registry-security.md](docs/registry-security.md)).

Behaviour options (all also settable from configuration):

| Option | Default | Meaning |
| --- | --- | --- |
| `OnConsumerFailure` | `Retry` | `Retry` parks a failed message in a wait queue, then redelivers it with `x-retry-count`, up to `MaxConsumerAttempts`, then moves it to `<queue>._error`; `Discard` drops it |
| `MaxConsumerAttempts` | `5` | Total delivery attempts before the error queue |
| `RetryInitialDelay` / `RetryMaxDelay` | `1s` / `1m` | Delay before the first retry and its cap. The wait happens in broker queues `<queue>._retry.<ms>` ([ADR 001](docs/adr/001-delayed-retry-topology.md)); `0` retries immediately |
| `RetryBackoffFactor` / `RetryJitter` | `2.0` / `true` | Growth per retry; jitter waits the delay or half of it |
| `StartupRetryTimeout` | `0` (fail fast) | Window in which an unreachable registry or broker is retried at startup |
| `RabbitMq:ConsumerConcurrency` | `1` | Messages handled in parallel per queue (at least 1, at most the prefetch) |
| `RabbitMq:QueueType` | `classic` | `classic` or `quorum` for the consumer, invalid and error queues; per-contract overrides; never alters an existing queue ([topology.md](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology)) |
| `RabbitMq:PrefetchCount` | `16` | Unacknowledged deliveries per consumer |
| `RabbitMq:NetworkRecoveryInterval` | `5s` | Delay between automatic reconnect attempts |
| `RabbitMq:ShutdownTimeout` | `30s` | How long stop waits for in-flight handlers |

Startup retry uses [Polly](https://github.com/App-vNext/Polly) (`Polly.Extensions`). Register your own pipeline named
`polytransit-startup` (`MessagingResilience.StartupPipelineKey`) to replace the default exponential backoff with jitter.
Microsoft.Extensions.Resilience was evaluated and not used: it only adds telemetry enrichment on top of Polly.

### Startup and readiness

`MessagingHostedService` starts the singleton `MessagingRuntime`: fetch contracts, compile validators, populate the
cache, connect, declare topology, start consumers, then `Ready`. **Startup fails** with a message naming the specific
contract or dependency if the registry is unreachable, a contract is missing/malformed/invalid, a type lacks contract
metadata, registrations conflict, or RabbitMQ cannot be reached. States: `NotStarted, Starting, Ready, Faulted,
Stopping, Stopped`. The health check is healthy only in `Ready`.

## Layout

One repository, one language-neutral core, one folder per language SDK. `contracts/` and `docs/` are shared by all SDKs;
`dotnet/` is the reference implementation, with `python/`, `typescript/` and `go/` beside it.

| Path | Purpose |
| --- | --- |
| `contracts/` | Canonical JSON Schemas (`<domain>/<name>/<version>.json`), the source of truth for every language |
| [Quickstart (site)](https://tomlazelle.github.io/PolyTransitProject/getting-started/quickstart) | Short define / publish / consume examples for .NET, Python, TypeScript and Go |
| `docs/protocol.md` | The language-neutral wire protocol |
| [Code Generation (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Code-Generation) | Generating C#, Python, TypeScript and Go model types from the contracts: supported constructs, refusals, determinism |
| [Contract Lifecycle (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Lifecycle) | Schema-first registration: author, review, CI publication, verify, deploy; the registration API's responses; credentials and namespaces; seeding vs publishing |
| [Contract Catalog (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Catalog) | The optional contract catalog page in the registry: browse, search, examples, version changes; security model |
| `docs/compatibility.md` | Compatibility modes, the check API and enforcement in the registry |
| [Contract Notifications (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Notifications) | Registry announcements of new contract versions and how instances subscribe |
| `docs/commands.md` | Point-to-point commands to a named endpoint: addressing, `send` vs `publish`, competing workers, missing endpoints |
| `docs/request-response.md` | Request/response: typed answers over commands, timeouts, failures, reply addresses |
| [Topology (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology) | Queue-type policies (classic/quorum), prefetch and concurrency validation, safe handling of existing queues |
| [Benchmarks (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Benchmarks) | The benchmark harness: what it measures, how to run it, how to read a report (and why it is not a capacity claim) |
| [Scheduling (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Scheduling) | Scheduling an event or command for a UTC instant (.NET, [ADR 008](docs/adr/008-scheduling-abstraction.md)): API, outcomes, races, at-least-once; native PostgreSQL scheduler ([ADR 009](docs/adr/009-native-postgres-scheduler.md)), Hangfire provider ([ADR 010](docs/adr/010-hangfire-scheduling-provider.md)) Quartz.NET provider ([ADR 011](docs/adr/011-quartz-scheduling-provider.md)) and the HTTP scheduling gateway for other languages ([ADR 012](docs/adr/012-scheduling-gateway.md), [guide](docs/scheduling-gateway.md)); large message bodies in a body store ([ADR 013](docs/adr/013-scheduled-body-storage.md), [guide](docs/scheduling-body-storage.md)) |
| `docs/outbox.md` | Transactional outbox (.NET, PostgreSQL): messages stored with your business change, dispatched with retries and leases |
| `docs/outbox-python.md` | Transactional outbox for Python (PostgreSQL): enqueue in your asyncpg transaction, scoped dispatcher with leases, retries and poison |
| `docs/outbox-go.md` | Transactional outbox for Go (PostgreSQL): enqueue in your `database/sql` (or pgx) transaction, the same table and stored functions, scoped dispatcher |
| `docs/outbox-typescript.md` | Transactional outbox for TypeScript (PostgreSQL): enqueue in your `pg` transaction, the same table and stored functions, scoped dispatcher |
| [Observability (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Observability) | Correlation, causation and OpenTelemetry tracing across SDKs: wire headers, spans, attributes, what is never recorded |
| [Contract Refresh (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Refresh) | Loading new contract versions into a running service safely: rules, triggers, outcomes, metrics |
| `docs/registry-security.md` | Registry authentication (JWT), scopes, namespaces, TLS and rotation guidance |
| [Contract CI (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-CI) | `polytransit-contracts`: lint, validate, diff, compatibility, publish and generate in CI, with a GitHub Actions example |
| `docs/idempotency.md` | Optional duplicate suppression (inbox) with PostgreSQL |
| [Operations (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Operations) | Inspecting and replaying failed messages (`polytransit-admin`) |
| `conformance/` | Language-neutral test vectors every SDK must pass |
| `interop/` | Cross-language matrix (every SDK publishes, every SDK consumes) |
| `dotnet/`, `python/`, `typescript/`, `go/` | The SDKs (.NET projects listed below) |
| `samples/coffee-shop/` | Multi-language worked example: payment (Python), barista (TypeScript) and loyalty (Go) services, README, smoke test |
| `docker-compose.yml`, `Dockerfile` | Local environment: RabbitMQ, registry, the basic sample and (profile `coffee`) the coffee shop |

.NET projects:

| Path | Purpose |
| --- | --- |
| `dotnet/src/PolyTransit.Abstractions` | Contracts, envelope, interfaces (including the neutral transport contract). No broker SDK, no HTTP |
| `dotnet/src/PolyTransit.Client` | Runtime, cache, JSON Schema validator, publish/consume pipelines, DI/hosting, health |
| `dotnet/src/PolyTransit.RabbitMQ` | Transport: topology naming, confirmed publishing, consuming, invalid queue, `FailedMessageAdmin` |
| `dotnet/src/PolyTransit.AzureServiceBus` | Transport: topics and subscriptions for events, queues for commands ([guide](docs/azure-service-bus.md)) |
| `dotnet/src/PolyTransit.AwsSnsSqs` | Transport: SNS topics and SQS Standard queues for events and commands ([guide](docs/aws-sns-sqs.md)) |
| `dotnet/src/PolyTransit.Outbox.Postgres`, `.SqlServer`, `.MongoDb`, `.RavenDb` | Transactional outbox storage providers ([docs/outbox.md](docs/outbox.md)) |
| `dotnet/src/PolyTransit.Inbox.Postgres` | Consumer inbox (idempotency) storage ([docs/idempotency.md](docs/idempotency.md)) |
| `dotnet/src/PolyTransit.Scheduling.*` | Scheduling providers (PostgreSQL, Hangfire, Quartz) and body stores (file system, Azure, AWS) |
| `dotnet/src/PolyTransit.SchedulingGateway` | The HTTP scheduling gateway for other languages (a service, not a package) |
| `dotnet/src/PolyTransit.Admin` | `polytransit-admin`: inspect and replay failed messages (RabbitMQ) |
| `dotnet/src/PolyTransit.ContractRegistry.Client` | HTTP client used at startup |
| `dotnet/src/PolyTransit.ContractCli` | `polytransit-contracts` CI tool for contract files |
| `dotnet/src/PolyTransit.ContractRegistry.Api` | Registry service (not a package): register/get/list, immutability, hashing, SQLite, seeding, catalog |
| `dotnet/samples/` | `Sample.*` (basic producer and consumer) and `Coffee.*` (contracts, order service, pickup service) |

## Testing

* **Unit:** identity, metadata, serialization, validator, cache, runtime startup/failure, publish and receive pipelines,
  topology naming, health, logging hygiene (payloads are never logged).
* **Registry:** register/retrieve/404/409, invalid schema, idempotent re-post, deterministic hash, SQLite, seeding.
* **Architecture:** assembly dependency rules; no RabbitMQ types in any public API; no CLR type info in wire models.
* **Integration (real RabbitMQ):** valid end to end; invalid producer payload never published; malformed, invalid,
  unknown-version and wrong-protocol inbound messages never reach the handler and land in the invalid queue with body
  and headers preserved; poison messages do not block later ones; independent subscribers each receive a copy;
  bounded retry then error queue / discard on consumer failure; broker outage and connection kill recovery; graceful shutdown; startup waits for a late broker; concurrency; two contracts side by side; missing contract / registry down / RabbitMQ down all fail startup.
* **Conformance:** [`conformance/`](conformance/README.md) holds language-neutral vectors (38 consumer-pipeline cases and contract payload cases) that every SDK must pass; the .NET, Python, TypeScript and Go suites all run them.
* **Python and TypeScript SDKs:** conformance, integration against a real broker (round trip, wire format, retry then error
  queue, invalid queue, startup failure, graceful stop, broker restart) and .NET producer to each SDK's consumer.
* **Interop matrix:** [`interop/run.py`](interop/run.py), 4 producers x 4 consumers x 2 contracts, plus commands and request/response.
* **Coffee shop:** [`samples/coffee-shop/smoke.py`](samples/coffee-shop/smoke.py), the full order flow across the services,
  a declined payment, and contract rejection.
* **Wire interoperability (section 43):** a message hand-written like a foreign producer is consumed; a framework
  message is verified using only raw JSON and the schema file, with an exact header whitelist and a scan for any .NET
  identity (found and fixed a leaked `x-dotnet-pub-seq-no` header this way).
* **Transports:** one shared conformance suite (28 scenarios) runs against RabbitMQ, the Azure Service Bus emulator and LocalStack; outbox storage providers pass their own conformance suite ([docs/transport-conformance.md](docs/transport-conformance.md)).

## Decisions worth knowing

* **Target is .NET 10** (the installed runtime), not the 9 in the original spec.
* **Registering identical content again returns 200**, not 409 (so seeding can re-run); different content is 409.
* **Seed schema differs slightly from the spec example:** it adds `"minimum": 0` to the spec's example so the sample has an easy validation failure.
* **`format` is asserted** (`uuid`, `date-time`), not just annotated.
* Each validator uses a private JSON Schema registry because the library's global one rejects recompiling a schema with the same `$id`.
* The library's own publisher-confirm tracking is disabled because it adds a .NET-specific header; confirms are correlated by hand.

## Current limitations

* **Cloud transports are mostly .NET-only.** Go speaks RabbitMQ, plus an optional Azure Service Bus adapter for events and commands ([guide](docs/azure-service-bus-go.md)) and an AWS SNS/SQS adapter for events and commands ([guide](docs/aws-sns-sqs-go.md)), each in its own module, released with the core under the same version (no release has been cut yet); TypeScript also has an optional Azure Service Bus adapter for events and commands (`npm install @azure/service-bus`, [guide](docs/azure-service-bus-typescript.md)) and an AWS SNS/SQS adapter for events and commands (`npm install @aws-sdk/client-sns @aws-sdk/client-sqs @aws-sdk/client-sts`, [guide](docs/aws-sns-sqs-typescript.md)); Python also has an optional Azure Service Bus adapter for events and commands (`pip install "polytransit[azure]"`, [guide](docs/azure-service-bus-python.md)) and an AWS SNS/SQS adapter for events and commands (`pip install "polytransit[aws]"`, [guide](docs/aws-sns-sqs-python.md)). In .NET, Azure Service Bus and AWS SNS/SQS support events and commands; request/response, native scheduling and FIFO are refused explicitly ([transport capabilities](docs/transports.md)), never emulated.
* **Cloud adapters are emulator-verified and smoke-tested live.** They pass the shared conformance suite against the Azure Service Bus emulator and LocalStack, and the opt-in live-cloud smoke tests passed against a real Azure Service Bus namespace and a real AWS account for all four SDKs (events, commands, retry, poison/redrive, the inbox and the outbox; [docs/live-cloud.md](docs/live-cloud.md)). Only the paused-broker scenarios remain emulator-only.
* **Replay tooling is RabbitMQ-only.** Azure and AWS parked messages are replayed with documented operator recipes ([message identity and replay](docs/transports.md#message-identity-and-replay)).
* **The outbox is PostgreSQL only.** Python, TypeScript and Go support it on RabbitMQ, sharing the .NET outbox table and stored functions, separated by scope ([Python](docs/outbox-python.md), [TypeScript](docs/outbox-typescript.md), [Go](docs/outbox-go.md)); only .NET also has SQL Server, MongoDB and RavenDB stores (see the [feature matrix](docs/feature-matrix.md)).
* **At-least-once, never exactly-once.** A poison message that always throws ends in the error or parking queue and must be inspected or replayed by an operator; consumers deduplicate on the message id.
* SQLite is the registry's single-node persistence. The sample throughput in the test suite (about 9,900 msg/s on a laptop, 500 confirmed publishes) is not a benchmark.
* Not planned: sagas, SDKs for further languages beyond the four. See [docs/ROADMAP.md](docs/ROADMAP.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md) and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).
