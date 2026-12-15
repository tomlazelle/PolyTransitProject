# Implementation documentation

After this page you can find the right implementation document: the wire protocol, an architecture decision, a transport mapping or the conformance rules.

PolyTransit has two documentation sets. **This site** is for people who use PolyTransit: task-first guides with code in all four languages.
The **`docs/` folder** in the repository is the implementation set. It is reviewed together with the code and the conformance vectors, so it
is the source of truth when the two disagree. Everything below is on GitHub.

## Protocol and semantics

| Document | What it covers |
| --- | --- |
| [Wire protocol](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/protocol.md) | envelope, headers, topology names and the producer and consumer obligations |
| [Delivery semantics](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/delivery-semantics.md) | publish outcomes, retries, and what is at-least-once |
| [Commands](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/commands.md) | point-to-point sends to a named endpoint |
| [Request/response](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/request-response.md) | correlation, reply queues and timeouts |
| [Idempotency](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/idempotency.md) | the optional inbox for deduplicating consumers |
| [Compatibility](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/compatibility.md) | the rules that decide whether a new contract version is compatible |
| [Observability](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/observability.md) | correlation, causation and trace propagation |

## Contracts and registry

| Document | What it covers |
| --- | --- |
| [Contract CI](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/contract-ci.md) | the `polytransit-contracts` CLI in a pipeline |
| [Contract refresh](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/contract-refresh.md) | atomic runtime contract refresh |
| [Contract notifications](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/contract-notifications.md) | change announcements on the broker |
| [Code generation](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/codegen.md) | generating models from contracts |
| [Contract catalog](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/catalog.md) | the registry's browsable catalog page |
| [Registry with Docker](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-docker.md) | running the registry image |
| [Registry security](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/registry-security.md) | authentication modes and namespaces |

## Transports

| Document | What it covers |
| --- | --- |
| [Transports](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/transports.md) | the neutral transport contract, capabilities and settlement |
| [Topology](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/topology.md) | RabbitMQ queue type policies |
| Azure Service Bus: [.NET](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus.md), [Python](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus-python.md), [TypeScript](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus-typescript.md), [Go](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/azure-service-bus-go.md) | entity names, provisioning, reliability |
| AWS SNS/SQS: [.NET](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs.md), [Python](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs-python.md), [TypeScript](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs-typescript.md), [Go](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/aws-sns-sqs-go.md) | queue and topic names, provisioning, reliability |
| [Transport conformance](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/transport-conformance.md) | the shared transport test suite |
| [Live cloud tests](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/live-cloud.md) | opt-in tests against real accounts and their evidence rules |

## Reliability

| Document | What it covers |
| --- | --- |
| [Outbox (.NET)](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox.md) | PostgreSQL, SQL Server, MongoDB and RavenDB outbox stores |
| Outbox: [Python](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-python.md), [TypeScript](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-typescript.md), [Go](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-go.md) | the PostgreSQL outbox in each SDK |
| [Outbox provider conformance](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-provider-conformance.md) | the storage-provider test suite |
| [Scheduling gateway](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-gateway.md) | HTTP scheduling for non-.NET SDKs |
| [Scheduled body storage](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/scheduling-body-storage.md) | where scheduled message bodies live |

## Operating and releasing

| Document | What it covers |
| --- | --- |
| [Operations](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/operations.md) | inspecting and replaying failed messages |
| [Benchmarks](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/benchmarks.md) | how throughput is measured |
| [Releasing](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/releasing.md) | what a release ships and how packages are verified |
| [Feature matrix](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/feature-matrix.md) | every SDK by transport by feature, with evidence (see also [the site version](/reference/feature-matrix)) |
| [Roadmap](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/ROADMAP.md) | the order of the backlog |

## Architecture decision records

| ADR | Decision |
| --- | --- |
| [001](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/001-delayed-retry-topology.md) | delayed consumer retry through broker wait queues |
| [002](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/002-command-routing.md) | point-to-point commands to a named endpoint |
| [003](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/003-request-response.md) | request/response with correlation and timeout |
| [004](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/004-transactional-outbox.md) | transactional outbox (.NET, PostgreSQL) |
| [005](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/005-queue-policies.md) | queue-type policies |
| [006](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/006-fourth-language-go.md) | the fourth SDK is Go |
| [007](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/007-schema-first-contract-lifecycle.md) | schema-first contract registration and publication |
| [008](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/008-scheduling-abstraction.md) | scheduling abstraction |
| [009](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/009-native-postgres-scheduler.md) | native PostgreSQL scheduler |
| [010](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/010-hangfire-scheduling-provider.md) | Hangfire scheduling provider |
| [011](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/011-quartz-scheduling-provider.md) | Quartz.NET scheduling provider |
| [012](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/012-scheduling-gateway.md) | scheduling gateway (HTTP/JSON) |
| [013](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/013-scheduled-body-storage.md) | configurable storage for scheduled message bodies |
| [014](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/014-outbox-storage-providers.md) | standalone outbox with pluggable storage |
| [015](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/015-transport-providers.md) | provider-neutral transport contract and capabilities |
| [016](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/016-azure-service-bus-events.md) | Azure Service Bus event transport |
| [017](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/017-aws-sns-sqs-events.md) | AWS SNS/SQS event transport |
| [018](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/adr/018-outbox-stored-functions.md) | PostgreSQL outbox operations as versioned stored functions |

## Conformance suite and other resources

- [Conformance suite](https://github.com/tomlazelle/PolyTransitProject/blob/main/conformance/README.md): language-neutral test vectors every SDK passes. Another language can interoperate by following the protocol and passing it.
- [Wiki](https://github.com/tomlazelle/PolyTransitProject/wiki): the earlier how-to guides, now superseded by this site.
- [README](https://github.com/tomlazelle/PolyTransitProject/blob/main/README.md), [CHANGELOG](https://github.com/tomlazelle/PolyTransitProject/blob/main/CHANGELOG.md) and [Roadmap](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/ROADMAP.md).

## Next

- [Feature matrix](/reference/feature-matrix)
- [Changelog](/reference/changelog)
- [What is PolyTransit?](/introduction/what-is-polytransit)
