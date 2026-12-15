# Roadmap

The backlog lives in [GitHub issues](https://github.com/tomlazelle/PolyTransitProject/issues), grouped into four milestones.
This page records the **order** and why. Each story ships as: protocol and docs (and conformance vectors if the wire changes)
first, then .NET, Python and TypeScript (Go from PT-405), then a cross-language test. PT-303 is .NET-only.

## Order

| # | Story | Issue | Size | Milestone |
| --- | --- | --- | --- | --- |
| done | PT-104 Publisher reliability and delivery semantics | [#12](https://github.com/tomlazelle/PolyTransitProject/issues/12) | M | Phase 1 |
| 1 | PT-101 Delayed consumer retry | [#13](https://github.com/tomlazelle/PolyTransitProject/issues/13) | L | Phase 1 |
| 2 | PT-102 Error-queue inspection and replay | [#14](https://github.com/tomlazelle/PolyTransitProject/issues/14) | M | Phase 1 |
| 3 | PT-103 Consumer idempotency | [#15](https://github.com/tomlazelle/PolyTransitProject/issues/15) | L | Phase 1 |
| 4 | PT-201 Contract compatibility validation | [#16](https://github.com/tomlazelle/PolyTransitProject/issues/16) | L | Phase 2 |
| 5 | PT-205 Contract CLI and CI integration | [#20](https://github.com/tomlazelle/PolyTransitProject/issues/20) | M | Phase 2 |
| 6 | PT-204 Registry security and tenancy | [#19](https://github.com/tomlazelle/PolyTransitProject/issues/19) | L | Phase 2 |
| 7 | PT-202 Contract-change notification | [#17](https://github.com/tomlazelle/PolyTransitProject/issues/17) | M | Phase 2 |
| 8 | PT-203 Atomic runtime contract refresh | [#18](https://github.com/tomlazelle/PolyTransitProject/issues/18) | L | Phase 2 |
| 9 | PT-304 Correlation and OpenTelemetry | [#24](https://github.com/tomlazelle/PolyTransitProject/issues/24) | M | Phase 3 |
| 10 | PT-301 Send command to a named endpoint | [#21](https://github.com/tomlazelle/PolyTransitProject/issues/21) | M | Phase 3 |
| 11 | PT-302 Request/response | [#22](https://github.com/tomlazelle/PolyTransitProject/issues/22) | L | Phase 3 |
| 12 | PT-303 Transactional outbox (.NET) | [#23](https://github.com/tomlazelle/PolyTransitProject/issues/23) | XL | Phase 3 |
| 13 | PT-401 Topology policies and quorum queues | [#25](https://github.com/tomlazelle/PolyTransitProject/issues/25) | M | Phase 4 |
| 14 | PT-402 Benchmark harness | [#26](https://github.com/tomlazelle/PolyTransitProject/issues/26) | M | Phase 4 |
| 15 | PT-403 Contract catalog UI | [#27](https://github.com/tomlazelle/PolyTransitProject/issues/27) | M | Phase 4 |
| 16 | PT-404 Code generation | [#28](https://github.com/tomlazelle/PolyTransitProject/issues/28) | L | Phase 4 |
| 17 | PT-405 Fourth-language SDK | [#29](https://github.com/tomlazelle/PolyTransitProject/issues/29) | XL | Phase 4 |

## Why this order

* **Protocol-affecting work before the fourth language.** PT-101, PT-304, PT-301, PT-302 and PT-202 add headers, topology or
  message shapes. A Java or Go SDK should implement one stable protocol once, so PT-405 is last.
* **Reliability first (Phase 1).** Immediate retry is the biggest remaining gap, and later work (replay, outbox,
  request/response) leans on retry, error-queue and deduplication behaviour. PT-102 needs PT-101's metadata; PT-103 makes
  replay and ambiguous publishes safe.
* **PT-103 then PT-303.** Both need a durable relational store: build the PostgreSQL test setup once.
* **Registry security before anything built on the registry.** PT-204 precedes PT-202, PT-203 and PT-403; refreshing
  validators from, or building a catalog on, an unauthenticated registry would widen the attack surface for no gain.
* **PT-304 before PT-301 and PT-302.** Commands and request/response reuse one correlation/causation convention.
* **PT-303 after the cross-language features.** It is the largest item and .NET-only, so it does not delay them.
* **PT-401 after PT-101** (which settles the retry-queue layout), and **PT-402 after PT-401** so benchmarks can measure
  queue types.

## Decisions to write down before coding

* PT-101: ADR for the delayed-retry topology (TTL and dead-letter exchanges, ordering trade-offs).
* PT-301: ADR for command routing and logical endpoint addressing.
* PT-302: RFC for request/response (request id, correlation, reply address, timeout, error response).

## Delivered

The ordered stories above (PT-101 to PT-405) are delivered; the issues are the record. After them:

* **Outbox providers (PT-7xx):** PostgreSQL, SQL Server, MongoDB and RavenDB behind one storage contract and conformance suite, plus a standalone dispatcher ([outbox](outbox.md)).
* **Cloud transports (PT-8xx):** the provider-neutral transport contract ([ADR 015](adr/015-transport-providers.md)), the shared transport conformance suite, Azure Service Bus ([ADR 016](adr/016-azure-service-bus-events.md)) and AWS SNS/SQS ([ADR 017](adr/017-aws-sns-sqs-events.md)) for events and commands, with reliability and operations guidance. .NET, plus TypeScript Azure Service Bus events (PT-933), Python Azure Service Bus (PT-930–932) and AWS SNS/SQS events, commands and reliability (PT-940–942) adapters; the other SDK adapters follow.
* **Stabilization (PT-9xx), in progress:** workflow and CI repair, the cross-provider recovery matrix ([transport conformance](transport-conformance.md)), opt-in live-cloud tests ([live cloud](live-cloud.md)), the provider documentation and replay-identity audit; release-pipeline verification is next.

## Next

Tracked as open issues, in this order: the release pipeline check; the pluggable transport abstraction in Python, TypeScript and Go, then Azure Service Bus and AWS SNS/SQS adapters for each (Go's Azure adapter carries events and commands, the Go outbox, recovery and AWS work remain); Go parity (contract refresh and notifications, inbox, failed-message replay, generated models); PostgreSQL outbox for Go (Python's and TypeScript's are done: [outbox-python](outbox-python.md), [outbox-typescript](outbox-typescript.md)); and a machine-readable SDK x transport x feature parity matrix. The README's table is the current, honest state until then.

