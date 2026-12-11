# Changelog

## Unreleased

### Added
- Scheduling abstraction (PT-610, epic #65, [ADR 008](docs/adr/008-scheduling-abstraction.md)): .NET `IMessageScheduler` (schedule an event or command for a UTC instant, status, cancel, reschedule, idempotent creation, portable `ScheduleId`), the `IScheduleProvider` adapter interface with capability reporting, one dispatch handoff, explicit race outcomes, and a fake provider for tests. No production engine yet (PT-611 native, PT-612 Hangfire, PT-613 Quartz). Runnable example: `dotnet/samples/Sample.Scheduling`.
- Contract lifecycle (PT-511, [ADR 007](docs/adr/007-schema-first-contract-lifecycle.md), wiki: Contract Lifecycle): one documented schema-first workflow (author, pull request checks, review, CI publication, `verify`, deploy). A dry run now returns the content `hash`; `polytransit-contracts verify` fails unless each file is published with identical content; `.github/workflows/contracts-publish.yml` is the reference publication pipeline; a missing required contract now says how to publish it; lifecycle, authorization and accepted-versions behaviour covered by tests.
- Go SDK (PT-405, [go/](go/README.md), [ADR 006](docs/adr/006-fourth-language-go.md)): the fourth language. Registry startup load, local JSON Schema 2020-12 validation, confirmed publish with typed outcomes, consume with invalid queue, delayed retry and error queue, commands, request/response, queue-type policies, reconnect, correlation and OpenTelemetry trace context. Passes the shared conformance suite; `interop/run.py` is now a 4 x 4 matrix, and the coffee-shop sample gains a Go loyalty service. Not included yet: runtime contract refresh and notifications, inbox, outbox and the admin API.
- Code generation (PT-404, [Code Generation (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Code-Generation)): `polytransit-contracts generate --language csharp|python|typescript` writes deterministic model types from the contract files, refuses unsupported schema constructs with a code and JSON Pointer, and `--check` fails CI when generated files are stale. Golden output and round-trip payloads are shared fixtures in `conformance/codegen` that every SDK's suite runs.
- Contract catalog (PT-403, [Contract Catalog (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Contract-Catalog)): an optional read-only page in the registry (`Catalog:Enabled`, off by default) to browse and search contracts, read schemas, copy verified example payloads and see what changed between versions with the compatibility output. New read endpoints `GET /contracts/{name}/{version}/example` and `GET /contracts/{name}/changes`.
- Queue-type policies `classic` (default) and `quorum` for consumer, invalid and error queues, with per-contract overrides (PT-401, [Topology (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Topology)).
- Benchmark harness `bench/` (PT-402, [Benchmarks (wiki)](https://github.com/tomlazelle/PolyTransitProject/wiki/Benchmarks)): publisher confirms, consume, concurrency and validation scenarios for the three SDKs against the direct RabbitMQ client, classic versus quorum queues, one JSON and one Markdown report with environment metadata; a small profile runs in CI.
- `TopologyConflictException` (.NET) / `TopologyConflictError` (Python, TypeScript) when an existing queue conflicts with the configured policy. Queues are never altered or deleted.

### Fixed
- TypeScript: the SDK now connects with `noDelay` (TCP_NODELAY). amqplib leaves Nagle's algorithm on, which made every confirmed publish of a few KB or more wait about 40 ms for the broker's delayed ACK (a sequential 16 KB publish took 46 ms instead of 1.4 ms). Found by the benchmark harness (PT-402).

### Changed (may fail startup of existing deployments)
- .NET: `RabbitMq:PrefetchCount` and `RabbitMq:ConsumerConcurrency` from configuration used to be ignored and now take effect.
- Prefetch must be an integer from 1 to 65535 (0 and larger values were accepted before).
- .NET: `ConsumerConcurrency` must not exceed `PrefetchCount`; `RabbitMq:Port`, `PrefetchCount` and `ConsumerConcurrency` read from configuration throw when unparsable instead of being ignored.
- .NET: `IOutboxStore` Mark/Release methods return whether the claim was held; `ReleaseAsync` takes an `attempted` flag (PT-303, before any release).
