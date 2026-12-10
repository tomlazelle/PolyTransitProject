# ADR 006: The fourth SDK is Go

Status: accepted (PT-405)

## Context

Protocol v1 is stable (retry, commands, requests, queue policies, tracing) and three SDKs implement it. PT-405 asks for a
fourth, in Java or Go, to show that a team in another language can interoperate without a custom RabbitMQ adapter.

## Decision

**Go**, as module `github.com/tomlazelle/PolyTransitProject/go`, package `polytransit`.

| | Go | Java |
| --- | --- | --- |
| Demand | Message-driven services and infrastructure tooling are written in Go, and a RabbitMQ SDK with schema governance has little competition there | Large installed base, but Spring AMQP and others already cover RabbitMQ; the contract governance is what is missing |
| Maintainability | One toolchain, one dependency manager, a static binary, no runtime; `go vet` and `gofmt` are the whole lint story | JDK, a build tool (Maven or Gradle), a runtime version matrix and a larger packaging surface (Maven Central, GPG signing) |
| Libraries | `amqp091-go` (the RabbitMQ team's client), `santhosh-tekuri/jsonschema` (2020-12 with `format` assertion), the OpenTelemetry API | `amqp-client`, `networknt/json-schema-validator`, OpenTelemetry API |
| Distribution | A git tag on the repository: no registry account, no signing key, no release pipeline to maintain | Maven Central publishing with signing |
| CI cost | `setup-go` and a few seconds of build | JDK setup, Maven or Gradle resolution |

Both could pass the suite. Go has the lower cost to keep working as the protocol evolves, which decides it. Java stays a
valid fifth language: nothing here is Go-specific.

## Scope of the Go SDK

Implemented, with the same wire behaviour as the other SDKs and the shared conformance suite:

* registry startup load (with bearer token), local JSON Schema 2020-12 validation with `format` assertion;
* publish with publisher confirms and the full outcome taxonomy, optional `mandatory`/unroutable failure;
* consume: the pipeline of protocol section 6, invalid queue, error queue, delayed retry with wait queues, `discard`;
* commands (`Send`, `Handles`) and requests (`Request`, `Responds`);
* queue-type policies and topology conflict detection;
* correlation/causation and W3C trace context through the OpenTelemetry API (a no-op without a provider);
* reconnect with topology and consumer restore, graceful shutdown.

Not in the first release, and called out in `go/README.md` so nobody assumes otherwise:

* runtime contract refresh and registry notifications (protocol 8.1, 8.2; optional for an SDK, see the checklist in section 9);
* the idempotency inbox and the transactional outbox (they need a database integration each and are opt-in);
* the admin and replay API (operators use the .NET and Python tools or the broker's own).

## Consequences

* `interop/run.py` becomes a 4x4 matrix for events, commands and requests. The trace-chain check stays .NET to Python to
  TypeScript (it depends on each SDK's span exporter); the Go SDK is covered by the shared `conformance/tracing` vectors and by
  a unit test that proves a trace crosses a publish and a consume.
* A Go module in a subdirectory is released by tagging `go/vX.Y.Z`. The first tag is created with the first release, like the
  other packages.
* No protocol change: nothing in `docs/protocol.md` changes, and the checklist in section 9 is what the Go SDK was written against.
