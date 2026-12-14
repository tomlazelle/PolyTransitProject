---
id: US-005
title: PT-954 .NET dispatcher not-sent accounting
purpose: Make a broker outage not count against MaxAttempts in the .NET PostgreSQL outbox, as in Python.
status: Draft
created: 2026-12-14
updated: 2026-12-14
delivery_status: Verified
covers: []
---

# US-005 — PT-954 .NET dispatcher not-sent accounting

## References
### Derived From
- [Issue #195 (PT-954)](https://github.com/tomlazelle/PolyTransitProject/issues/195) — slice 3: "so .NET and Python behave the same".
### Related To
- [US-003](US-003-pt-954-outbox-postgresql-stored-functions.md), [US-004](US-004-pt-954-dotnet-postgresql-outbox-store-on-stored-functions.md).
### Supporting Artifacts
- [Test plan](../Artifacts/tests/TEST-005-pt-954-dotnet-not-sent-accounting-verification.md).

## Story
As an operator, I want a broker outage not to poison committed messages in the .NET PostgreSQL outbox, as it does not in Python, so a long outage never needs poison replay.

## Scope
- `IOutboxStore` gains `RefundsNotSent` (default false) and `MarkNotSentAsync`; `OutboxBatchPublisher` uses them only for an unreachable broker (`TransportUnavailableException`, not an unknown outcome); the PostgreSQL store implements them with the function's `not_sent` flag.
- The SQL Server, MongoDB and RavenDB stores and every other failure keep their behavior (charged).
- Decision (owner, 2026-12-13): a not-sent outcome does not count against `MaxAttempts`. Authorization: the owner's standing instruction.

## Acceptance Criteria
1. **Given** the PostgreSQL store and a broker that is unreachable for longer than `MaxAttempts` publishes, **when** the dispatcher runs, **then** the row stays pending with its attempts refunded and is retried at least a second apart, while a rejected publish and a missing destination still become poison after `MaxAttempts`.
2. **Given** a store that does not declare `RefundsNotSent`, **when** the broker is unreachable, **then** the failure is charged and poisons at `MaxAttempts` as before; **given** a store that does, **then** `MaxAttempts` 1 does not make the outage final, and a missing destination is still poison.
3. **Given** the whole .NET and Python suites against rebuilt .NET samples, **when** they run, **then** nothing regresses and the cross-SDK tests pass.

## Implementation Record

### IR-1 — 2026-12-14
- **Summary:** `IOutboxStore.RefundsNotSent` (default false) and `MarkNotSentAsync` (default: an ordinary retry); `OutboxBatchPublisher` calls it for `TransportUnavailableException` that is not an unknown outcome when the store refunds; `PostgresOutboxStore` implements both with `fail_v1(not_sent => true)`. Test decorators forward both members. Docs (ADR 018, `docs/outbox.md`, `docs/outbox-python.md`), CLAUDE.md, AGENTS.md and the changelog say the rule is now shared by Python and the .NET PostgreSQL store. Code review run; its findings fixed (refund only an unreachable broker, only for stores that declare it, forwarding decorators, a polling test, docs). Also made the `TracingTests` secret check use the whole card number: the bare `4111` matched a random hex trace id and failed a run.
- **Files changed:** `dotnet/src/PolyTransit.Abstractions/Outbox/IOutboxStore.cs`, `dotnet/src/PolyTransit.Client/Outbox/OutboxBatchPublisher.cs`, `dotnet/src/PolyTransit.Outbox.Postgres/PostgresOutboxStore.cs`, `dotnet/tests/PolyTransit.Client.Tests/{FakeOutbox,OutboxModeTests,TracingTests}.cs`, `dotnet/tests/PolyTransit.IntegrationTests/OutboxTests.cs`, `dotnet/tests/PolyTransit.Outbox.Conformance/OutboxProviderConformanceTests.cs`, `docs/adr/018-outbox-stored-functions.md`, `docs/outbox.md`, `docs/outbox-python.md`, `CHANGELOG.md`, `CLAUDE.md`, `AGENTS.md`, SDLC documents.
- **Ref:** working tree (uncommitted), branch `feature/pt954-dotnet-notsent` on main at b15214d
- **Tests run:** `dotnet test dotnet/PolyTransit.slnx -c Release`: exit 0 (IntegrationTests 500 passed, 8 skipped cloud; Client.Tests 487). Python outbox suites against rebuilt samples: exit 0, 70 passed. `python -m pytest tests -q -rs`: exit 0, 477 passed, 8 skipped. `git diff --check` clean.
- **Discoveries:** The PostgreSQL not-sent retry delay is the function's (a quarter of the row's age between `RetryInitialDelay` and `RetryMaxDelay`, never under one second), not the exponential schedule, so `RetryInitialDelay` below one second does not apply to outages. A store that keeps the default is charged exactly as before. Python and .NET now share the "unreachable broker only" definition of not-sent.
