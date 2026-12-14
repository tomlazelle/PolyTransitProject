---
id: US-004
title: PT-954 .NET PostgreSQL outbox store on the stored functions
purpose: Make the .NET PostgreSQL outbox store call the shared versioned functions instead of carrying its own SQL.
status: Draft
created: 2026-12-13
updated: 2026-12-13
delivery_status: Verified
covers: []
---

# US-004 — PT-954 .NET PostgreSQL outbox store on the stored functions

## References
### Derived From
- [Issue #195 (PT-954)](https://github.com/tomlazelle/PolyTransitProject/issues/195) — slice 2 of its acceptance criteria.
### Related To
- [US-003](US-003-pt-954-outbox-postgresql-stored-functions.md) — slice 1: the functions and the Python store.
- [US-002](US-002-pt-920-python-transactional-postgresql-outbox.md) — the shared table.
### Supporting Artifacts
- [Test plan](../Artifacts/tests/TEST-004-pt-954-dotnet-store-on-stored-functions-verification.md).

## Story
As a PolyTransit maintainer, I want the .NET PostgreSQL outbox store to call the shared stored functions, so .NET and Python run one implementation of the claim, ordering and fencing rules and a .NET role needs only `EXECUTE`.

## Scope
- `PostgresOutboxStore` calls the `polytransit_outbox_*_v1` functions for insert, claim, mark sent, retry, fail, release, purge, requeue and discard; it installs the functions with the schema; a database without them gives an actionable error.
- Two functions are added to the v1 set for the .NET poison tools: `requeue_failed` and `discard_failed`.
- The generic .NET dispatcher and `IOutboxStore` are unchanged, so the SQL Server, MongoDB and RavenDB providers are untouched. The dispatcher still charges a broker outage against `MaxAttempts`; adopting the not-sent rule needs a signal through the shared dispatcher and is a separate change.
- Authorization: the owner's standing instruction (2026-12-13, "You don't need to ask permission to complete work just get it done") covers the rest of #195.

## Acceptance Criteria
1. **Given** the .NET store, **when** the Postgres outbox conformance and outbox tests run against real PostgreSQL, **then** they pass through the functions, with unchanged expectations except that a repeated message id is refused by `OutboxDuplicateMessageException`.
2. **Given** an application role holding only `EXECUTE` on the enqueue function and a worker role holding only `EXECUTE` on the dispatcher functions, **when** the .NET store runs as each, **then** enqueue, claim, complete, fail, requeue, discard and purge work and the application role cannot read the table.
3. **Given** a database whose table exists but whose functions are not installed, **when** the .NET store enqueues or claims, **then** it throws an `InvalidOperationException` naming `outbox-postgres-functions.sql`.
4. **Given** the C# `Functions` constant, **when** compared with `docs/outbox-postgres-functions.sql`, **then** they are identical, and the Python embedded copy equals the same file.
5. **Given** the .NET sample writer and worker rebuilt on the functions and the Python outbox on the same database, **when** the cross-SDK tests run in both directions, **then** rows move with their original message ids and bytes, keyed rows keep their order and scopes stay isolated.
6. **Given** the whole .NET and Python suites, **when** they run, **then** nothing outside the outbox regresses.

## Authorization
Owner's standing instruction, recorded in project memory. Commands: `dotnet test dotnet/PolyTransit.slnx -c Release`, the Python suite with the CI service variables against rebuilt compose outbox services, `sdlc validate`.

## Implementation Record

### IR-1 — 2026-12-13
- **Summary:** `PostgresOutboxStore` now calls the `polytransit_outbox_*_v1` functions for insert, claim, sent, retry, fail, release, purge, requeue and discard (claim with `reap = false` and no attempt ceiling; retry as `fail` with a constant delay; poison as `permanent`). The functions script gained `requeue_failed` and `discard_failed`, a `-- revision: 2` header and a revision comment on the enqueue function, a serialization failure (40001) instead of `conflict` for an id invisible to the caller's snapshot, and both SDKs install the functions only when missing or older (`FunctionsRevision`, `FUNCTIONS_REVISION`). A repeated message id throws the new `OutboxDuplicateMessageException`; a missing function throws an `InvalidOperationException` naming the script. Docs, ADR 018, CLAUDE.md, AGENTS.md and the changelog updated; the Postgres conformance harness accepts the new duplicate exception. Not changed: `IOutboxStore`, the shared dispatcher (it still charges a broker outage against `MaxAttempts`) and the other providers. Code review run; its findings fixed or documented (lease fencing consequence documented in the ADR and `docs/outbox.md`).
- **Files changed:** `dotnet/src/PolyTransit.Outbox.Postgres/PostgresOutboxStore.cs`, `dotnet/tests/PolyTransit.IntegrationTests/OutboxTests.cs`, `dotnet/tests/PolyTransit.IntegrationTests/PostgresOutboxConformanceTests.cs`, `docs/outbox-postgres-functions.sql`, `python/src/polytransit/outbox.py`, `python/tests/test_outbox.py`, `docs/adr/018-outbox-stored-functions.md`, `docs/outbox.md`, `docs/outbox-python.md`, `CHANGELOG.md`, `CLAUDE.md`, `AGENTS.md`, and the SDLC documents.
- **Ref:** working tree (uncommitted), branch `feature/pt954-dotnet-functions` on main at f91edfa
- **Tests run:** `dotnet test dotnet/PolyTransit.slnx -c Release`: exit 0 (IntegrationTests 499 passed, 8 skipped for real cloud namespaces; Client.Tests 484, ContractRegistry.Tests 366, others passed). `python -m pytest tests/test_outbox.py tests/test_outbox_dotnet.py -v -rs` against the rebuilt .NET samples: exit 0, 70 passed. `python -m pytest tests -q -rs`: exit 0, 477 passed, 8 skipped. `git diff --check` clean.
- **Discoveries:** The .NET `complete`/`fail` now need a live lease (the Python rule), so a publish that outlives its lease is published again rather than recorded as sent; documented as the price of one rule. The compose outbox samples must be rebuilt for the cross-SDK tests to exercise the new .NET store. The earlier note that the .NET store would adopt the not-sent rule "when it moves" was wrong: the rule lives in the shared dispatcher, so it needs its own change.
