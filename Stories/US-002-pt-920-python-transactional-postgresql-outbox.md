---
id: US-002
title: PT-920 Python transactional PostgreSQL outbox
purpose: Commit Python messages with business data and dispatch reliably after commit.
status: Draft
created: 2026-12-13
updated: 2026-12-14
delivery_status: Verified
covers: []
---

# US-002 — PT-920 Python transactional PostgreSQL outbox

## References
### Derived From
- [Issue #146](https://github.com/tomlazelle/PolyTransitProject/issues/146).
### Related To
- [US-001](US-001-pt-950-sdk-transport-feature-parity-matrix.md) — completed dependency.
### Supporting Artifacts
- [Test plan](../Artifacts/tests/TEST-002-pt-920-python-outbox-verification.md).

## Story
As a Python service author, I want to enqueue canonical messages in my existing PostgreSQL transaction so committed business changes are eventually published without an HTTP dual write.

## Scope
- Shared preparation for direct publish and durable enqueue; event and command dispatch.
- Versioned Python table with mandatory owner scope, claim tokens, database-clock leases, bounded retries, poison state and sent retention.
- Explicit schema initialization and worker lifecycle; PostgreSQL and RabbitMQ integration coverage.
- Python uses the .NET `polytransit_outbox` table, one row per message, separated by the mandatory owner scope; a Python worker honors ordering keys written by .NET. No Python-side ordering keys, request/reply outbox, or automatic poison replay.

## Acceptance Criteria
1. **Given** a declared contract, **when** Python prepares an outbox event or command, **then** it validates the payload and captures the same canonical envelope/headers used by normal publishing without requiring a broker connection.
2. **Given** an active caller-owned PostgreSQL transaction, **when** enqueue and business writes commit or roll back, **then** both persist or neither persists; enqueue outside a transaction is refused, and retrying the same immutable message is idempotent.
3. **Given** concurrent workers and owner scopes, **when** messages are claimed, completed or failed, **then** claims do not overlap, owners remain isolated and expired/replaced claim tokens cannot change a row; abandoned work is reclaimable after lease expiry.
4. **Given** a committed row and a transport, **when** dispatch succeeds, fails, is cancelled or has an unknown outcome, **then** bytes and message ID are preserved, failures retry with a bounded delay, exhausted attempts become poison, sent rows can be purged by owner, and unsupported command capabilities are explicit.
5. **Given** the implementation, **when** real PostgreSQL/RabbitMQ tests and Python regressions run, **then** transaction, recovery and delivery cases pass, documentation describes at-least-once semantics and the shared table and scope rules, and the capability matrix reflects Python RabbitMQ outbox support without claiming cloud support.
6. **Given** the shared `polytransit_outbox` table, **when** a .NET writer and a Python worker, or a Python writer and a .NET worker, share one database, **then** each message is published once per claim with its original message ID and bytes, a keyed .NET row is never published ahead of an earlier unsent row of its key, and workers of different scopes never touch each other's rows.
7. **Given** a contract declared without registry validation (`validate=False`) or not declared at all, **when** an event or command is enqueued through the outbox writer, **then** it is refused before anything is written, with an error telling the caller to declare the contract with registry validation, because the worker republishes stored bytes without re-validating them.

## Amendments

### AM-1 — 2026-12-14
- **Change:** Scope bullet and AC-5 reworded; AC-6 added. Before: "No .NET row interoperability claim: the Python v1 table is isolated" and "documentation describes at-least-once semantics and isolated storage". After: Python uses the shared `polytransit_outbox` table with scope separation, and cross-SDK behavior is a criterion (AC-6).
- **Reason:** two separate outbox tables was the wrong design; rows are already separable by owner scope, so one table serves both SDKs.
- **Kind:** business-change
- **Authorized:** human 2026-12-14 (reply: "2 separate outbox tables is the wrong answer")
- **Affects:** AC-5, AC-6
- **Evidence:** VR-1..VR-4 superseded; to be re-run as new runs

### AM-2 — 2026-12-14
- **Change:** AC-7 added. The outbox writer refuses to enqueue a contract that is not registry-validated.
- **Reason:** several publishers can share one scope and the worker does not re-validate, so the enqueue-time check is the only gate; an unvalidated publisher could put malformed messages into the shared outbox.
- **Kind:** business-change
- **Authorized:** human 2026-12-14 (reply: "Add the check")
- **Affects:** AC-7
- **Evidence:** VR-5..VR-9 superseded; to be re-run as new runs

## Authorization
User asked to continue independently and then instructed “Start” for #146. Existing issue supplies scope; implementation and relevant local tests proceed under that authorization. No blocking decisions. Runtime scope isolation is explicitly permitted by the issue.

## Implementation Record

### IR-1 — 2026-12-13
- **Summary:** Added the Python transactional PostgreSQL outbox (`polytransit/outbox.py`): a writer that joins the caller's asyncpg transaction (refused outside one, idempotent for identical messages, conflict for different content under one id), a scope-mandatory versioned table `polytransit_py_outbox_v1` with explicit schema creation, a store with `FOR UPDATE SKIP LOCKED` claims, database-clock leases, fencing tokens, bounded backoff, poison rows, retention and diagnostics, and an `OutboxDispatcher` that publishes the stored bytes through any `MessageTransport` (cancellation-safe release, half-lease batch cap, explicit poison for unsupported commands, broker outages not charged against `max_attempts`, startup retry). `Messaging` gained `load_contracts()`, `prepare_event()` and `prepare_command()`, sharing one preparation path with `publish`/`send`. Added documentation, the generated SQL, a changelog entry and README notes, and the feature matrix now lists Python/RabbitMQ outbox as native with the cloud cells unchanged. A code review pass (six findings, all fixed) preceded this record.
- **Files changed:** `python/src/polytransit/outbox.py`, `python/src/polytransit/client.py`, `python/src/polytransit/__init__.py`, `python/tests/test_outbox.py`, `docs/outbox-python.md`, `docs/outbox-python-postgres.sql`, `docs/outbox.md`, `docs/feature-matrix.json`, `docs/feature-matrix.md`, `docs/ROADMAP.md`, `README.md`, `python/README.md`, `CHANGELOG.md`; SDLC Story, Test Plan, maps and ledger.
- **Ref:** working tree (uncommitted)
- **Tests run:** With PostgreSQL 17 and RabbitMQ 4 from `docker compose`, the contract registry built from this tree, and the service environment variables set: `python -m pytest tests/test_outbox.py -q` → exit 0 — 49 passed, 0 skipped; `python -m pytest tests -q` → exit 0 — 456 passed, 8 skipped (the skips need the .NET sample producer or the scheduling gateway/broker restart, not configured); `python3 tools/check_feature_matrix.py` → exit 0, 12 rows/132 cells, documentation current; `python3 -m unittest discover -s tools/tests -p 'test_feature_matrix.py'` → exit 0, 22 passed; `git diff --check` → exit 0. An earlier full run had 4 failures caused by a wrong relative path in my broker pause/unpause environment variable, not by the code; the rerun with the correct command passed. A deliberate mutation (removing the lease fence and the attempt cap) made 16 outbox tests fail, then the code was restored.
- **Discoveries:** The .NET and Python outbox schemas are not compatible (ordering keys and a default scope versus a mandatory scope, different claim bookkeeping), so the Python table is isolated and no cross-SDK worker interoperability is claimed. The .NET dispatcher charges every failed publish against `MaxAttempts`, so a long broker outage poisons rows; the Python dispatcher deliberately does not charge not-sent outcomes, which is a behavioral difference worth recording for parity work. The application role needs SELECT as well as INSERT (documented and tested). TypeScript and Go outboxes remain open.

### IR-2 — 2026-12-14
- **Summary:** Reworked under AM-1: the Python outbox now uses the shared .NET table `polytransit_outbox` instead of its own `polytransit_py_outbox_v1`. The Python DDL equals the .NET store's schema and `docs/outbox-postgres.sql` (tests compare all three), the claim query is the .NET one (a keyed row waits for earlier unsent rows of its key; a poison row blocks its key), message ids are unique table-wide, and the `contract` column holds the name only with the version read from `x-contract-version`. The `deferrals` column was dropped; a not-sent publish is still not charged against `max_attempts`, and its delay now grows with the row's age. Added cross-SDK tests against the .NET `Outbox.Writer` and `Outbox.Worker` samples, wired the compose `outbox` profile into CI, and updated the guide, matrix, README, changelog and the `CLAUDE.md`/`AGENTS.md` notes. A code review of the rework (nine minor findings) was fixed: stop a half-started transport, one start at a time, purge failures isolated from dispatch rounds, per-call abandoned counts, whole-batch release after a database error, closing the registry client after `load_contracts()`, and restoring the .NET worker after the cross-SDK test.
- **Files changed:** `python/src/polytransit/outbox.py`, `python/src/polytransit/client.py`, `python/tests/test_outbox.py`, `python/tests/test_outbox_dotnet.py`, `docs/outbox-python.md`, `docs/outbox.md`, `docs/feature-matrix.json`, `docs/feature-matrix.md`, `README.md`, `python/README.md`, `CHANGELOG.md`, `CLAUDE.md`, `AGENTS.md`, `.github/workflows/ci.yml`; deleted `docs/outbox-python-postgres.sql`; SDLC Story, Test Plan, evidence logs and maps.
- **Ref:** working tree (uncommitted), on top of commit cd8a93c
- **Tests run:** `python -m pytest tests/test_outbox.py -v` → exit 0 — 57 passed; `python -m pytest tests/test_outbox_dotnet.py -v` → exit 0 — 2 passed (real .NET writer and worker containers); `python -m pytest tests -q -rs` → exit 0 — 466 passed, 8 skipped (the .NET sample producer and scheduling gateway were not running); `python3 tools/check_feature_matrix.py` and the validator unit tests → exit 0, 22 passed; `git diff --check` → exit 0. Two mutation checks (undoing the whole-batch release and the single-start guard) made the new tests fail, then the code was restored. The first run of the cross-SDK tests failed because Python expected `name:version` in the `contract` column and .NET stores the name only; fixed and re-run.
- **Discoveries:** the .NET sample writer sets an ordering key on every row, so a Python worker sharing a scope must honour ordering keys. The .NET `contract` column holds the name only. The shared table has no spare column, so the not-sent delay cannot use an attempt-style counter. Scope names are not registered anywhere, so two applications that pick the same scope still collide silently (documented). The user also wants contract validation required for multi-publisher outboxes; the outbox does not enforce it yet. Moving the claim, ordering and retry rules into PostgreSQL functions shared by all SDKs is ticketed as #195.

### IR-3 — 2026-12-14
- **Summary:** Added the registry-validation requirement (AM-2, AC-7): `PostgresOutboxWriter.enqueue_event` and `enqueue_command` raise `OutboxContractNotValidatedError` for a contract declared `validate=False` or not declared, before any database work, so the caller's transaction fails and nothing is stored. `Messaging.is_validated()` reports how a contract was declared. The end-to-end and cross-SDK tests now register their contracts with the registry; the other tests load schemas directly. A code review of this change (five minor findings) was handled: a not-sent retry now waits at least one second even with a zero initial delay, `stop()` is safe to cancel, a NUL character in a header is refused clearly, `load_contracts()` closes only a registry client it created, and the abandoned-row message and the guide now say a lowered `max_attempts` poisons rows that already used that many attempts.
- **Files changed:** `python/src/polytransit/outbox.py`, `python/src/polytransit/client.py`, `python/src/polytransit/__init__.py`, `python/tests/test_outbox.py`, `python/tests/test_outbox_dotnet.py`, `docs/outbox-python.md`, `CHANGELOG.md`, `CLAUDE.md`, `AGENTS.md`; SDLC Story, Test Plan, evidence logs and maps.
- **Ref:** working tree (uncommitted), on top of the previous commit on this branch
- **Tests run:** `python -m pytest tests/test_outbox.py -v` → exit 0 — 61 passed; `python -m pytest tests/test_outbox_dotnet.py -v` → exit 0 — 2 passed (real .NET writer and worker containers); `python -m pytest tests -q -rs` → exit 0 — 470 passed, 8 skipped (the .NET sample producer and scheduling gateway were not running); `python3 tools/check_feature_matrix.py` and the validator unit tests → exit 0, 22 passed; `git diff --check` → exit 0. A mutation check (disabling the validation check) made the new refusal test fail, then the code was restored.
- **Discoveries:** The check does not cover a message prepared elsewhere and passed to `writer.enqueue()`; it also cannot see rows inserted with SQL, so those can still bypass validation. This is documented. The stored-function ticket (#195) is where one shared enforcement point could live.
