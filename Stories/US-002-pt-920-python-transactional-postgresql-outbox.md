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
- No .NET row interoperability claim: the Python v1 table is isolated. No FIFO, request/reply outbox, or automatic poison replay.

## Acceptance Criteria
1. **Given** a declared contract, **when** Python prepares an outbox event or command, **then** it validates the payload and captures the same canonical envelope/headers used by normal publishing without requiring a broker connection.
2. **Given** an active caller-owned PostgreSQL transaction, **when** enqueue and business writes commit or roll back, **then** both persist or neither persists; enqueue outside a transaction is refused, and retrying the same immutable message is idempotent.
3. **Given** concurrent workers and owner scopes, **when** messages are claimed, completed or failed, **then** claims do not overlap, owners remain isolated and expired/replaced claim tokens cannot change a row; abandoned work is reclaimable after lease expiry.
4. **Given** a committed row and a transport, **when** dispatch succeeds, fails, is cancelled or has an unknown outcome, **then** bytes and message ID are preserved, failures retry with a bounded delay, exhausted attempts become poison, sent rows can be purged by owner, and unsupported command capabilities are explicit.
5. **Given** the implementation, **when** real PostgreSQL/RabbitMQ tests and Python regressions run, **then** transaction, recovery and delivery cases pass, documentation describes at-least-once semantics and isolated storage, and the capability matrix reflects Python RabbitMQ outbox support without claiming cloud support.

## Authorization
User asked to continue independently and then instructed “Start” for #146. Existing issue supplies scope; implementation and relevant local tests proceed under that authorization. No blocking decisions. Runtime scope isolation is explicitly permitted by the issue.

## Implementation Record

### IR-1 — 2026-12-13
- **Summary:** Added the Python transactional PostgreSQL outbox (`polytransit/outbox.py`): a writer that joins the caller's asyncpg transaction (refused outside one, idempotent for identical messages, conflict for different content under one id), a scope-mandatory versioned table `polytransit_py_outbox_v1` with explicit schema creation, a store with `FOR UPDATE SKIP LOCKED` claims, database-clock leases, fencing tokens, bounded backoff, poison rows, retention and diagnostics, and an `OutboxDispatcher` that publishes the stored bytes through any `MessageTransport` (cancellation-safe release, half-lease batch cap, explicit poison for unsupported commands, broker outages not charged against `max_attempts`, startup retry). `Messaging` gained `load_contracts()`, `prepare_event()` and `prepare_command()`, sharing one preparation path with `publish`/`send`. Added documentation, the generated SQL, a changelog entry and README notes, and the feature matrix now lists Python/RabbitMQ outbox as native with the cloud cells unchanged. A code review pass (six findings, all fixed) preceded this record.
- **Files changed:** `python/src/polytransit/outbox.py`, `python/src/polytransit/client.py`, `python/src/polytransit/__init__.py`, `python/tests/test_outbox.py`, `docs/outbox-python.md`, `docs/outbox-python-postgres.sql`, `docs/outbox.md`, `docs/feature-matrix.json`, `docs/feature-matrix.md`, `docs/ROADMAP.md`, `README.md`, `python/README.md`, `CHANGELOG.md`; SDLC Story, Test Plan, maps and ledger.
- **Ref:** working tree (uncommitted)
- **Tests run:** With PostgreSQL 17 and RabbitMQ 4 from `docker compose`, the contract registry built from this tree, and the service environment variables set: `python -m pytest tests/test_outbox.py -q` → exit 0 — 49 passed, 0 skipped; `python -m pytest tests -q` → exit 0 — 456 passed, 8 skipped (the skips need the .NET sample producer or the scheduling gateway/broker restart, not configured); `python3 tools/check_feature_matrix.py` → exit 0, 12 rows/132 cells, documentation current; `python3 -m unittest discover -s tools/tests -p 'test_feature_matrix.py'` → exit 0, 22 passed; `git diff --check` → exit 0. An earlier full run had 4 failures caused by a wrong relative path in my broker pause/unpause environment variable, not by the code; the rerun with the correct command passed. A deliberate mutation (removing the lease fence and the attempt cap) made 16 outbox tests fail, then the code was restored.
- **Discoveries:** The .NET and Python outbox schemas are not compatible (ordering keys and a default scope versus a mandatory scope, different claim bookkeeping), so the Python table is isolated and no cross-SDK worker interoperability is claimed. The .NET dispatcher charges every failed publish against `MaxAttempts`, so a long broker outage poisons rows; the Python dispatcher deliberately does not charge not-sent outcomes, which is a behavioral difference worth recording for parity work. The application role needs SELECT as well as INSERT (documented and tested). TypeScript and Go outboxes remain open.
