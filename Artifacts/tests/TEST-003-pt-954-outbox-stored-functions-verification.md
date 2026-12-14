---
id: TEST-003
title: PT-954 Outbox stored functions verification
purpose: Verify the versioned outbox functions, their permissions and the Python store that calls them.
status: Draft
created: 2026-12-13
updated: 2026-12-13
---

# TEST-003 — PT-954 Outbox stored functions verification

## References
### Derived From
- [US-003](../../Stories/US-003-pt-954-outbox-postgresql-stored-functions.md).
### Related To
- [TEST-002](TEST-002-pt-920-python-outbox-verification.md) — the PT-920 scenarios that must keep passing through the functions.

## Repository Context
Inspected the .NET `PostgresOutboxStore`, the Python `outbox.py`, the shared schema and the compose `outbox` profile. Real PostgreSQL 17 and RabbitMQ from `docker compose`.

## Test Scenarios
- AC-1: documentation review of `docs/adr/018-outbox-stored-functions.md` against the function list in the migration (a test compares the function names).
- AC-2: apply the migration twice and onto a table holding direct-SQL rows; table DDL and rows unchanged; each function's behavior (enqueue idempotency and conflict, claim, complete, fail, release, purge, failed, counts).
- AC-3: real roles with `EXECUTE` only; the writer cannot `SELECT` or `INSERT` the table; the worker claims and completes.
- AC-4: the PT-920 suite (`python/tests/test_outbox.py`) unchanged in intent, plus a test that `outbox.py` contains no SQL against the table.
- AC-5: `python/tests/test_outbox_dotnet.py` with the compose `outbox` profile (the .NET services are not rebuilt).
- AC-6: store and writer on a database without the functions raise `OutboxSchemaError`.

Commands: `python -m pytest python/tests/test_outbox.py python/tests/test_outbox_dotnet.py -v`, `python -m pytest python/tests -q` with the service environment variables, `git diff --check`. Skips are not evidence.

## Verification Runs
### VR-1 — 2026-12-14T04:40:32Z
- **Story:** US-003
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-2, AC-3, AC-4, AC-5, AC-6
- **Command:** `python -m pytest tests/test_outbox.py tests/test_outbox_dotnet.py -v -rs` (from `python/`, with POLYTRANSIT_POSTGRES_URL, POLYTRANSIT_AMQP_URL, POLYTRANSIT_REGISTRY_URL and the outbox writer/worker variables set)
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; PostgreSQL 17, RabbitMQ 4, the registry and the .NET outbox samples (direct SQL, not rebuilt) via `docker compose` with the `outbox` profile
- **Performed by:** agent (Claude Code)
- **Observed:** 67 passed, 0 skipped. Migration applied repeatedly and concurrently, direct-SQL rows claimed through the functions, enqueue idempotency and conflict as results, claim/complete/fail/release/purge/failed/counts, fencing, ordering keys and poison (AC-2); a writer role with only EXECUTE on enqueue enqueues and is refused SELECT, INSERT and claim, and a worker role with only EXECUTE on the dispatcher functions claims, completes, fails, lists, counts and purges and is refused table access and enqueue (AC-3); the PT-920 scenarios incl. RabbitMQ end-to-end and the test that `outbox.py` has no table SQL outside the schema and migration constants (AC-4); .NET sample writer to Python worker and Python writer to .NET sample worker, one database (AC-5); a table without the functions raises `OutboxSchemaError` naming `outbox-postgres-functions.sql` for the writer and the store (AC-6). Also the embedded `FUNCTIONS` equals the migration file and the ADR names every function.
- **Evidence:** [log](evidence/TEST-003-VR-1-outbox.log)
- **Superseded:** yes — reworked 2026-12-13 (IR-2): code review fixes changed the functions, the Python store, the tests and the ADR

### VR-2 — 2026-12-14T04:40:48Z
- **Story:** US-003
- **Kind:** automated
- **Result:** passed
- **Criteria:** none
- **Command:** `python -m pytest tests -q -rs` (from `python/`, same environment plus broker pause/restart variables)
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; PostgreSQL 17, RabbitMQ 4, the registry and the .NET outbox samples via `docker compose`
- **Performed by:** agent (Claude Code)
- **Observed:** 474 passed, 8 skipped in 94s. The skips need the .NET sample producer or the scheduling gateway (not configured); no outbox test was skipped. Core messaging tests pass unchanged (a regression check; it demonstrates no criterion of its own).
- **Evidence:** [log](evidence/TEST-003-VR-2-python-suite.log)
- **Superseded:** yes — reworked 2026-12-13 (IR-2): code review fixes changed the functions, the Python store, the tests and the ADR

### VR-3 — 2026-12-14T04:50:00Z
- **Story:** US-003
- **Kind:** manual
- **Result:** passed
- **Criteria:** AC-1
- **Command:** read `docs/adr/018-outbox-stored-functions.md` against `docs/outbox-postgres-functions.sql`
- **Environment:** repository working tree
- **Performed by:** agent (Claude Code)
- **Observed:** the ADR's table lists all nine functions with their arguments and results as the script defines them, and it states the claim, fencing and ordering semantics, the `_v1` versioning rule, the failure-accounting decision (not-sent is not charged) and the trade-offs. The automated names check in VR-1 confirms every function name appears in the ADR. No human has reviewed the ADR's wording.
- **Superseded:** yes — reworked 2026-12-13 (IR-2): code review fixes changed the functions, the Python store, the tests and the ADR

### VR-4 — 2026-12-14T04:51:10Z
- **Story:** US-003
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-2, AC-3, AC-4, AC-5, AC-6
- **Command:** `python -m pytest tests/test_outbox.py tests/test_outbox_dotnet.py -v -rs` (from `python/`, with POLYTRANSIT_POSTGRES_URL, POLYTRANSIT_AMQP_URL, POLYTRANSIT_REGISTRY_URL and the outbox writer/worker variables set)
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; PostgreSQL 17, RabbitMQ 4, the registry and the .NET outbox samples (direct SQL, not rebuilt) via `docker compose` with the `outbox` profile
- **Performed by:** agent (Claude Code)
- **Observed:** 68 passed, 0 skipped. As VR-1, plus: the functions are created next to the table and pinned to its schema (found by name, quoted, not captured by an empty schema listed first on the installer's search_path; a migration where the table is not visible fails with a message naming the table script); claim with `reap = false` after a separate `reap`; the worker role releases a real claimed row (the attempt is given back) as well as claiming, completing, failing, listing, counting and purging with EXECUTE-only grants.
- **Evidence:** [log](evidence/TEST-003-VR-4-outbox.log)

### VR-5 — 2026-12-14T04:51:27Z
- **Story:** US-003
- **Kind:** automated
- **Result:** passed
- **Criteria:** none
- **Command:** `python -m pytest tests -q -rs` (from `python/`, same environment plus broker pause/restart variables)
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; PostgreSQL 17, RabbitMQ 4, the registry and the .NET outbox samples via `docker compose`
- **Performed by:** agent (Claude Code)
- **Observed:** 475 passed, 8 skipped in 94s. The skips need the .NET sample producer or the scheduling gateway (not configured); no outbox test was skipped. A regression check for core messaging; it demonstrates no criterion of its own.
- **Evidence:** [log](evidence/TEST-003-VR-5-python-suite.log)

### VR-6 — 2026-12-14T05:00:00Z
- **Story:** US-003
- **Kind:** manual
- **Result:** passed
- **Criteria:** AC-1
- **Command:** read `docs/adr/018-outbox-stored-functions.md` against `docs/outbox-postgres-functions.sql`
- **Environment:** repository working tree
- **Performed by:** agent (Claude Code)
- **Observed:** the ADR's table lists all nine functions with their arguments and results as the script defines them (claim with its `reap` argument), and states the claim, fencing and ordering semantics, the schema pinning, the `_v1` versioning rule, the failure-accounting decision (not-sent is not charged; permanent wins over not-sent), the unauthenticated scope and the trade-offs. The automated names check in VR-4 confirms every function name appears in the ADR. No human has reviewed the ADR's wording.

### VR-7 — 2026-12-14T05:24:45Z
- **Story:** US-003
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-2, AC-3, AC-4, AC-5, AC-6
- **Command:** `python -m pytest tests/test_outbox.py tests/test_outbox_dotnet.py -v -rs` (from `python/`, same environment as VR-4; the .NET sample services rebuilt from the tree with the PT-954 slice 2 store)
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; PostgreSQL 17, RabbitMQ 4, the registry and the rebuilt .NET outbox samples via `docker compose --profile outbox`
- **Performed by:** agent (Claude Code)
- **Observed:** 70 passed, 0 skipped, after slice 2 extended the functions (`requeue_failed`, `discard_failed`, revision 2, serialization failure for an invisible id). Every scenario of VR-4 still passes; this is the same run as TEST-004 VR-2. Cross-SDK rows now move between the function-based Python store and the function-based .NET samples; the direct-SQL .NET compatibility was shown in VR-4 and is no longer exercisable with a current .NET build.
- **Evidence:** [log](evidence/TEST-004-VR-2-python-outbox.log)

