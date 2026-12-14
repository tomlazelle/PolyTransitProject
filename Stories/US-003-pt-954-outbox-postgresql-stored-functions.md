---
id: US-003
title: PT-954 Outbox PostgreSQL stored functions and Python as first caller
purpose: Implement the outbox operations once as versioned PostgreSQL functions that the Python store calls.
status: Draft
created: 2026-12-13
updated: 2026-12-13
delivery_status: Verified
covers: []
---

# US-003 — PT-954 Outbox PostgreSQL stored functions and Python as first caller

## References
### Derived From
- [Issue #195 (PT-954)](https://github.com/tomlazelle/PolyTransitProject/issues/195) — slice 1 of its acceptance criteria.
### Related To
- [US-002](US-002-pt-920-python-transactional-postgresql-outbox.md) — the Python outbox and the shared `polytransit_outbox` table this builds on.
### Supporting Artifacts
- [Test plan](../Artifacts/tests/TEST-003-pt-954-outbox-stored-functions-verification.md).

## Story
As a PolyTransit maintainer, I want the PostgreSQL outbox operations implemented once as versioned stored functions, so the SDKs share one set of claim, ordering, fencing and retry rules instead of each re-implementing them.

## Scope
- ADR recording the functions, their arguments and results, the fencing and ordering rules, the `_v1` versioning rule, the failure-accounting decision and the trade-offs.
- Migration `docs/outbox-postgres-functions.sql`: idempotent, table and scope unchanged, `SECURITY DEFINER` with a fixed `search_path`.
- The Python store and writer call the functions (no claim, fail or enqueue SQL of their own).
- Decided: a not-sent outcome (broker unreachable) does **not** count against `max_attempts` (the Python rule); the function takes it as a flag, so this slice changes nothing for .NET.
- Out of scope (later slices, each needing its own authorization): changing the .NET store, TypeScript and Go, `requeue_failed`/`discard_failed` functions. SQL Server, MongoDB and RavenDB providers are out of scope for good.

## Acceptance Criteria
1. **Given** the ADR, **when** it is read, **then** it lists every function with arguments and results, the fencing and ordering semantics, a `_v1` versioning rule that lets old and new SDK releases run side by side, the failure-accounting decision and the trade-offs.
2. **Given** a database with the `polytransit_outbox` table (empty or holding rows written by direct SQL), **when** the migration script is applied once or repeatedly, **then** the versioned functions exist, the table and its data are unchanged, and enqueue, claim, complete, fail, release, purge, failed-listing and counting behave as the existing Python store did.
3. **Given** a writer role holding only `EXECUTE` on the enqueue function and a worker role holding only `EXECUTE` on the dispatcher functions, **when** each uses the Python writer and store against real PostgreSQL, **then** they work without any table privilege, and the writer role cannot read or insert the table directly.
4. **Given** the Python store and writer, **when** the PT-920 behavior is exercised (commit and rollback with business rows, concurrent claims, lease expiry, fencing, ordering keys, poison, retention, scope isolation, RabbitMQ delivery), **then** all of it passes through the functions and the Python module contains no SQL against the outbox table.
5. **Given** the .NET sample writer and worker still on direct SQL, **when** they share one database with the function-based Python store, **then** rows move in both directions with original message ids and bytes, keyed rows keep their order, and scopes stay isolated.
6. **Given** a database where the functions are not installed, **when** the Python store or writer is used, **then** it raises `OutboxSchemaError` with an actionable message naming the migration script.

## Authorization
Slice authorization: human 2026-12-13, reply "Go" to the full slice brief (sent as "Slice 1: the functions, plus Python as the first caller"). The same brief recorded the failure-accounting decision (not-sent does not count against `max_attempts`; answered "Does not count (Recommended)"). Commands: the Python suite with the CI service environment variables, `sdlc validate`. No commit, push or PR is authorized.

## Implementation Record

### IR-1 — 2026-12-13
- **Summary:** Added the nine versioned `polytransit_outbox_*_v1` `SECURITY DEFINER` functions as an idempotent migration (`docs/outbox-postgres-functions.sql`), ADR 018, and moved the Python writer and store onto them (`FUNCTIONS` embedded in `outbox.py`, applied by `create_schema()`; no SQL of its own against the table). Enqueue returns a result (`enqueued`/`duplicate`/`conflict`) instead of raising, so the caller's transaction survives a conflict; a missing function raises `OutboxSchemaError` naming the migration. Decision applied: a not-sent outcome is not charged against `max_attempts`. The role test changed from table grants to `EXECUTE`-only grants for a writer and a worker role. No .NET source changed.
- **Files changed:** `docs/outbox-postgres-functions.sql` (new), `docs/adr/018-outbox-stored-functions.md` (new), `python/src/polytransit/outbox.py`, `python/tests/test_outbox.py`, `docs/outbox-python.md`, `CHANGELOG.md`, `CLAUDE.md`, `AGENTS.md`, and the SDLC documents (`Stories/US-003-...`, `Artifacts/tests/TEST-003-...`, maps, ledger).
- **Ref:** working tree (uncommitted), branch `main` at 0f984e8
- **Tests run:** `python -m pytest tests/test_outbox.py tests/test_outbox_dotnet.py -v -rs` (from `python/`, PostgreSQL, RabbitMQ, registry and the compose `outbox` profile): exit 0, 67 passed, 0 skipped. `python -m pytest tests -q -rs`: exit 0, 474 passed, 8 skipped (the scheduling/sample-producer tests that need services not configured). Three mutations of the function bodies (fencing without the lease check, ordering rule counting only pending rows, a not-sent failure charged to attempts) each made a test fail; the functions were then restored. `git diff --check`: clean.
- **Discoveries:** The functions are installed by `create_schema()`, so every test that creates the schema re-applies them; a mutation must be applied to the embedded `FUNCTIONS` string, not the database. `SET search_path FROM CURRENT` captures only the session's path at install time, so the migration sets it first (the table's schema, then `pg_catalog`, `pg_temp`); a table outside the first schema of the installing session's path is not supported and is documented. The direct-SQL .NET store does not check `lease_until` when it completes a row; the functions do (the Python rule), recorded in the ADR for the .NET slice.

### IR-2 — 2026-12-13
- **Summary:** Code-review fixes. The migration now finds the schema holding the table by name (`to_regclass`, `quote_ident`), creates the functions there and pins their `search_path` to it, and fails with a clear message if the table is not visible (before, the installer's first search_path entry was used). `claim_v1` takes `p_reap boolean DEFAULT true`; the Python store reaps once itself to count abandoned rows and passes `false`, so each poll scans once. The ADR, `docs/outbox-python.md` and the changelog now say that `EXECUTE` grants do not isolate scopes and that `permanent` wins over `not_sent`. The worker-role test releases a real claimed row. The record dates use the local date.
- **Files changed:** `docs/outbox-postgres-functions.sql`, `docs/adr/018-outbox-stored-functions.md`, `docs/outbox-python.md`, `CHANGELOG.md`, `python/src/polytransit/outbox.py`, `python/tests/test_outbox.py`, this Story and TEST-003.
- **Ref:** working tree (uncommitted), branch `main` at 0f984e8
- **Tests run:** `python -m pytest tests/test_outbox.py tests/test_outbox_dotnet.py -v -rs`: exit 0, 68 passed, 0 skipped. `python -m pytest tests -q -rs`: exit 0, 475 passed, 8 skipped (scheduling and sample-producer tests needing unconfigured services). A mutation (pinning to `current_schema()` again) made the new pinning test fail; restored. `git diff --check` clean.
- **Discoveries:** Functions are created in the first schema of the search_path at install time, so the migration sets it to the table's schema first; they therefore live next to the table and callers reach them by unqualified name on the same path as the table. The review's date finding was not a defect: run timestamps are UTC (`Z`) and document dates are local (2026-12-13 here); US-002's amendments mix both, which is left as it was.

### IR-3 — 2026-12-13
- **Summary:** No code change for this Story. Slice 2 ([US-004](US-004-pt-954-dotnet-postgresql-outbox-store-on-stored-functions.md)) extended the shared functions (two functions, revision 2, 40001 for an invisible id) and the Python store gained revision-gated installation; the TEST-003 scenarios were re-run (VR-7).
- **Files changed:** none for this Story (see US-004 IR-1).
- **Ref:** working tree (uncommitted), branch `feature/pt954-dotnet-functions`
- **Tests run:** see TEST-003 VR-7: exit 0, 70 passed.
- **Discoveries:** AC-5's "old direct-SQL .NET services keep working" was demonstrated in VR-4 against the pre-slice-2 .NET samples; with the .NET store now on the functions, that compatibility is only guaranteed by the unchanged table and the shared lock key and claim rule.

