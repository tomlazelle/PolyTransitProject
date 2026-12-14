---
id: TEST-004
title: PT-954 .NET store on stored functions verification
purpose: Verify the .NET PostgreSQL outbox store through the shared functions and against the Python outbox.
status: Draft
created: 2026-12-13
updated: 2026-12-13
---

# TEST-004 — PT-954 .NET store on stored functions verification

## References
### Derived From
- [US-004](../../Stories/US-004-pt-954-dotnet-postgresql-outbox-store-on-stored-functions.md).
### Related To
- [TEST-003](TEST-003-pt-954-outbox-stored-functions-verification.md) — the functions and the Python store.

## Repository Context
Inspected `PostgresOutboxStore`, the Postgres conformance harness, `OutboxTests`, the shared dispatcher and `IOutboxStore`, the compose outbox samples. Real PostgreSQL via Testcontainers and compose; RabbitMQ and the registry via compose.

## Test Scenarios
- AC-1: `PostgresOutboxConformanceTests`, `OutboxTests`, `OutboxEndToEndTests` (Testcontainers PostgreSQL).
- AC-2: `A_writer_role_with_only_execute_on_enqueue_and_a_worker_role_with_only_execute_on_the_dispatcher_functions_work`.
- AC-3: `A_database_without_the_functions_names_the_migration`.
- AC-4: `The_embedded_functions_match_the_shared_functions_file` and the Python `test_the_python_functions_are_the_migration_script`.
- AC-5: `python/tests/test_outbox_dotnet.py` against the rebuilt compose `outbox` services.
- AC-6: `dotnet test dotnet/PolyTransit.slnx -c Release` and `python -m pytest tests -q -rs`.

Commands as listed. Skips are not evidence.

## Verification Runs
### VR-1 — 2026-12-14T05:26:36Z
- **Story:** US-004
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-1, AC-2, AC-3, AC-4, AC-6
- **Command:** `dotnet test dotnet/PolyTransit.slnx -c Release` (from the repository root)
- **Exit code:** 0
- **Environment:** Linux, .NET 10; PostgreSQL via Testcontainers and the other integration fixtures via Docker; the 8 skipped tests need real AWS or Azure namespaces
- **Performed by:** agent (Claude Code)
- **Observed:** all projects passed: Client.Tests 484, ContractRegistry.Tests 366, RabbitMQ.Tests 37, AwsSnsSqs.Tests 18, AzureServiceBus.Tests 15, IntegrationTests 499 passed and 8 skipped (cloud). That includes the Postgres outbox conformance suite, `OutboxTests` and `OutboxEndToEndTests` through the functions (AC-1); the EXECUTE-only application and worker roles, who cannot read the table (AC-2); a table without the functions naming the migration for insert and claim, with its test schema dropped afterwards (AC-3); the C# `Functions` constant equal to `docs/outbox-postgres-functions.sql` and creating the schema leaving a newer revision alone (AC-4); and no regression elsewhere in the .NET solution (AC-6).
- **Evidence:** [log](evidence/TEST-004-VR-1-dotnet.log)

### VR-2 — 2026-12-14T05:24:45Z
- **Story:** US-004
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-4, AC-5
- **Command:** `python -m pytest tests/test_outbox.py tests/test_outbox_dotnet.py -v -rs` (from `python/`, with PostgreSQL, RabbitMQ, registry and the outbox writer/worker variables set)
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; PostgreSQL 17, RabbitMQ 4, the registry and the .NET outbox sample writer and worker **rebuilt from this tree** (they call the functions) via `docker compose --profile outbox up --build`
- **Performed by:** agent (Claude Code)
- **Observed:** 70 passed, 0 skipped. The .NET sample writer feeds a Python worker and a Python writer feeds the .NET sample worker with original message ids and bytes, keyed rows in order and scopes isolated (AC-5); the embedded Python `FUNCTIONS` equals the shared file, a build with an older revision leaves newer functions alone, and an id committed after a REPEATABLE READ snapshot raises a serialization failure instead of a conflict (AC-4).
- **Evidence:** [log](evidence/TEST-004-VR-2-python-outbox.log)

### VR-3 — 2026-12-14T05:25:01Z
- **Story:** US-004
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-6
- **Command:** `python -m pytest tests -q -rs` (from `python/`, same environment plus broker pause/restart variables)
- **Exit code:** 0
- **Environment:** as VR-2
- **Performed by:** agent (Claude Code)
- **Observed:** 477 passed, 8 skipped in 94s (scheduling and sample-producer tests needing unconfigured services); no outbox test skipped.
- **Evidence:** [log](evidence/TEST-004-VR-3-python-suite.log)

