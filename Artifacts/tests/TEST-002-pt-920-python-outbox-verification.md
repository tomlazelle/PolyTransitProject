---
id: TEST-002
title: PT-920 Python outbox verification
purpose: Verify transactional enqueue, durable scoped dispatch and canonical delivery.
status: Draft
created: 2026-12-13
updated: 2026-12-14
---

# TEST-002 — PT-920 Python outbox verification

## References
### Derived From
- [US-002](../../Stories/US-002-pt-920-python-transactional-postgresql-outbox.md).
### Related To
- [Python tests](../../python/tests).
### Supporting Artifacts
- [Canonical protocol](../../docs/protocol.md).

## Repository Context
Inspected Python message preparation, transport contracts, PostgreSQL inbox integration, .NET outbox schema and scoped worker behavior, Compose services and CI Python commands. Live cloud environments are outside this slice.

## Test Scenarios
- AC-1: unit tests compare direct and prepared canonical messages, validation failure, correlation/trace and broker-free preparation.
- AC-2: real PostgreSQL commit/rollback with business data, outside-transaction rejection, immutable duplicate conflict, fresh connections.
- AC-3: real concurrent workers, owner isolation, lease expiry/reclaim and fenced completion/failure.
- AC-4: durable retry/poison, unknown publish identity preservation, cancellation recovery, sent retention, unsupported transport and RabbitMQ event/command delivery.
- AC-5: Python suite with PostgreSQL and RabbitMQ plus relevant existing integration services; matrix validation and focused validator suite; documentation review.

Commands: `python -m pytest python/tests/test_outbox.py -v`, `python -m pytest python/tests -q` with service environment variables, `python3 tools/check_feature_matrix.py`, `python3 -m unittest discover -s tools/tests -p 'test_feature_matrix.py' -v`, `git diff --check`. Interpreter may be a task-specific virtual environment. Integration services must be real Docker services; skips are not evidence for required outbox criteria.

## Verification Runs
### VR-1 — 2026-12-14T03:31:11Z
- **Story:** US-002
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-1, AC-2, AC-3, AC-4
- **Command:** `python -m pytest tests/test_outbox.py -v` (from `python/`, with POLYTRANSIT_POSTGRES_URL, POLYTRANSIT_AMQP_URL set)
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; PostgreSQL 17 and RabbitMQ 4 from `docker compose` on localhost
- **Performed by:** agent (Claude Code)
- **Observed:** 49 passed, 0 skipped. Covers broker-free preparation equal to direct publish, validation, correlation and trace capture (AC-1); commit/rollback with business data on fresh connections, outside-transaction refusal, idempotent and conflicting duplicates (AC-2); concurrent non-overlapping claims, scope isolation, lease expiry, reclaim and fencing, crash-to-poison (AC-3); retry/poison, outage not poisoning, unknown-outcome identity and bytes, cancellation recovery, retention, unsupported command capability, and event/command delivery through RabbitMQ to real consumers (AC-4).
- **Evidence:** [log](evidence/TEST-002-VR-1-outbox.log)

### VR-2 — 2026-12-14T03:31:16Z
- **Story:** US-002
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-5
- **Command:** `python -m pytest tests -q -rs` (from `python/`, with PostgreSQL, RabbitMQ, registry and broker pause/restart variables set)
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; PostgreSQL 17, RabbitMQ 4 and the contract registry built from this tree, via `docker compose`
- **Performed by:** agent (Claude Code)
- **Observed:** 456 passed, 8 skipped in 80s. The skips need the .NET sample producer or the scheduling gateway (not configured); no outbox test was skipped. Existing core messaging tests (publish semantics, commands, requests, inbox, tracing) pass unchanged after the shared-preparation refactor.
- **Evidence:** [log](evidence/TEST-002-VR-2-python-suite.log)

### VR-3 — 2026-12-14T03:32:36Z
- **Story:** US-002
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-5
- **Command:** `python3 tools/check_feature_matrix.py && python3 -m unittest discover -s tools/tests -p 'test_feature_matrix.py' -v && git diff --check`
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; local working tree
- **Performed by:** agent (Claude Code)
- **Observed:** Matrix valid (12 rows, 132 cells, documentation current); 22 validator tests passed; no whitespace errors.
- **Evidence:** [log](evidence/TEST-002-VR-3-matrix.log)

### VR-4 — 2026-12-14T03:32:44Z
- **Story:** US-002
- **Kind:** manual
- **Result:** passed
- **Criteria:** AC-5
- **Environment:** Linux; local working tree (documents read, nothing executed)
- **Performed by:** agent (Claude Code)
- **Observed:** Read `docs/outbox-python.md` and `docs/feature-matrix.json`. The guide states at-least-once semantics and that the Python table is isolated from the .NET outbox ("Isolation, not interoperability"). The matrix marks python/rabbitmq outbox `native` with test evidence `python/tests/test_outbox.py`, and python/azure-service-bus and python/aws-sns-sqs outbox remain `unsupported` with real-cloud status `not-recorded`, so no cloud support is claimed.
