---
id: TEST-005
title: PT-954 .NET not-sent accounting verification
purpose: Verify that a broker outage is not charged in the .NET PostgreSQL outbox and nothing else changed.
status: Draft
created: 2026-12-14
updated: 2026-12-14
---

# TEST-005 — PT-954 .NET not-sent accounting verification

## References
### Derived From
- [US-005](../../Stories/US-005-pt-954-dotnet-dispatcher-not-sent-accounting.md).
### Related To
- [TEST-004](TEST-004-pt-954-dotnet-store-on-stored-functions-verification.md).

## Repository Context
Inspected `OutboxBatchPublisher`, `IOutboxStore`, the stores' decorators in the tests, `PublishOutcomeClassifier` and Python's `classify_publish_outcome`.

## Test Scenarios
- AC-1: `A_long_broker_outage_never_poisons_committed_messages_but_other_failures_still_do` and `A_failing_broker_is_retried_with_the_same_message_id_until_it_confirms` (Testcontainers PostgreSQL).
- AC-2: `OutboxModeTests.A_broker_outage_is_not_charged_only_by_a_store_that_refunds_it` and `A_missing_destination_is_never_refunded_even_by_a_store_that_refunds_outages`.
- AC-3: `dotnet test dotnet/PolyTransit.slnx -c Release`; `python -m pytest tests/test_outbox.py tests/test_outbox_dotnet.py` and `python -m pytest tests` against the rebuilt compose `outbox` services.

## Verification Runs
### VR-1 — 2026-12-14T06:06:24Z
- **Story:** US-005
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-1, AC-2, AC-3
- **Command:** `dotnet test dotnet/PolyTransit.slnx -c Release`
- **Exit code:** 0
- **Environment:** Linux, .NET 10; PostgreSQL via Testcontainers; the 8 skipped tests need real AWS or Azure namespaces
- **Performed by:** agent (Claude Code)
- **Observed:** Client.Tests 487, ContractRegistry.Tests 366, RabbitMQ.Tests 37, AwsSnsSqs.Tests 18, AzureServiceBus.Tests 15, IntegrationTests 500 passed and 8 skipped (cloud). Includes the outage test (the row stays pending with at most one counted attempt after five or more outage publishes while the rejected and missing-destination rows poison with 3 attempts), the refunding and non-refunding store cases, and the existing outbox suites. The `TracingTests` secret check now looks for the whole card number instead of the bare `4111`, which random hex trace ids could match.
- **Evidence:** [log](evidence/TEST-005-VR-1-dotnet.log)

### VR-2 — 2026-12-14T06:21:03Z
- **Story:** US-005
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-3
- **Command:** `python -m pytest tests/test_outbox.py tests/test_outbox_dotnet.py -v -rs` (from `python/`, with PostgreSQL, RabbitMQ, registry and the outbox writer/worker variables set)
- **Exit code:** 0
- **Environment:** Linux, Python 3.14.4; PostgreSQL 17, RabbitMQ 4, the registry and the .NET outbox samples rebuilt from this tree via `docker compose --profile outbox up --build`
- **Performed by:** agent (Claude Code)
- **Observed:** 70 passed, 0 skipped; the cross-SDK tests pass in both directions against the rebuilt samples. Re-run after the cross-SDK test was changed to wait for the .NET worker to record "sent" (a CI race found on this PR: the consumer had the message before the row was marked).
- **Evidence:** [log](evidence/TEST-005-VR-2-python-outbox.log)

### VR-3 — 2026-12-14T06:12:49Z
- **Story:** US-005
- **Kind:** automated
- **Result:** passed
- **Criteria:** AC-3
- **Command:** `python -m pytest tests -q -rs` (from `python/`, same environment plus broker pause/restart variables)
- **Exit code:** 0
- **Environment:** as VR-2
- **Performed by:** agent (Claude Code)
- **Observed:** 477 passed, 8 skipped (scheduling and sample-producer tests needing unconfigured services).
- **Evidence:** [log](evidence/TEST-005-VR-3-python-suite.log)
