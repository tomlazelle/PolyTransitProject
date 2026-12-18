# User Stories

User stories with observable acceptance criteria, traceable to requirements.

<!-- sdlc:generated:start -->
## Documents

| ID | Document | Purpose | Status | Delivery |
|---|---|---|---|---|
| US-001 | [PT-950 SDK transport feature parity matrix](US-001-pt-950-sdk-transport-feature-parity-matrix.md) | Make SDK capabilities and their verification evidence explicit across transports. | Draft | Verified |
| US-002 | [PT-920 Python transactional PostgreSQL outbox](US-002-pt-920-python-transactional-postgresql-outbox.md) | Commit Python messages with business data and dispatch reliably after commit. | Draft | Verified |
| US-003 | [PT-954 Outbox PostgreSQL stored functions and Python as first caller](US-003-pt-954-outbox-postgresql-stored-functions.md) | Implement the outbox operations once as versioned PostgreSQL functions that the Python store calls. | Draft | Verified |
| US-004 | [PT-954 .NET PostgreSQL outbox store on the stored functions](US-004-pt-954-dotnet-postgresql-outbox-store-on-stored-functions.md) | Make the .NET PostgreSQL outbox store call the shared versioned functions instead of carrying its own SQL. | Draft | Verified |
| US-005 | [PT-954 .NET dispatcher not-sent accounting](US-005-pt-954-dotnet-dispatcher-not-sent-accounting.md) | Make a broker outage not count against MaxAttempts in the .NET PostgreSQL outbox, as in Python. | Draft | Verified |
| US-006 | [Coffee shop sample runs with curl only](US-006-coffee-shop-sample-runs-with-curl-only.md) | Let a developer start the coffee-shop sample with Docker and verify it end to end using only curl, with no Python or other runtime installed. | Draft | Not Started |

## Relationships

| Source | Relationship | Target |
|---|---|---|
| [US-001](US-001-pt-950-sdk-transport-feature-parity-matrix.md) | Related To | [releasing.md](../docs/releasing.md) |
| [US-001](US-001-pt-950-sdk-transport-feature-parity-matrix.md) | Related To | [transports.md](../docs/transports.md) |
| [US-001](US-001-pt-950-sdk-transport-feature-parity-matrix.md) | Supporting Artifacts | [TEST-001](../Artifacts/tests/TEST-001-pt-950-parity-matrix-validation.md) |
| [US-002](US-002-pt-920-python-transactional-postgresql-outbox.md) | Related To | [US-001](US-001-pt-950-sdk-transport-feature-parity-matrix.md) |
| [US-002](US-002-pt-920-python-transactional-postgresql-outbox.md) | Supporting Artifacts | [TEST-002](../Artifacts/tests/TEST-002-pt-920-python-outbox-verification.md) |
| [US-003](US-003-pt-954-outbox-postgresql-stored-functions.md) | Related To | [US-002](US-002-pt-920-python-transactional-postgresql-outbox.md) |
| [US-003](US-003-pt-954-outbox-postgresql-stored-functions.md) | Supporting Artifacts | [TEST-003](../Artifacts/tests/TEST-003-pt-954-outbox-stored-functions-verification.md) |
| [US-004](US-004-pt-954-dotnet-postgresql-outbox-store-on-stored-functions.md) | Related To | [US-002](US-002-pt-920-python-transactional-postgresql-outbox.md) |
| [US-004](US-004-pt-954-dotnet-postgresql-outbox-store-on-stored-functions.md) | Related To | [US-003](US-003-pt-954-outbox-postgresql-stored-functions.md) |
| [US-004](US-004-pt-954-dotnet-postgresql-outbox-store-on-stored-functions.md) | Supporting Artifacts | [TEST-004](../Artifacts/tests/TEST-004-pt-954-dotnet-store-on-stored-functions-verification.md) |
| [US-005](US-005-pt-954-dotnet-dispatcher-not-sent-accounting.md) | Related To | [US-003](US-003-pt-954-outbox-postgresql-stored-functions.md) |
| [US-005](US-005-pt-954-dotnet-dispatcher-not-sent-accounting.md) | Related To | [US-004](US-004-pt-954-dotnet-postgresql-outbox-store-on-stored-functions.md) |
| [US-005](US-005-pt-954-dotnet-dispatcher-not-sent-accounting.md) | Supporting Artifacts | [TEST-005](../Artifacts/tests/TEST-005-pt-954-dotnet-not-sent-accounting-verification.md) |
<!-- sdlc:generated:end -->

## Open Questions

- None yet.
