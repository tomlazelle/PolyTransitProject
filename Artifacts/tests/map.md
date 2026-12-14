# Tests

Test plans and verification reports.

<!-- sdlc:generated:start -->
## Documents

| ID | Document | Purpose | Status |
|---|---|---|---|
| TEST-001 | [PT-950 parity matrix validation](TEST-001-pt-950-parity-matrix-validation.md) | Verify capability coverage, evidence integrity and matrix maintenance gates. | Draft |
| TEST-002 | [PT-920 Python outbox verification](TEST-002-pt-920-python-outbox-verification.md) | Verify transactional enqueue, durable scoped dispatch and canonical delivery. | Draft |
| TEST-003 | [PT-954 Outbox stored functions verification](TEST-003-pt-954-outbox-stored-functions-verification.md) | Verify the versioned outbox functions, their permissions and the Python store that calls them. | Draft |
| TEST-004 | [PT-954 .NET store on stored functions verification](TEST-004-pt-954-dotnet-store-on-stored-functions-verification.md) | Verify the .NET PostgreSQL outbox store through the shared functions and against the Python outbox. | Draft |
| TEST-005 | [PT-954 .NET not-sent accounting verification](TEST-005-pt-954-dotnet-not-sent-accounting-verification.md) | Verify that a broker outage is not charged in the .NET PostgreSQL outbox and nothing else changed. | Draft |

## Relationships

| Source | Relationship | Target |
|---|---|---|
| [TEST-001](TEST-001-pt-950-parity-matrix-validation.md) | Derived From | [US-001](../../Stories/US-001-pt-950-sdk-transport-feature-parity-matrix.md) |
| [TEST-001](TEST-001-pt-950-parity-matrix-validation.md) | Related To | [transports.md](../../docs/transports.md) |
| [TEST-001](TEST-001-pt-950-parity-matrix-validation.md) | Supporting Artifacts | [ci.yml](../../.github/workflows/ci.yml) |
| [TEST-002](TEST-002-pt-920-python-outbox-verification.md) | Derived From | [US-002](../../Stories/US-002-pt-920-python-transactional-postgresql-outbox.md) |
| [TEST-002](TEST-002-pt-920-python-outbox-verification.md) | Related To | [tests](../../python/tests) |
| [TEST-002](TEST-002-pt-920-python-outbox-verification.md) | Supporting Artifacts | [protocol.md](../../docs/protocol.md) |
| [TEST-003](TEST-003-pt-954-outbox-stored-functions-verification.md) | Derived From | [US-003](../../Stories/US-003-pt-954-outbox-postgresql-stored-functions.md) |
| [TEST-003](TEST-003-pt-954-outbox-stored-functions-verification.md) | Related To | [TEST-002](TEST-002-pt-920-python-outbox-verification.md) |
| [TEST-004](TEST-004-pt-954-dotnet-store-on-stored-functions-verification.md) | Derived From | [US-004](../../Stories/US-004-pt-954-dotnet-postgresql-outbox-store-on-stored-functions.md) |
| [TEST-004](TEST-004-pt-954-dotnet-store-on-stored-functions-verification.md) | Related To | [TEST-003](TEST-003-pt-954-outbox-stored-functions-verification.md) |
| [TEST-005](TEST-005-pt-954-dotnet-not-sent-accounting-verification.md) | Derived From | [US-005](../../Stories/US-005-pt-954-dotnet-dispatcher-not-sent-accounting.md) |
| [TEST-005](TEST-005-pt-954-dotnet-not-sent-accounting-verification.md) | Related To | [TEST-004](TEST-004-pt-954-dotnet-store-on-stored-functions-verification.md) |
<!-- sdlc:generated:end -->

## Open Questions

- None yet.
