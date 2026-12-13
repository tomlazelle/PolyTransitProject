# Outbox storage-provider conformance suite

Every outbox storage provider (PostgreSQL today; SQL Server, MongoDB and RavenDB next) must pass one shared suite, so changing providers never changes
transactional or delivery semantics. The decision record is [ADR 014](adr/014-outbox-storage-providers.md). The suite lives in
`dotnet/tests/PolyTransit.Outbox.Conformance` and is an **acceptance gate**: a provider is not merged until its test project subclasses it and passes.

## What it proves (against the real database)

| Area | Tests |
| --- | --- |
| Atomicity | commit shows the business row and the message together; rollback removes both; the writer never commits or rolls back the caller's transaction |
| Transaction participation | a foreign object, and a transaction on a **different database**, are rejected with `OutboxTransactionMismatchException` and nothing is written |
| Identity and envelope | a repeated message id never gives two deliverable rows; headers, body (Unicode, 200 KB), endpoint and ordering key survive byte for byte; every attempt keeps the stored id |
| Ownership | scopes never see, claim, resolve, requeue, discard or purge each other's messages; the same ordering key in two scopes does not interact |
| Ordering | one row per key at a time in write order; a poison predecessor blocks its key until requeued or discarded; other keys are never held back (or, for a provider without ordering, `NotSupportedException`) |
| Claims and leases | exclusive claims; lease expiry reclaims and counts the attempt; stale holders are fenced by the claim token; six concurrent dispatchers never share a row; shutdown release refunds or keeps the attempt |
| Retries and poison | retries with the same id; `MaxAttempts` makes poison; requeue resets, discard removes; a crash loop becomes poison without being published |
| Retention | only old `sent` rows are purged, never pending or failed |
| Failure semantics | broker outage recovers; an unknown publish outcome and a crash after the broker confirm but before mark-sent are delivered **again with the same id**. The suite asserts at-least-once and fails an exactly-once claim |

Dispatch in these tests uses the real `OutboxBatchPublisher` with a stand-in transport: persistence is never the broker. The end-to-end RabbitMQ recovery tests
(`OutboxEndToEndTests`) stay in the integration project and also run against PostgreSQL.

## Adding a provider

1. Reference `PolyTransit.Outbox.Conformance` from the provider's test project and start a real database (Testcontainers, as the PostgreSQL tests do).
2. Subclass `OutboxProviderConformanceTests` and implement `CreateHarnessAsync()`, returning an `IOutboxProviderHarness`:

   | Hook | Purpose |
   | --- | --- |
   | `OpenSession(scope)` | store + writer of the provider for one scope, on shared storage |
   | `BeginAsync()` | a business transaction (`IOutboxUnitOfWork`): `Transaction` is what applications pass to `IMessageOutbox`; add a business row; commit; roll back |
   | `BeginOtherResourceAsync()` | a transaction on a different database of the same technology; it must return one unless the harness sets `OtherResourceUnsupported` (a documented waiver) |
   | `BusinessRowExistsAsync`, `GetStateAsync`, `GetAttemptsAsync` | inspect committed state by message id |
   | `IsDuplicateRejection(ex)` | recognise the provider's own refusal of a repeated message id (PostgreSQL: unique violation); any other exception fails the test |
   | `SupportsOrderingKeys` | false only for a provider that cannot guarantee write order per key; the suite then requires `NotSupportedException` |
   | dispose | drop what the harness created |

3. Override `ShortLease` / `LeaseGrace` if the database clock is coarse.
4. Run it in CI: `dotnet test dotnet/PolyTransit.slnx` already includes it (the runs are `PostgresOutboxConformanceTests`, `SqlServerOutboxConformanceTests`, `MongoDbOutboxConformanceTests` and `RavenDbOutboxConformanceTests`).

Documented **capability exceptions** are the only allowed gaps: no ordering keys (rejected, not ignored) and no second resource to test (`OtherResourceUnsupported`). A waived test returns early and is reported as passed, so each waiver must be visible in the provider's docs and reviewed.
Anything weaker than the guarantees in ADR 014 is a failure, not an exception.
