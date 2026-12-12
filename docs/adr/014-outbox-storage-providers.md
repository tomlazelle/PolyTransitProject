# ADR 014: Standalone outbox with pluggable storage providers

Status: accepted (PT-710, #106). Extends [ADR 004](004-transactional-outbox.md). Follow-ups: PT-711 (PostgreSQL behind these contracts), PT-712 (standalone
dispatcher host), PT-713 SQL Server, PT-714 MongoDB, PT-715 RavenDB, PT-716 (shared conformance suite).

## Context

ADR 004 shipped the outbox for PostgreSQL only, and the application API (`IPostgresOutbox.EnqueueAsync(NpgsqlTransaction, ...)`) names the database. Switching
persistence technology would mean rewriting every call site, and `IOutboxStore` mixed nothing of the write side, so a new database had no defined contract.

## Decision

**Storage provider is not transport.** The outbox only stores prepared canonical messages. The dispatcher publishes them through `IMessageTransport`, exactly as before.
A provider never talks to the broker.

**Three roles** (all in `PolyTransit.Abstractions`, namespace `PolyTransit.Outbox`):

| Role | Type | Used by |
| --- | --- | --- |
| Application API | `IMessageOutbox` (`EnqueueAsync`, `EnqueueSendAsync`) | your business code |
| Transactional write | `IOutboxWriter` (`Provider`, `Scope`, `CanJoin`, `WriteAsync`) | `MessageOutbox` |
| Dispatcher side | `IOutboxStore` (claim, mark sent/retry/failed, release, purge, requeue, discard; unchanged, plus `Scope`) | the dispatcher, operators |

`MessageOutbox` (in `PolyTransit.Client`) runs the normal publish pipeline up to the transport (`MessagePublisher.Prepare`: registration, contract validation,
envelope, headers) and hands the result to the writer. It never opens, commits or rolls back a transaction.

**Opaque transactions.** `IMessageOutbox` takes the transaction as `object`: an `NpgsqlTransaction`, a SQL Server transaction, a MongoDB session, a RavenDB
session. PolyTransit does not assume `DbTransaction`. The writer decides with `CanJoin` and `MessageOutbox` calls it first, so a foreign transaction fails with
`OutboxTransactionMismatchException` before the message is prepared or anything is written. A writer must never commit, roll back, or fall back to a separate
transaction: that would silently remove atomicity. No distributed transactions are used or implied.

**Registration.** `MessagingOptions.UseOutbox(b => b.UseProvider(storeFactory, writerFactory), configure)` registers `IMessageOutbox`, the dispatcher and
`OutboxOptions`. Provider packages wrap it (`UseOutboxPostgres`). Rules, enforced at registration or at host start:

* exactly one provider; calling `UseOutbox` twice or `UseProvider` twice throws;
* `UseOutbox` without a provider throws;
* `OutboxOptions` are validated at registration;
* writer and store are singletons and must have the same `Scope`, checked when the host starts (a mismatch would store messages nothing dispatches);
* without `UseOutbox` nothing outbox-related is registered, started or connected to. Plain publish and consume have no database dependency.

**Scope (logical outbox ownership).** Every writer and store carries a scope string (default `""`, so existing single-application databases keep working).
All store operations, including claims, ordering-key checks, purge, requeue and discard, see only rows of their own scope, so two applications sharing a database
cannot claim, purge or unblock each other's messages, and the same ordering key in two scopes does not block across them. PostgreSQL stores it in an `owner` column
(added idempotently to existing tables).

## Process roles (PT-712)

`OutboxOptions.Mode` is `Combined` (default), `WriterOnly` or `DispatcherOnly`, so an application can commit outbox rows without running a dispatcher and an independent
worker can deliver them. A worker serves one scope on the same storage, declares no message types (the dispatcher creates the event route before publishing, as the scheduler
worker does) and adds no algorithms: claiming, retries, poison, retention and confirms stay in the core dispatcher. Ingestion is only ever the application's local transaction;
an HTTP enqueue service would write to a different database and break atomicity, so none is offered.

## Guarantees every provider must keep

* **Atomicity** only between the business writes and the outbox record in the same local transactional resource. The database and the broker are not atomic.
* **At-least-once.** The same `messageId` may be delivered more than once (a crash between the broker confirm and the "sent" mark). Consumers deduplicate with the inbox.
* **Claims are exclusive** for the lease; a result can only be recorded by the holder of the claim token (Mark/Release return false otherwise).
* **Ordering keys:** rows of one key are published one at a time in write order; a later row waits while an earlier row of its key is pending or failed. Providers whose
  engine cannot give a monotonic write order per key must document the weaker guarantee, or reject ordering keys; they must not accept one and ignore it.
* **Poison records:** after `MaxAttempts` a row becomes `Failed`, is kept, blocks its ordering key, and is only moved by `RequeueFailedAsync` / `DiscardFailedAsync`.
* **Idempotent retries:** the stored envelope and headers are replayed unchanged; the original contract identity survives.
* **Locking:** provider-specific (PostgreSQL `FOR UPDATE SKIP LOCKED` plus leases; others may use findAndModify or optimistic concurrency) but the observable
  behaviour above is not negotiable.

## Unsupported capabilities

A provider that cannot meet a guarantee must say so in its documentation and fail at registration, not degrade quietly. Examples: a store without per-key write
order rejects ordering keys; a store that cannot enlist in the application's transaction type does not offer `CanJoin` for it.

## Testing

`FakeOutbox` in the unit tests is the reference in-memory provider (commit-only visibility, exclusive scoped claims, per-key ordering). The reusable
conformance suite that every real provider runs is PT-716; this ADR is its specification.

## Consequences

* Existing code keeps working: `IPostgresOutbox` and `UseOutboxPostgres(connectionString, configure, createSchema)` are unchanged; `IMessageOutbox` is registered next to them.
* `IOutboxStore` gains `Scope` as a default interface member returning `OutboxScopes.Default`, so existing stores keep compiling and keep single-outbox behaviour.
* `OutboxEnqueueOptions` moved to `PolyTransit.Outbox` (type-forwarded from the PostgreSQL assembly). Calling `UseOutbox` twice now throws.
* The PostgreSQL table gains an `owner` column; the library adds it on first use, and the migration SQL in `docs/outbox-postgres.sql` includes the `ALTER`.
