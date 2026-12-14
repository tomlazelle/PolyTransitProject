# Transactional outbox for TypeScript (PostgreSQL)

A service that writes to its database and then publishes can crash between the two, or find the broker down: the change committed and the message
is lost. The outbox stores the message **in the same PostgreSQL transaction as the change**; a dispatcher publishes committed messages afterwards and
retries until the broker confirms. This is the TypeScript counterpart of the [.NET outbox](outbox.md) and the [Python outbox](outbox-python.md) (ADR [004](adr/004-transactional-outbox.md),
[014](adr/014-outbox-storage-providers.md), [018](adr/018-outbox-stored-functions.md)); the wire message is identical to a normal `publish` / `send`, so no consumer changes.

> **What this is and is not.** Atomic: your business rows and the outbox row, because they share one PostgreSQL transaction. Not atomic: the database
> and the broker. The guarantee is **at-least-once**: a committed change eventually produces its message, possibly more than once, always under the
> same `messageId`. Use the consumer [inbox](idempotency.md) for effectively-once processing. There is deliberately **no HTTP enqueue**: a remote write
> to another database would break atomicity.

Needs the optional peer dependency `pg` (`npm install pg`, version 8). Supported database: PostgreSQL. Supported transport: any `MessageTransport` with `Events` (and `Commands` for
commands); tested with RabbitMQ.

## Use

```ts
import pg from "pg";
import { Messaging, OutboxDispatcher, PostgresOutboxStore, PostgresOutboxWriter, RabbitMqTransport } from "polytransit";

// --- the application (writes; never publishes) ---------------------------------------------------------------
const messaging = new Messaging({ applicationName: "orders", registryUrl: REGISTRY, amqpUrl: AMQP });   // the same declarations as for direct publishing
messaging.publishes("orders.order-submitted:1.0");
messaging.sends("billing.charge-card:1.0");
await messaging.loadContracts();                                  // validates against the registry; no broker connection

const writer = new PostgresOutboxWriter("orders", messaging);     // "orders" is the outbox scope (mandatory)
const client = await pool.connect();                              // YOUR transaction, on the business database
try {
  await client.query("BEGIN");
  await client.query("INSERT INTO orders ...", [...]);
  await writer.enqueueEvent(client, "orders.order-submitted", { orderId, total: 12.5 });
  await writer.enqueueCommand(client, "billing.charge-card", "billing", { orderId });
  await client.query("COMMIT");                                   // both exist, or neither does
} catch (e) {
  await client.query("ROLLBACK");
  throw e;
} finally {
  client.release();
}

// --- the worker (publishes; any number of instances) ---------------------------------------------------------
const store = new PostgresOutboxStore("orders", pool);            // or a connection string
await store.createSchema();                                       // once; in production apply docs/outbox-postgres.sql and docs/outbox-postgres-functions.sql instead
const dispatcher = new OutboxDispatcher(store, new RabbitMqTransport({ applicationName: "orders-worker", amqpUrl: AMQP }));
await dispatcher.start();
// ... on shutdown:
await dispatcher.stop();
```

`enqueueEvent` / `enqueueCommand` run the same preparation as `publish` / `send` up to the transport (`Messaging.prepareEvent` / `prepareCommand`): the contract
must be declared, the payload is validated (a bad message fails *your* transaction), and the envelope, correlation and trace headers are built and stored exactly as
they will go on the wire. Trace context is the caller's at enqueue time; the dispatcher republishes the stored headers unchanged. You may also build a message yourself
and call `writer.enqueue(client, message)`.

### Which connection, and why

`pg` has no "current transaction": a transaction is whatever you opened on one connection. So the writer takes **the `Client` or `PoolClient` that holds your
transaction**, never a `Pool` (a pool hands each query to any connection, which would commit the outbox row on its own: that is a dual write, and the writer throws a
`TypeError`). Check out one client, `BEGIN`, do your work and the enqueue on it, `COMMIT` or `ROLLBACK`, `release()`. An ORM or query builder works only if it lets you run a query on the raw `pg` client of its transaction; if it does not expose one, use plain `pg` for the unit of work. The outbox table must live in the **same database** as your business data; a connection to another database gives no atomicity and cannot be detected.

The writer also proves the transaction is open: it runs `SAVEPOINT`, which PostgreSQL only allows inside a transaction block, and `RELEASE`s it after the enqueue. Outside a
transaction nothing is written and `OutboxTransactionRequiredError` is thrown. If the enqueue itself fails (for example the functions are not installed), the writer rolls back to
its savepoint, so your transaction is still usable and you decide whether to roll back.

Pooling: the writer needs one connection per unit of work, held for its duration; size the pool for your concurrent transactions. The dispatcher's store uses short
queries and one short claim transaction per round, so a `Pool` with `max` of 3 to 5 is plenty, and it never holds a connection while publishing.

Rules the writer enforces before anything is stored:

| Situation | Result |
| --- | --- |
| The client has no active transaction | `OutboxTransactionRequiredError`; nothing is written |
| A `Pool` (not a client) is passed | `TypeError` |
| The contract is declared `validate: false` or not declared | `OutboxContractNotValidatedError`; nothing is written |
| The same prepared message is enqueued again | no-op (`enqueue` resolves `false`): a retried unit of work does not duplicate |
| A *different* message with the same message id, or the id is in another scope | `OutboxMessageConflictError`: messages are immutable once enqueued |
| The table or functions do not exist | `OutboxSchemaError` naming `createSchema()` and the migrations |
| A message with `ttlMs` or `persistent: false`, a non-UUID message id, or a NUL character in a header or body | `Error`; the table cannot store them |
| Empty scope | `Error` at construction |

## Dispatching

The dispatcher repeats: **claim** a bounded batch (`batchSize`, default 50) of due rows under a **lease** (`leaseMs`, default 60 s), **publish** each with its stored bytes and
message id (the broker confirm is success), **record** the result. Rows are claimed with `FOR UPDATE SKIP LOCKED` and a per-claim token, and the database clock decides every lease
and due time, so application hosts need no synchronised clocks. `start()` / `stop()` run the loop; `runOnce()` runs one round for tests or your own scheduler. A dispatcher that was
given a transport that is not ready starts it (retrying a transient start failure for `startupRetryTimeoutMs`) and stops it again in `stop()`. For RabbitMQ the dispatcher creates
an event's exchange on demand (`ensureEventRoute`), so a worker needs no knowledge of the contracts.

| Event | What happens |
| --- | --- |
| Broker confirms | Row becomes `sent` |
| Publish fails after reaching the broker (nack, unroutable, unknown outcome, command endpoint not found) | Next attempt after an exponential delay (`retryInitialDelayMs` 1 s, factor 2, up to `retryMaxDelayMs` 300 s); `last_error` records the neutral outcome; the attempt counts |
| Nothing left the process (broker unreachable, the neutral *not-sent* outcome) | Same backoff, but the attempt is **not** charged against `maxAttempts`, and its delay grows with the row's age: a long outage never poisons committed messages |
| A not-sent retry with `retryInitialDelayMs: 0` | Still waits at least one second, so a broker outage never turns into a tight claim loop |
| `maxAttempts` (default 10) reached | Row becomes **poison** (`failed`): kept, never retried automatically, logged as an error and counted in `stats.poisoned` |
| A command on a transport without `Commands` (or an event without `Events`) | Poison at once with an explicit `unsupported: ...` reason; never published as something else |
| Dispatcher crashes mid-batch | Its rows are reclaimed once the lease expires. The crashed attempt counts, so a record that keeps killing its dispatcher ends as poison; that poisoning is logged as an error and counted in `stats.poisoned` and `store.abandoned` |
| Crash after the confirm, before "sent" is recorded | The row is published again, same message id: the at-least-once duplicate |
| The lease expires while a publish is in flight | Another dispatcher may publish the row too; the first one's result is `lost` (`stats.lost`) and the message is published twice under one id. Keep `leaseMs` well above your confirm timeout |
| `stop()` mid-batch | Rows not yet handed to the transport are released at once without counting an attempt; the round in flight finishes (bounded by `shutdownTimeoutMs`) |
| The database fails while recording a result | The rest of the batch is released at once; the row whose result was lost is published again after its lease; the round is counted in `stats.roundErrors` and the loop keeps running |

## Operating it

| Need | How |
| --- | --- |
| Backlog and poison counts | `await store.counts()` -> `{ pending, sent, failed }` |
| Look at poison rows | `await store.listFailed()` |
| Retry a poison message after fixing the cause | `await store.requeueFailed(messageId)` |
| Drop a poison message (also unblocks its ordering key) | `await store.discardFailed(messageId)` |
| Retention | The dispatcher deletes sent rows older than `retentionMs` (7 days), checked every `purgeIntervalMs` (1 hour); `store.purgeSent(ms)` does it on demand |
| Dispatcher health | `dispatcher.stats` (`sent`, `retried`, `poisoned`, `lost`, `roundErrors`, `lastError`); alert on a growing `pending`, a rising `failed` and `roundErrors` |

Credentials: the application's role needs only `EXECUTE` on `polytransit_outbox_enqueue_v1` (plus its business tables); the worker's needs only `EXECUTE` on the dispatcher functions and
no DDL. The grant list is at the end of [outbox-postgres-functions.sql](outbox-postgres-functions.sql).

## One table, shared with .NET and Python

TypeScript uses the **same table** as the other SDKs, `polytransit_outbox` ([outbox-postgres.sql](outbox-postgres.sql)), and calls the **same versioned stored functions**
([outbox-postgres-functions.sql](outbox-postgres-functions.sql), ADR 018): the package carries no SQL against the table, and a test keeps its embedded copies of both scripts
identical to the files (and to the Python copy). Nothing creates tables implicitly: call `PostgresOutboxStore.createSchema()` once, or run both scripts as migrations so the
application role needs no DDL rights.

Rows are separated by the `owner` **scope**. TypeScript requires a non-empty scope (at most 200 characters). A worker claims only rows of its own scope, with the .NET claim rule, so mixed
deployments are safe: a TypeScript worker honours the **ordering keys** a .NET writer sets (a keyed row waits while an earlier row of its key is not `sent`, and a poison row blocks its key until
an operator decides), and a .NET worker publishes TypeScript rows like its own.

* **Never give two services of different SDKs the same scope name** unless you mean them to share one outbox. Nothing registers who owns a scope, so a collision is not detected and either worker
  would publish the other's rows through its own broker credential.
* **Message ids are unique across the whole table**: the same id under another scope, or with different content, is an `OutboxMessageConflictError`.
* **TypeScript does not write ordering keys.** If you need ordered delivery per key, use the .NET writer.
* **The `contract` column holds the contract name only** (as .NET writes it); the version travels in the `x-contract-version` header.
* **Registry validation is required.** `enqueueEvent` and `enqueueCommand` refuse a contract declared with `validate: false`, or not declared, because the worker republishes the stored bytes and
  does not re-validate them, and several publishers can share one scope. Only a message you prepared yourself and pass to `writer.enqueue()` bypasses this check.
* **Failure accounting is the functions' rule**, shared with Python and the .NET PostgreSQL store: a not-sent outcome is not charged against `maxAttempts`. The other .NET stores (SQL Server, MongoDB, RavenDB) still charge an outage.

## What is not here

At-least-once only. TypeScript has no ordering keys on the write side, no request/reply through the outbox, no automatic poison replay, and only PostgreSQL (no SQL Server, MongoDB or RavenDB). The cloud transports
have no TypeScript adapter yet; the dispatcher works with any `MessageTransport`, so it will dispatch through them when they exist.

## Tests

`typescript/test/outbox.test.ts` runs against real PostgreSQL and RabbitMQ (the Compose stack; set `POLYTRANSIT_POSTGRES_URL`, `POLYTRANSIT_AMQP_URL` and, for the end-to-end tests,
`POLYTRANSIT_REGISTRY_URL`): commit and rollback with business data, refusal outside a transaction and for a pool, immutable idempotent enqueue, a transaction that survives a failed enqueue,
retry and poison, outage accounting, unsupported commands, lease expiry with reclaim and fencing, crash-to-poison, a lost result, concurrent dispatchers that never overlap, ordering keys written
as a .NET writer does, scope isolation, retention, the background loop and its shutdown, a database outage inside the loop, and events and commands delivered to real consumers. Without the
environment variables the service tests are skipped, which is not evidence. The cross-SDK tests that run the .NET `Outbox.Writer` and `Outbox.Worker` samples against Python
are not repeated for TypeScript or Go: the shared stored functions and table are what they exercise.
