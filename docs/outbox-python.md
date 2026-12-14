# Transactional outbox for Python (PostgreSQL)

A service that writes to its database and then publishes can crash between the two, or find the broker down: the change committed and the message
is lost. The outbox stores the message **in the same PostgreSQL transaction as the change**; a dispatcher publishes committed messages afterwards and
retries until the broker confirms. This is the Python counterpart of the [.NET outbox](outbox.md) (ADR [004](adr/004-transactional-outbox.md),
[014](adr/014-outbox-storage-providers.md)); the wire message is identical to a normal `publish` / `send`, so no consumer changes.

> **What this is and is not.** Atomic: your business rows and the outbox row, because they share one PostgreSQL transaction. Not atomic: the database
> and the broker. The guarantee is **at-least-once**: a committed change eventually produces its message, possibly more than once, always under the
> same `messageId`. Use the consumer [inbox](idempotency.md) for effectively-once processing. There is deliberately **no HTTP enqueue**: a remote write
> to another database would break atomicity.

Needs `pip install polytransit[postgres]` (asyncpg). Supported database: PostgreSQL. Supported transport: any `MessageTransport` with `EVENTS` (and `COMMANDS`
for commands); tested with RabbitMQ.

## Use

```python
import asyncpg
from polytransit import Messaging, OutboxDispatcher, OutboxOptions, PostgresOutboxStore, PostgresOutboxWriter, RabbitMqTransport

# --- the application (writes; never publishes) ---------------------------------------------------------------
messaging = Messaging("orders", registry_url=REGISTRY, amqp_url=AMQP)      # the same declarations as for direct publishing
messaging.publishes("orders.order-submitted:1.0")
messaging.sends("billing.charge-card:1.0")
await messaging.load_contracts()                                           # validates against the registry; no broker connection

writer = PostgresOutboxWriter("orders", messaging)                         # "orders" is the outbox scope (mandatory)
async with pool.acquire() as conn, conn.transaction():                     # YOUR transaction, on the business database
    await conn.execute("INSERT INTO orders ...", ...)
    await writer.enqueue_event(conn, "orders.order-submitted", {"orderId": ..., "total": 12.5})
    await writer.enqueue_command(conn, "billing.charge-card", "billing", {"orderId": ...})
# commit: both exist, or neither does

# --- the worker (publishes; any number of instances) ---------------------------------------------------------
store = PostgresOutboxStore("orders", pool=pool)                           # or a dsn
await store.create_schema()                                                # once; in production apply docs/outbox-python-postgres.sql instead
async with OutboxDispatcher(store, RabbitMqTransport("orders-worker", AMQP), OutboxOptions()):
    await stop_event.wait()
```

`enqueue_event` / `enqueue_command` run the same preparation as `publish` / `send` up to the transport (`Messaging.prepare_event` / `prepare_command`): the
contract must be declared, the payload is validated (a bad message fails *your* transaction), and the envelope, correlation and trace headers are built and
stored exactly as they will go on the wire. Trace context is the caller's at enqueue time; the dispatcher republishes the stored headers unchanged. You may also
build a message yourself and call `writer.enqueue(conn, message)`.

Rules the writer enforces before anything is stored:

| Situation | Result |
| --- | --- |
| Connection has no active transaction | `OutboxTransactionRequiredError`; nothing is written (the row would otherwise commit on its own, a dual write) |
| A pool (not a connection) is passed | `TypeError` |
| The same prepared message is enqueued again | no-op (`enqueue` returns `False`): a retried unit of work does not duplicate |
| A *different* message with the same message id | `OutboxMessageConflictError`: messages are immutable once enqueued |
| The table does not exist | `OutboxSchemaError` naming `create_schema()` and the migration |
| Empty scope | `ValueError` at construction |

The outbox table must live in the **same database** as your business data, and you must pass the connection that holds your transaction. A connection to another
database gives no atomicity and cannot be detected from the connection alone.

## Dispatching

The dispatcher repeats: **claim** a bounded batch (`batch_size`, default 50) of due rows under a **lease** (`lease`, default 1 minute), **publish** each with its
stored bytes and message id (the broker confirm is success), **record** the result. Rows are claimed with `FOR UPDATE SKIP LOCKED` and a per-claim token, and
the database clock decides every lease and due time, so application hosts need no synchronised clocks. `OutboxDispatcher.start()` / `stop()` (or `async with`)
runs the loop; `run_once()` runs one round for tests or your own scheduler. A dispatcher that was given an unstarted transport starts (and later stops) it.

| Event | What happens |
| --- | --- |
| Broker confirms | Row becomes `sent` |
| Publish fails after reaching the broker (nack, unroutable, unknown outcome, command endpoint not found) | Next attempt after an exponential delay (`retry_initial_delay` 1 s, factor 2, up to `retry_max_delay` 300 s); `last_error` records the neutral outcome; the attempt counts |
| Nothing left the process (broker unreachable, the neutral *not-sent* outcome) | Same backoff, but the attempt is **not** charged against `max_attempts` (`deferrals` counts it): a long outage never poisons committed messages |
| `max_attempts` (default 10) reached | Row becomes **poison** (`failed`): kept, never retried automatically, logged as an error and counted in `stats.poisoned` |
| A command on a transport without `COMMANDS` (or an event without `EVENTS`) | Poison at once with an explicit `unsupported: ...` reason; never published as something else |
| Dispatcher crashes mid-batch | Its rows are reclaimed once the lease expires. The crashed attempt counts, so a record that keeps killing its dispatcher ends as poison; that poisoning is logged as an error and counted in `stats.poisoned` and `store.abandoned` |
| Crash after the confirm, before "sent" is recorded | The row is published again, same message id: the at-least-once duplicate |
| Cancellation / shutdown mid-round | Rows not yet handed to the transport are released at once without counting an attempt; a publish in flight keeps its attempt counted (its outcome is unknown) and is due again immediately |
| Database error while recording a result | The rest of the batch is released at once; the row whose result was lost is published again after its lease |
| Batch outlasts half the lease | The dispatcher stops publishing and releases the rest, so a slow broker cannot make queued rows expire |
| Result recorded after the lease expired or was replaced | Refused (the row is untouched, counted in `stats.lost`): the claim token fences a holder whose lease was taken over |

Every attempt of a row publishes the **same `messageId` and bytes**. Choose `lease` well above the transport's confirm timeout: a publish that outlives its lease
can be published twice. A dispatcher creates the event route on first use where the transport supports it (RabbitMQ), so a worker needs no declared message types. `start()` waits up to `startup_retry_timeout` (30 s) for a transport whose broker is not up yet, and fails at once on a configuration error.

`enqueue` stores a persistent message with no expiry; a message with `ttl_seconds` or `persistent=False` is refused with `ValueError` rather than silently losing those settings.

Not provided (by design, this slice): ordering keys or FIFO, request/reply through the outbox, and automatic poison replay. Without an ordering key there is **no
ordering guarantee** across several dispatchers, retries and backoff.

## Operating it

| Task | How |
| --- | --- |
| Backlog and poison counts | `await store.counts()` -> `{"pending": n, "sent": n, "failed": n}` |
| Look at poison rows | `await store.list_failed()`, or `SELECT message_id, contract, attempts, last_error, failed_at FROM polytransit_py_outbox_v1 WHERE owner = 'orders' AND state = 'failed'` |
| Retry a poison message after fixing the cause | `UPDATE polytransit_py_outbox_v1 SET state = 'pending', attempts = 0, failed_at = NULL, next_attempt_at = now() WHERE owner = 'orders' AND message_id = '...'` |
| Drop a poison message | `DELETE FROM polytransit_py_outbox_v1 WHERE owner = 'orders' AND message_id = '...' AND state = 'failed'` |
| Retention | The dispatcher deletes sent rows older than `retention` (7 days), checked every `purge_interval` (1 hour); `store.purge_sent(timedelta)` does it on demand |
| Dispatcher health | `dispatcher.stats` (`sent`, `retried`, `poisoned`, `lost`, `round_errors`, `last_error`); alert on a growing `pending`, a rising `failed` and `round_errors` |

Credentials: the application's role needs `SELECT, INSERT` on the table (plus its business tables, and `USAGE` on the table's identity sequence): `INSERT ... RETURNING` and the duplicate check read it. The worker's needs `SELECT, UPDATE, DELETE` and no DDL.

## Schema, scope and the .NET outbox

The schema is [outbox-python-postgres.sql](outbox-python-postgres.sql): one idempotent script (`CREATE ... IF NOT EXISTS`, serialized by an advisory lock). Nothing
creates tables implicitly. Call `PostgresOutboxStore.create_schema()` once, or run the script as a migration so the application role needs no DDL rights.

**Isolation, not interoperability.** The Python table is `polytransit_py_outbox_v1` (the `v1` is the schema version) and every row has a mandatory, non-empty
`owner` scope (at most 200 characters). A dispatcher claims only rows of its own scope. The .NET table `polytransit_outbox` has a different shape and claim
contract (ordering keys, a default `''` scope), and the two SDKs' bookkeeping is not compatible, so a Python worker never reads .NET rows and a .NET worker never
reads Python rows, even in the same database. Pick one SDK per scope. To move a service between SDKs, drain the old outbox first.

## Tests

`python/tests/test_outbox.py` runs against real PostgreSQL and RabbitMQ (the Compose stack): commit and rollback with business data, outside-transaction refusal,
immutable idempotent enqueue, concurrent claims that never overlap, scope isolation, lease expiry, reclaim and fencing, crash-to-poison, retry and poison,
unknown-outcome identity, cancellation, retention, and events and commands delivered to real consumers. Set `POLYTRANSIT_POSTGRES_URL` and `POLYTRANSIT_AMQP_URL`;
without them the service tests are skipped, which is not evidence.
