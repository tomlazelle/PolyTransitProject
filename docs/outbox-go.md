# Transactional outbox for Go (PostgreSQL)

A service that writes to its database and then publishes can crash between the two, or find the broker down: the change committed and the message
is lost. The outbox stores the message **in the same PostgreSQL transaction as the change**; a dispatcher publishes committed messages afterwards and
retries until the broker confirms. This is the Go counterpart of the [.NET](outbox.md), [Python](outbox-python.md) and [TypeScript](outbox-typescript.md) outboxes (ADR
[004](adr/004-transactional-outbox.md), [014](adr/014-outbox-storage-providers.md), [018](adr/018-outbox-stored-functions.md)); the wire message is identical to a normal `Publish` / `Send`,
so no consumer changes.

> **What this is and is not.** Atomic: your business rows and the outbox row, because they share one PostgreSQL transaction. Not atomic: the database
> and the broker. The guarantee is **at-least-once**: a committed change eventually produces its message, possibly more than once, always under the
> same message id. Use the consumer [inbox](idempotency.md) for effectively-once processing. There is deliberately **no HTTP enqueue**: a remote write
> to another database would break atomicity.

The outbox works on `database/sql` and imports no driver (like the Go inbox), so open the `*sql.DB` with the PostgreSQL driver you already use (pgx's `stdlib`, `lib/pq`).
Supported database: PostgreSQL. Supported transport: any `Transport` with `CapEvents` (and `CapCommands` for commands); tested with RabbitMQ.

## Use

```go
// --- the application (writes; never publishes) ---------------------------------------------------------------
m, _ := polytransit.New(polytransit.Config{ApplicationName: "orders", RegistryURL: registry, AMQPURL: amqp}) // the same declarations as for direct publishing
_ = m.Publishes("orders.order-submitted:1.0")
_ = m.Sends("billing.charge-card:1.0")
_ = m.LoadContracts(ctx) // validates against the registry; no broker connection

writer, _ := polytransit.NewOutboxWriter("orders", m) // "orders" is the outbox scope (mandatory)
tx, _ := db.BeginTx(ctx, nil)                         // YOUR transaction, on the business database
defer tx.Rollback()                                   // a no-op after Commit
_, _ = tx.ExecContext(ctx, "INSERT INTO orders ...")
_, err := writer.EnqueueEvent(ctx, polytransit.SQLTx(tx), "orders.order-submitted", orderSubmitted)
_, err = writer.EnqueueCommand(ctx, polytransit.SQLTx(tx), "billing.charge-card", "billing", chargeCard)
err = tx.Commit() // both exist, or neither does

// --- the worker (publishes; any number of instances) ---------------------------------------------------------
store, _ := polytransit.NewPostgresOutboxStore("orders", db)
_ = store.CreateSchema(ctx) // once; in production apply docs/outbox-postgres.sql and docs/outbox-postgres-functions.sql instead
rt, _ := polytransit.NewRabbitMQTransport(polytransit.RabbitMQConfig{ApplicationName: "orders-worker", URL: amqp})
d, _ := polytransit.NewOutboxDispatcher(store, rt, polytransit.OutboxOptions{}, nil)
_ = d.Start(ctx)
// ... on shutdown:
_ = d.Stop(ctx)
```

`EnqueueEvent` / `EnqueueCommand` run the same preparation as `Publish` / `Send` up to the transport (`Messaging.PrepareEvent` / `PrepareCommand`): the contract
must be declared, the payload is validated (a bad message fails *your* transaction), and the envelope, correlation and trace headers are built and stored exactly as
they will go on the wire. Trace context is the caller's at enqueue time; the dispatcher republishes the stored headers unchanged. You may also build a message yourself
and call `writer.Enqueue(ctx, tx, msg)`.

### Transaction ownership

The transaction is **yours**: the outbox never begins, commits or rolls back one. The writer takes an `OutboxTx`, the two methods it needs from a transaction (`Exec` and
`QueryText`); `polytransit.SQLTx(tx)` adapts a `*sql.Tx`. For a native pgx transaction, adapt it in a few lines (this exact adapter is exercised by the tests):

```go
type pgxTx struct{ tx pgx.Tx }

func (p pgxTx) Exec(ctx context.Context, q string, args ...any) error {
	_, err := p.tx.Exec(ctx, q, args...)
	return err
}
func (p pgxTx) QueryText(ctx context.Context, q string, args ...any) (string, error) {
	var s *string
	if err := p.tx.QueryRow(ctx, q, args...).Scan(&s); err != nil || s == nil {
		return "", err
	}
	return *s, nil
}
```

The writer proves the transaction is open: it runs `SAVEPOINT`, which PostgreSQL only allows inside a transaction block, and releases it after the enqueue. Given a connection that is
not in a transaction, nothing is written and the error matches `ErrOutboxTransactionRequired`. If the enqueue itself fails (for example the functions are not installed) the writer rolls
back to its savepoint, so your transaction is still usable and you decide whether to roll back. The outbox table must live in the **same database** as your business data; a
connection to another database gives no atomicity and cannot be detected.

Pooling: a `*sql.Tx` holds one connection for its duration, so size `SetMaxOpenConns` for your concurrent transactions. The dispatcher's store uses short queries and one short claim
transaction per round, and never holds a connection while publishing.

Failures you can match with `errors.Is`:

| Situation | Result |
| --- | --- |
| No active transaction (nil `OutboxTx`, a nil `*sql.Tx`, or an adapter outside a transaction) | `ErrOutboxTransactionRequired`; nothing is written |
| The contract is declared `Unvalidated()` or not declared | `ErrOutboxContractNotValidated`; nothing is written |
| The same prepared message is enqueued again | no-op (`Enqueue` returns `false`): a retried unit of work does not duplicate |
| A *different* message with the same message id, or the id is in another scope | `ErrOutboxMessageConflict`: messages are immutable once enqueued |
| The table or functions do not exist | `ErrOutboxSchema`, naming `CreateSchema` and the migrations |
| A message with `TTL` or `Transient`, a non-UUID message id, or a NUL character in a header or body | an error; the table cannot store them |
| Empty or over-long scope | an error at construction |

## Dispatching

The dispatcher repeats: **claim** a bounded batch (`BatchSize`, default 50) of due rows under a **lease** (`Lease`, default 1 minute), **publish** each with its stored bytes and
message id (the broker confirm is success), **record** the result. Rows are claimed with `FOR UPDATE SKIP LOCKED` and a per-claim token, and the database clock decides every lease
and due time, so application hosts need no synchronised clocks. `Start` / `Stop` run the loop; `RunOnce` runs one round for tests or your own scheduler. A transport that is not ready is
started by `Start` (retrying a transient failure for `StartupRetryTimeout`) and stopped again by `Stop`. For RabbitMQ the dispatcher creates an event's exchange on demand
(`EnsureEventRoute`), so a worker needs no knowledge of the contracts. Zero option values mean the defaults; a negative `RetryInitialDelay` means no delay and a negative
`StartupRetryTimeout` means fail at once.

| Event | What happens |
| --- | --- |
| Broker confirms | Row becomes `sent` |
| Publish fails after reaching the broker (nack, unroutable, unknown outcome, command endpoint not found) | Next attempt after an exponential delay (`RetryInitialDelay` 1 s, factor 2, up to `RetryMaxDelay` 5 min); `last_error` records the neutral outcome; the attempt counts |
| Nothing left the process (broker unreachable, the neutral *not-sent* outcome) | Same backoff, but the attempt is **not** charged against `MaxAttempts`, and its delay grows with the row's age: a long outage never poisons committed messages
| A missing broker resource (`ErrResourceMissing`: a topic or queue nobody created; the outcome is *not sent*) | A configuration problem a retry does not fix, so it is **charged** like any other failure and the row ends as poison at `MaxAttempts` (about 20 minutes with the default backoff and 10 attempts): provision the topic before the rows are due, or `RequeueFailed` them afterwards (PT-938) |
| A not-sent retry with no retry delay | Still waits at least one second, so a broker outage never turns into a tight claim loop |
| `MaxAttempts` (default 10) reached | Row becomes **poison** (`failed`): kept, never retried automatically, logged as an error and counted in `Stats().Poisoned` |
| A command on a transport without `CapCommands` (or an event without `CapEvents`) | Poison at once with an explicit `unsupported: ...` reason; never published as something else |
| Dispatcher crashes mid-batch | Its rows are reclaimed once the lease expires. The crashed attempt counts, so a record that keeps killing its dispatcher ends as poison; that poisoning is logged as an error and counted in `Stats().Poisoned` and `store.Abandoned()` |
| Crash after the confirm, before "sent" is recorded | The row is published again, same message id: the at-least-once duplicate |
| The lease expires while a publish is in flight | Another dispatcher may publish the row too; the first one's result is `Lost` and the message is published twice under one id. Keep `Lease` well above your confirm timeout |
| `Stop` mid-batch | The row being published finishes; rows not yet handed to the transport are released at once without counting an attempt; bounded by `ShutdownTimeout` (then the round is cancelled and its claims expire with their lease) |
| The context passed to `RunOnce` is cancelled mid-publish | The row in flight is released with its attempt counted (the outcome is unknown) and the rest without; `RunOnce` returns the context's error |
| The database fails while recording a result | The rest of the batch is released at once; the row whose result was lost is published again after its lease; the round is counted in `Stats().RoundErrors` and the loop keeps running |

## Operating it

| Need | How |
| --- | --- |
| Backlog and poison counts | `store.Counts(ctx)` -> `Pending`, `Sent`, `Failed` |
| Look at poison rows | `store.ListFailed(ctx, 100)` |
| Retry a poison message after fixing the cause | `store.RequeueFailed(ctx, messageID)` |
| Drop a poison message (also unblocks its ordering key) | `store.DiscardFailed(ctx, messageID)` |
| Retention | The dispatcher deletes sent rows older than `Retention` (7 days), checked every `PurgeInterval` (1 hour); `store.PurgeSent(ctx, d)` does it on demand |
| Dispatcher health | `dispatcher.Stats()` (`Sent`, `Retried`, `Poisoned`, `Lost`, `RoundErrors`, `LastError`); alert on a growing `Pending`, a rising `Failed` and `RoundErrors` |

Credentials: the application's role needs only `EXECUTE` on `polytransit_outbox_enqueue_v1` (plus its business tables); the worker's needs only `EXECUTE` on the dispatcher functions and
no DDL. The grant list is at the end of [outbox-postgres-functions.sql](outbox-postgres-functions.sql).

## One table, shared with the other SDKs

Go uses the **same table** as the other SDKs, `polytransit_outbox` ([outbox-postgres.sql](outbox-postgres.sql)), and calls the **same versioned stored functions**
([outbox-postgres-functions.sql](outbox-postgres-functions.sql), ADR 018): the package carries no SQL against the table, and a test keeps its embedded copies of both scripts
(`go/outbox_sql.go`) identical to the files and to the Python copy. Nothing creates tables implicitly: call `PostgresOutboxStore.CreateSchema` once (serialized by the .NET advisory lock),
or run both scripts as migrations so the application role needs no DDL rights.

Rows are separated by the `owner` **scope**. Go requires a non-empty scope (at most 200 characters). A worker claims only rows of its own scope, with the .NET claim rule, so mixed
deployments are safe: a Go worker honours the **ordering keys** a .NET writer sets (a keyed row waits while an earlier row of its key is not `sent`, and a poison row blocks its key until
an operator decides), and a .NET worker publishes Go rows like its own.

* **Never give two services of different SDKs the same scope name** unless you mean them to share one outbox. Nothing registers who owns a scope, so a collision is not detected and either worker
  would publish the other's rows through its own broker credential.
* **Message ids are unique across the whole table**: the same id under another scope, or with different content, is an `ErrOutboxMessageConflict`.
* **Go does not write ordering keys.** If you need ordered delivery per key, use the .NET writer.
* **The `contract` column holds the contract name only** (as .NET writes it); the version travels in the `x-contract-version` header.
* **Registry validation is required.** `EnqueueEvent` and `EnqueueCommand` refuse a contract declared `Unvalidated()`, or not declared, because the worker republishes the stored bytes and
  does not re-validate them, and several publishers can share one scope. Only a message you prepared yourself and pass to `Enqueue` bypasses this check.
* **Failure accounting is the functions' rule**, shared with Python, TypeScript and the .NET PostgreSQL store: a not-sent outcome is not charged against `MaxAttempts`, except one caused by a missing broker resource (`ErrResourceMissing`), which is charged (Go, PT-938; TypeScript and Python charge it too). The other .NET stores (SQL Server, MongoDB, RavenDB) still charge an outage.

## What is not here

At-least-once only. Go has no ordering keys on the write side, no request/reply through the outbox, no automatic poison replay, and only PostgreSQL (no SQL Server, MongoDB or RavenDB).
The cloud transports have no Go adapter yet; the dispatcher works with any `Transport`, so it will dispatch through them when they exist.

## Tests

`go/outbox_test.go` runs against real PostgreSQL and RabbitMQ (the Compose stack; set `POLYTRANSIT_POSTGRES_URL`, `POLYTRANSIT_AMQP_URL` and, for the end-to-end tests, `POLYTRANSIT_REGISTRY_URL`):
commit and rollback with business data, refusal outside a transaction (including a native pgx adapter), immutable idempotent enqueue, a transaction that survives a failed enqueue, retry and
poison with requeue, outage accounting, unsupported commands, lease expiry with reclaim and fencing, crash-to-poison, a lost result, concurrent dispatchers that never overlap, ordering keys written
as a .NET writer does, scope isolation, retention, the background loop and a stop during a publish, a database outage inside the loop, and events and commands delivered to real consumers. Without
the environment variables the service tests are skipped, which is not evidence. The cross-SDK tests that run the .NET `Outbox.Writer` and `Outbox.Worker` samples against Python are not repeated for
Go: the shared stored functions and table are what they exercise.
