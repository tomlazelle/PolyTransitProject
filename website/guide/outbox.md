# Transactional outbox

After this page you can write a message in the same database transaction as your business change, and let a separate worker publish it afterwards, from .NET, Python, TypeScript or Go.

## At a glance

- **Atomic with your change:** the message is written as a row in the same database transaction as your business data.
- **Separate dispatcher:** a worker publishes committed rows afterwards, with at-least-once delivery under the same message id.
- **Outage-tolerant:** an unreachable broker is not charged against the attempt limit in Python, TypeScript, Go and the .NET PostgreSQL store.
- **One shared table:** all four SDKs use `polytransit_outbox`, separated by scope.
- **Gaps:** only .NET sets ordering keys and offers SQL Server, MongoDB and RavenDB; Python, TypeScript and Go use PostgreSQL only.

## The problem

A service that saves an order and then calls `publish` can crash between the two, or find the broker down. The order is committed and the message is lost. The outbox stores the message as a row **in the same local transaction as your change**. A dispatcher publishes committed rows afterwards and retries until the broker confirms.

What is atomic: your business rows and the outbox row, because they share one database transaction. What is not: the database and the broker. The guarantee is [at-least-once](/guide/delivery-guarantees): a committed change eventually produces its message, possibly more than once, always under the same `messageId`. Consumers still need to be [idempotent](/guide/idempotency). The message on the wire is identical to a normal `publish`, so consumers do not change.

## Write inside your transaction

Declare the contract exactly as you would for direct publishing, then enqueue on the connection or transaction that holds your business writes. This example writes an `orders.order-submitted:1.0` event and a `billing.charge-card:1.0` command; every tab enqueues both (in .NET `OrderSubmitted` and `ChargeCard` are message types declared with `[MessageContract("orders.order-submitted", Version = "1.0")]` and `[MessageContract("billing.charge-card", Version = "1.0")]`).

::: code-group

```csharp [.NET]
using Npgsql;
using PolyTransit.Client.Hosting;
using PolyTransit.Outbox;
using PolyTransit.Outbox.Postgres;
using PolyTransit.RabbitMQ.Configuration;
using Sample.Contracts;

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();   // the same registration as publishing directly
    options.AddCommandSender<ChargeCard>();   // a command is registered as for SendAsync
    options.UseOutbox(b => b.UsePostgres(connection, scope: "orders"));
});

// in a handler or service, with IMessageOutbox injected:
await using var conn = await dataSource.OpenConnectionAsync();
await using var tx = await conn.BeginTransactionAsync();
await using (var cmd = new NpgsqlCommand("INSERT INTO orders ...", conn, tx))
    await cmd.ExecuteNonQueryAsync();
await outbox.EnqueueAsync(tx, new OrderSubmitted(orderId, total, DateTimeOffset.UtcNow));
await outbox.EnqueueSendAsync(tx, "billing", new ChargeCard(orderId, total));   // a command to the endpoint "billing"
await tx.CommitAsync();                       // both exist, or neither does
```

```python [Python]
import asyncpg
from polytransit import Messaging, PostgresOutboxWriter

messaging = Messaging("orders", registry_url=REGISTRY, amqp_url=AMQP)
messaging.publishes("orders.order-submitted:1.0")
messaging.sends("billing.charge-card:1.0")
await messaging.load_contracts()              # validates against the registry; no broker connection

writer = PostgresOutboxWriter("orders", messaging)   # "orders" is the outbox scope (mandatory)
async with pool.acquire() as conn, conn.transaction():   # YOUR transaction
    await conn.execute("INSERT INTO orders ...", ...)
    await writer.enqueue_event(conn, "orders.order-submitted",
                               {"orderId": order_id, "total": 12.5, "submittedAt": now})
    await writer.enqueue_command(conn, "billing.charge-card", "billing", {"orderId": order_id})
# commit: both exist, or neither does
```

```ts [TypeScript]
import pg from "pg";
import { Messaging, PostgresOutboxWriter } from "polytransit";

const messaging = new Messaging({ applicationName: "orders", registryUrl: REGISTRY, amqpUrl: AMQP });
messaging.publishes("orders.order-submitted:1.0");
messaging.sends("billing.charge-card:1.0");
await messaging.loadContracts();              // validates against the registry; no broker connection

const writer = new PostgresOutboxWriter("orders", messaging);   // "orders" is the outbox scope (mandatory)
const client = await pool.connect();          // one client holds YOUR transaction
try {
  await client.query("BEGIN");
  await client.query("INSERT INTO orders ...", [...]);
  await writer.enqueueEvent(client, "orders.order-submitted", { orderId, total: 12.5, submittedAt });
  await writer.enqueueCommand(client, "billing.charge-card", "billing", { orderId });
  await client.query("COMMIT");               // both exist, or neither does
} catch (e) {
  await client.query("ROLLBACK");
  throw e;
} finally {
  client.release();
}
```

```go [Go]
m, _ := polytransit.New(polytransit.Config{ApplicationName: "orders", RegistryURL: registry, AMQPURL: amqp})
_ = m.Publishes("orders.order-submitted:1.0")
_ = m.Sends("billing.charge-card:1.0")
_ = m.LoadContracts(ctx) // validates against the registry; no broker connection

writer, _ := polytransit.NewOutboxWriter("orders", m) // "orders" is the outbox scope (mandatory)
tx, _ := db.BeginTx(ctx, nil)                         // YOUR transaction on a *sql.DB
defer tx.Rollback()                                   // a no-op after Commit
_, _ = tx.ExecContext(ctx, "INSERT INTO orders ...")
_, err := writer.EnqueueEvent(ctx, polytransit.SQLTx(tx), "orders.order-submitted", orderSubmitted)
_, err = writer.EnqueueCommand(ctx, polytransit.SQLTx(tx), "billing.charge-card", "billing", chargeCard)
err = tx.Commit() // both exist, or neither does
```

:::

Enqueue runs the normal publish pipeline up to the transport. The contract must be declared, the payload is validated (a bad message fails your transaction, not the worker later), and the envelope, correlation and trace headers are stored exactly as they will go on the wire.

Things the writer refuses, in every SDK:

- **No active transaction.** The enqueue would commit on its own, which is a dual write. Python and TypeScript raise `OutboxTransactionRequiredError`.
- **A transaction the provider cannot join** (.NET). Passing, say, a `SqlTransaction` to the PostgreSQL provider throws `OutboxTransactionMismatchException` before anything is written.
- **A pool instead of a connection** (Python, TypeScript). Check out one connection and run your whole unit of work on it.
- **A contract that is not validated.** `validate=False`, or a contract you did not declare, raises `OutboxContractNotValidatedError`, because the worker republishes stored bytes and does not validate them again.
- **A different message with an id already stored.** `OutboxMessageConflictError`. Enqueuing the identical message again is a no-op, so a retried unit of work does not duplicate.
- **A message with a TTL or `persistent=False`.** The table cannot store those settings, so enqueue refuses them (Python, TypeScript).

The outbox table must live in the **same database** as your business data. A transaction on another database gives no atomicity. There is deliberately no HTTP enqueue for the same reason.

### Entity Framework Core and other data access

In .NET, start the transaction on the `DbContext` and pass the underlying transaction:

```csharp
await using var efTx = await db.Database.BeginTransactionAsync();
db.Orders.Add(order);
await db.SaveChangesAsync();
await outbox.EnqueueAsync((NpgsqlTransaction)efTx.GetDbTransaction(), new OrderSubmitted(order.Id, order.Total, now));
await efTx.CommitAsync();
```

A bare `SaveChanges` without an explicit transaction commits on its own and cannot be joined. In Go, a native pgx transaction needs a small adapter that implements `OutboxTx` (`Exec` and `QueryText`); `SQLTx` covers `*sql.Tx`, and the adapter is shown in the [Go outbox guide](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-go.md). In TypeScript an ORM works only if it lets you run a query on the raw `pg` client of its transaction.

## Run the dispatcher

The dispatcher claims due rows, publishes each with its stored message id, and records the result. Run one or many; rows are claimed with `FOR UPDATE SKIP LOCKED`, so no row is held by two at once. It can run in the same process as the writer, or in a separate worker so request-serving instances never publish.

::: code-group

```csharp [.NET]
// the application: writes, publishes nothing
options.UseOutbox(b => b.UsePostgres(connection, scope: "orders"),
                  x => x.Mode = OutboxMode.WriterOnly);

// the worker: dispatches, declares no message types
options.UseOutbox(b => b.UsePostgres(connection, createSchema: false, scope: "orders"),
                  x => x.Mode = OutboxMode.DispatcherOnly);
// OutboxMode.Combined (the default) does both in one process
```

```python [Python]
from polytransit import OutboxDispatcher, OutboxOptions, PostgresOutboxStore, RabbitMqTransport

store = PostgresOutboxStore("orders", pool=pool)
await store.create_schema()   # once; in production run the SQL scripts as migrations
async with OutboxDispatcher(store, RabbitMqTransport("orders-worker", AMQP), OutboxOptions()):
    await stop_event.wait()
```

```ts [TypeScript]
import { OutboxDispatcher, PostgresOutboxStore, RabbitMqTransport } from "polytransit";

const store = new PostgresOutboxStore("orders", pool);
await store.createSchema();   // once; in production run the SQL scripts as migrations
const dispatcher = new OutboxDispatcher(store, new RabbitMqTransport({ applicationName: "orders-worker", amqpUrl: AMQP }));
await dispatcher.start();
// on shutdown:
await dispatcher.stop();
```

```go [Go]
store, _ := polytransit.NewPostgresOutboxStore("orders", db)
_ = store.CreateSchema(ctx) // once; in production run the SQL scripts as migrations
rt, _ := polytransit.NewRabbitMQTransport(polytransit.RabbitMQConfig{ApplicationName: "orders-worker", URL: amqp})
d, _ := polytransit.NewOutboxDispatcher(store, rt, polytransit.OutboxOptions{}, nil)
_ = d.Start(ctx)
// on shutdown:
_ = d.Stop(ctx)
```

:::

`.NET` ships a ready-made pair, the `Outbox.Writer` and `Outbox.Worker` samples (`docker compose --profile outbox up -d --build --wait`). Python, TypeScript and Go also offer `run_once()` / `runOnce()` / `RunOnce` to run a single round from a test or your own scheduler.

### What the dispatcher does when things go wrong

| Event | Result |
| --- | --- |
| Broker confirms | The row becomes `sent`. |
| Publish fails after reaching the broker (nack, unroutable, unknown outcome, command endpoint not found) | Retried after an exponential delay (1 s, factor 2, capped at 5 minutes by default). The attempt counts. |
| Broker unreachable (the publish was never sent) | Retried without charging an attempt, so a long outage never poisons committed messages. The delay grows with the row's age. |
| Destination missing (for example a cloud topic that does not exist) | Charged. It will not fix itself, so the row is poisoned after the attempt limit. |
| Attempt limit reached (default 10) | The row becomes **poison** (`failed`): kept, never retried automatically, logged as an error. |
| Dispatcher crashes mid-batch | Its rows are reclaimed after the lease expires (default 1 minute). |
| Crash after the broker confirmed, before the row was marked sent | The row is published again with the same message id: the at-least-once duplicate. |

Keep the lease well above your broker confirm timeout. A publish that outlives its lease can be published twice, and its result is refused as lost.

::: warning Support
The "unreachable broker is not charged" rule applies to Python, TypeScript, Go and the **.NET PostgreSQL** store. The .NET SQL Server, MongoDB and RavenDB stores still charge an outage as an ordinary failed attempt. Source: `docs/feature-matrix.json` (`python-outbox`, `typescript-outbox`, `go-outbox`).
:::

### Options

The names differ by language; the defaults are the same.

| Setting | Default | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- | --- |
| Rows claimed per round | 50 | `BatchSize` | `batch_size` | `batchSize` | `BatchSize` |
| Lease | 1 minute | `Lease` | `lease` | `leaseMs` | `Lease` |
| Attempts before poison | 10 | `MaxAttempts` | `max_attempts` | `maxAttempts` | `MaxAttempts` |
| First retry delay | 1 s | `RetryInitialDelay` | `retry_initial_delay` | `retryInitialDelayMs` | `RetryInitialDelay` |
| Longest retry delay | 5 minutes | `RetryMaxDelay` | `retry_max_delay` | `retryMaxDelayMs` | `RetryMaxDelay` |
| Wait when idle | 1 s | `PollInterval` | `poll_interval` | `pollIntervalMs` | `PollInterval` |
| Keep sent rows | 7 days | `Retention` | `retention` | `retentionMs` | `Retention` |

## Scopes: sharing one table across services and languages

All four SDKs use the same PostgreSQL table, `polytransit_outbox`, and call the same versioned stored functions. Rows are separated by the `owner` column, the **scope**. A worker claims only rows of its own scope.

- Python, TypeScript and Go **require a non-empty scope**. The .NET default scope `''` is not used by them.
- A .NET writer with a Python, TypeScript or Go worker (same scope) works, and the other way round. The worker honours the ordering keys a .NET writer sets.
- **Never give services of different SDKs the same scope name** unless you mean them to share one outbox. Nothing records who owns a scope, so a collision is not detected and either worker would publish the other's rows.
- Message ids are unique across the whole table. The same id under another scope, or with different content, is a conflict.
- The `contract` column holds the contract name only. The version travels in the `x-contract-version` header.

## Ordering

Without an ordering key there is **no ordering guarantee**: several dispatchers, retries and backoff reorder messages. With an ordering key, messages of one key are published one at a time in sequence order, and a poison message blocks its key until an operator requeues or discards it.

::: warning Support
Only the **.NET** writer sets ordering keys (`new OutboxEnqueueOptions { OrderingKey = $"order-{orderId}" }`). Python, TypeScript and Go write no ordering keys, although their workers honour keys written by .NET. None of the SDKs offers request/reply through the outbox or automatic poison replay. Source: `docs/feature-matrix.json`.
:::

## Databases

| SDK | Databases |
| --- | --- |
| .NET | PostgreSQL, SQL Server (`UseSqlServer`), MongoDB (`UseMongoDb`, needs a replica set), RavenDB (`UseRavenDb`) |
| Python, TypeScript, Go | PostgreSQL only |

In .NET all providers sit behind the same `IMessageOutbox`; you pass whatever transaction object the provider joins (`NpgsqlTransaction`, `SqlTransaction`, a MongoDB session, a RavenDB session). The SQL Server, MongoDB and RavenDB packages are `PolyTransit.Outbox.SqlServer`, `PolyTransit.Outbox.MongoDb` and `PolyTransit.Outbox.RavenDb`; each has its own schema and ordering-key mechanics, described in the [.NET outbox reference](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox.md).

## Production setup

1. **Own the schema.** Apply `docs/outbox-postgres.sql` and then `docs/outbox-postgres-functions.sql` with your migration tool. Both are idempotent. In .NET pass `createSchema: false`; in the other SDKs simply do not call `create_schema()` / `createSchema()` / `CreateSchema`.
2. **Separate credentials.** The application's database role needs only `EXECUTE` on `polytransit_outbox_enqueue_v1` plus its own business tables. The worker's role needs only `EXECUTE` on the dispatcher functions and no DDL. Granting `EXECUTE` does not isolate scopes: the scope is an argument and is not authenticated.
3. **Run more than one worker** if you need availability. They coordinate through the table.

## Operate it

| Task | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| Counts of pending, sent, failed | SQL on `polytransit_outbox` | `await store.counts()` | `await store.counts()` | `store.Counts(ctx)` |
| List poison rows | SQL: `state = 'failed'` | `await store.list_failed()` | `await store.listFailed()` | `store.ListFailed(ctx, limit)` |
| Retry a poison row | `IOutboxStore.RequeueFailedAsync(messageId)` | SQL update (see the Python guide) | `store.requeueFailed(id)` | `store.RequeueFailed(ctx, id)` |
| Drop a poison row | `IOutboxStore.DiscardFailedAsync(messageId)` | SQL delete | `store.discardFailed(id)` | `store.DiscardFailed(ctx, id)` |
| Dispatcher health | `AddOutboxDispatcherCheck()` and meter `PolyTransit.Outbox` | `dispatcher.stats` | `dispatcher.stats` | `d.Stats()` |

Alert on a growing backlog of pending rows, any rising failed count, and round errors. See [Health checks](/guide/health) and [Observability](/guide/observability).

## Next

- [Delivery guarantees](/guide/delivery-guarantees)
- [Idempotent consumers](/guide/idempotency)
- [Running in production](/operations/running)

## Going deeper

- [.NET outbox (all providers)](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox.md)
- [Python outbox](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-python.md), [TypeScript outbox](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-typescript.md), [Go outbox](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-go.md)
- [Table schema](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-postgres.sql) and [stored functions](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-postgres-functions.sql)
- [Provider conformance](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/outbox-provider-conformance.md)
