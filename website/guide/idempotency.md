# Idempotent consumers

After this page you can switch on the inbox so a consumer skips a message id it has already processed, store the processed mark in PostgreSQL, and commit it in the same transaction as your own writes.

Delivery is at-least-once. A message can arrive twice: a consumer crashed after its handler ran but before the acknowledgement, a publisher retried after an unknown outcome, or an operator replayed it from the error queue. The inbox lets a consumer skip an id it has already handled. It is opt-in; without it nothing changes.

## At a glance

- **Opt-in inbox:** a consumer skips a message id it has already processed; without it nothing changes.
- **Claim before the handler:** each (consumer, message id) pair is claimed with a lease, and concurrent duplicates run the handler once.
- **PostgreSQL store shared across SDKs:** all four use the same table, so a .NET and a Python instance share one inbox.
- **Commit with your own writes:** the done mark can go in the same PostgreSQL transaction as your business data.
- **Honest limits:** this is not exactly-once, and two publishes of the same business event still get different message ids.

## Turn it on

::: code-group

```csharp [.NET]
// dotnet add package PolyTransit.Inbox.Postgres --prerelease
using PolyTransit.Inbox.Postgres;

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
    options.UseInboxPostgres(connectionString, i => i.Retention = TimeSpan.FromDays(14));
});
```

```python [Python]
# pip install --pre "polytransit[postgres]"
from datetime import timedelta
from polytransit import InboxOptions, Messaging, PostgresInboxStore

m = Messaging("order-audit", registry_url=..., amqp_url=...,
              inbox=PostgresInboxStore(dsn),
              inbox_options=InboxOptions(retention=timedelta(days=14)))
```

```ts [TypeScript]
// npm install pg
import { Messaging, PostgresInboxStore } from "polytransit";

const m = new Messaging({
  applicationName: "order-audit", registryUrl, amqpUrl,
  inbox: new PostgresInboxStore(url),
  inboxOptions: { retentionMs: 14 * 86_400_000 },
});
```

```go [Go]
import (
	"database/sql"
	"time"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

db, _ := sql.Open("pgx", dsn) // any database/sql PostgreSQL driver; the SDK adds none
m, _ := polytransit.New(polytransit.Config{
	ApplicationName: "order-audit", RegistryURL: registry, AMQPURL: amqp,
	Inbox:        polytransit.NewPostgresInboxStore(db, true),
	InboxOptions: polytransit.InboxOptions{Retention: 14 * 24 * time.Hour},
})
```

:::

For development and tests every SDK has an in-memory store that lives in one process: `UseInbox<InMemoryInboxStore>()` (.NET), `InMemoryInboxStore()` (Python), `new InMemoryInboxStore()` (TypeScript), `NewInMemoryInboxStore()` (Go).

All four PostgreSQL stores use the same table, created on first use, so a .NET and a Python instance of the same application share one inbox. The database clock decides lease expiry, so application hosts need no synchronised clocks.

## What it does

For each message that passed validation, before your handler runs, the consumer claims the pair (consumer, message id). The consumer is its queue name, `<application>.<contract-name>`; the message id is the envelope's `messageId`, compared case-insensitively.

| Claim result | What the consumer does |
| --- | --- |
| Started (first time, or the previous claim's lease expired) | Runs the handler. On success it marks the record done and acknowledges. On failure it releases the claim, so the retry runs the handler again under the normal [retry rules](/guide/error-handling) |
| Duplicate (already done) | Acknowledges without running the handler |
| In progress (another worker holds a live lease) | Defers the message: it is looked at again after the next delay, **without spending an attempt**. If the other worker succeeded, the next look is a duplicate and is acknowledged; if it failed or its lease expired, the handler runs |

Different applications and contracts never affect each other, because the consumer is part of the key. Invalid messages never reach the inbox.

## The guarantees, honestly

- **Concurrent duplicates.** With an atomic store (PostgreSQL, or in-memory within one process), at most one worker runs the handler for a key at a time.
- **Handler failure** never marks the message done. It stays eligible for retry.
- **Crash inside the handler.** The claim holds until its lease expires (default 5 minutes), then another worker may run the handler again. Set the lease longer than your slowest handler: one that outlives its lease can run twice.
- **Crash after the handler but before the done mark.** The handler runs again after the lease. Close this window by committing the mark in your own transaction (below), or make the handler's side effects idempotent too.
- **Not exactly-once.** It is at-least-once delivery with duplicate execution suppressed under these conditions.

## Commit the done mark with your own writes

The strongest form writes your business data and the inbox mark in one PostgreSQL transaction. If it commits, both happened; if it rolls back, neither did, and the retry runs the handler again. The SDK still calls `complete` after your handler returns; it is idempotent, so the second call is harmless.

::: code-group

```csharp [.NET]
using Npgsql;
using PolyTransit.Inbox.Postgres;

// inside your consumer (inject IInboxStore; with UseInboxPostgres it is a PostgresInboxStore)
var inbox = (PostgresInboxStore)store;
await using var tx = await connection.BeginTransactionAsync(ct);
// ... your writes using tx ...
var consumerKey = $"{applicationName}.{context.Contract.Name}";
await inbox.CompleteAsync(consumerKey, context.MessageId.ToString(), tx, ct);
await tx.CommitAsync(ct);
```

```python [Python]
# inside your handler; `store` is the PostgresInboxStore you passed to Messaging, `conn` an asyncpg connection
consumer = f"order-audit.{ctx.contract.name}"
async with conn.transaction():
    await conn.execute("INSERT INTO orders_seen(order_id) VALUES ($1)", ctx.payload["orderId"])
    await store.complete(consumer, str(ctx.message_id), connection=conn)
```

```ts [TypeScript]
// inside your handler; `store` is the PostgresInboxStore you passed to Messaging, `client` a pg client
const consumer = `order-audit.${ctx.contract.name}`;
await client.query("BEGIN");
try {
  await client.query("INSERT INTO orders_seen(order_id) VALUES ($1)", [ctx.payload.orderId]);
  await store.complete(consumer, ctx.messageId, client);
  await client.query("COMMIT");
} catch (err) {
  await client.query("ROLLBACK");
  throw err;
}
```

```go [Go]
// inside your handler; `store` is the *PostgresInboxStore you passed as Inbox, `tx` your *sql.Tx
consumer, id := msg.InboxKey() // the consumer's queue name and the lower-cased message id
if _, err := tx.ExecContext(ctx, "INSERT INTO orders_seen(order_id) VALUES ($1)", order.OrderID); err != nil {
	return err
}
if err := store.CompleteIn(ctx, tx, consumer, id); err != nil {
	return err
}
return tx.Commit()
```

:::

Use the message id exactly as the SDK keys it: lower-case, which `msg.InboxKey()` gives you in Go.

## Retention and expiry

Processed records are kept for the retention (default **7 days**) and purged hourly by whichever of the application's consumers gets there first. A purge only deletes the records of the purging application's own consumers, so applications sharing one table can use different retentions. A duplicate that arrives after its record was purged runs the handler again. Choose a retention longer than the longest delay a duplicate can have: publisher retry windows, replays from the error queue, broker downtime.

| Setting | .NET (`InboxOptions`) | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| Lease (5 min) | `Lease` | `lease` | `leaseMs` | `Lease` |
| Retention (7 days) | `Retention` | `retention` | `retentionMs` | `Retention` |
| Purge interval (1 h) | `PurgeInterval` | `purge_interval` | `purgeIntervalMs` | `PurgeInterval` |

In Go, an unavailable inbox store defers the message (it neither runs unprotected nor spends an attempt), so a database outage cannot fault the messages that arrive during it.

## Duplicates start at the publisher

Two publishes of the same business event get different message ids, so the inbox cannot remove them. If a caller retries after an unknown outcome, the retry is a new message. Deduplicate on a business key (the order id plus the event type) in your handler where that matters. See [Publishing events](/guide/publishing#when-a-publish-fails).

## Next

- [Retries and error queues](/guide/error-handling)
- [Delivery guarantees](/guide/delivery-guarantees)
- [Transactional outbox](/guide/outbox)

## Going deeper

- [Consumer idempotency](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/idempotency.md)
- [Inbox schema](https://github.com/tomlazelle/PolyTransitProject/blob/main/docs/inbox-postgres.sql)
