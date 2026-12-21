# Consumer idempotency (optional inbox)

RabbitMQ delivers **at least once**: a message can arrive twice (a consumer crashed after its handler ran but before the
acknowledgement, a publisher retried after an unknown outcome, an operator replayed it). The inbox lets a consumer skip a
message id it has already processed. It is **opt-in**; without it nothing changes.

## What it does

For every message that passed validation, before the handler runs, the consumer claims `(consumer, messageId)` in the inbox
store, where *consumer* is its queue name (`<application>.<contract-name>`) and *messageId* the envelope `messageId`:

| Claim result | What the consumer does |
| --- | --- |
| **Started** (first time, or the previous claim's lease expired) | Runs the handler. Success: marks the record *done* and acknowledges. Failure: **deletes the claim**, so the retry runs the handler again; the normal retry and error-queue rules apply |
| **Duplicate** (already *done*) | Acknowledges **without running the handler** |
| **In progress** (another worker holds a live lease) | Does not run the handler. The message is **deferred**: parked in a retry wait queue for the next delay and looked at again, **without counting an attempt** (`x-retry-count` is unchanged), so a crashed worker's long lease can never push the message to the error queue. If the other worker succeeded, the next look is a duplicate and is acknowledged; if it failed or its lease expired, the handler runs |

Different consumers (different applications or contracts) never affect each other: the key includes the consumer. Message ids are compared case-insensitively (stored lower-case).

A claim carries an ownership token. If a worker's lease expired and another worker took over, the first worker's late failure cannot release the new worker's claim.
Invalid messages never reach the inbox. No wire format changes: the key is the existing `messageId`.

## Guarantees, honestly

* **Concurrent duplicates:** with an atomic store (the PostgreSQL store and the in-memory store within one process) at most one
  worker runs the handler for a given key at a time.
* **Handler failure:** never marks the message done. It stays eligible for retry.
* **Crash inside the handler:** the claim stays until its **lease** expires (default 5 minutes), then another worker may run the
  handler again. Set the lease above your slowest handler; a handler that outlives its lease can run twice.
* **Crash after the handler but before "done" is recorded:** the handler runs again after the lease. Closing this window needs a
  shared transaction (next section); otherwise make the handler's side effects idempotent too.
* **Not exactly-once.** It is "at-least-once delivery, with duplicate execution suppressed under the conditions above".

## Transactional coupling with your business writes

The strongest form is to write your business data and the inbox "done" mark in **one database transaction** on the same
PostgreSQL database. If it commits, both happened; if it rolls back, neither did, and the retry runs the handler again.

```csharp
// .NET: inside your handler
await using var tx = await connection.BeginTransactionAsync();
// ... your writes using tx ...
await inbox.CompleteAsync(consumerKey, messageId.ToString(), tx, ct);   // PostgresInboxStore
await tx.CommitAsync();
```

Python: `await store.complete(consumer, message_id, connection=conn)` inside `conn.transaction()`.
TypeScript: `await store.complete(consumer, id, client)` between your `BEGIN` and `COMMIT`.
Go: `consumer, id := msg.InboxKey(); store.CompleteIn(ctx, tx, consumer, id)` with your `*sql.Tx` before `tx.Commit()` (the key is the consumer's queue name and the lower-cased message id).

The framework still calls `complete` after your handler returns; it is idempotent, so the second call is harmless. The consumer
key is `<application>.<contract-name>` and the message id is the envelope's `messageId`.

## Retention and expiry

Processed records are kept for `Retention` (default **7 days**) and purged by whichever of the application's consumers gets to it first (every
`PurgeInterval`, default 1 hour). A purge only deletes the records of **the purging application's own consumers**, so applications that share one inbox table can use different retentions. **A duplicate that arrives after its record was purged runs the handler again**, so choose a
retention longer than the longest delay a duplicate can have (publisher retry windows, replays from `_error`, broker downtime).

## Stores

| | .NET | Python | TypeScript | Go |
| --- | --- | --- | --- | --- |
| In memory (development, tests; one process only) | `UseInbox<InMemoryInboxStore>()` | `InMemoryInboxStore()` | `new InMemoryInboxStore()` | `NewInMemoryInboxStore()` |
| PostgreSQL (durable) | `UseInboxPostgres(connectionString)` in `PolyTransit.Inbox.Postgres` | `PostgresInboxStore(dsn)`, `pip install --pre polytransit[postgres]` | `new PostgresInboxStore(url)`, `npm install pg` | `NewPostgresInboxStore(db, true)` on a `*sql.DB` you open with pgx or lib/pq |

```csharp
services.AddMessaging(config, o => { o.AddConsumer<OrderSubmitted, Handler>(); o.UseInboxPostgres(cs, i => i.Retention = TimeSpan.FromDays(14)); });
```
```python
Messaging("orders", registry_url=..., amqp_url=..., inbox=PostgresInboxStore(dsn), inbox_options=InboxOptions(retention=timedelta(days=14)))
```
```typescript
new Messaging({ applicationName: "orders", registryUrl, amqpUrl, inbox: new PostgresInboxStore(url), inboxOptions: { retentionMs: 14 * 86_400_000 } });
```

```go
db, _ := sql.Open("pgx", dsn) // any database/sql PostgreSQL driver; the SDK adds none
m, _ := polytransit.New(polytransit.Config{ApplicationName: "orders", RegistryURL: registry, AMQPURL: amqp,
    Inbox: polytransit.NewPostgresInboxStore(db, true), InboxOptions: polytransit.InboxOptions{Retention: 14 * 24 * time.Hour}})
```

All four PostgreSQL stores use the **same table** ([inbox-postgres.sql](inbox-postgres.sql), created on first use), so a .NET and a
Python instance of the same application share one inbox, and a test verifies each SDK's embedded schema equals that file. The
database clock decides lease expiry; application hosts need no synchronized clocks.

Implement `IInboxStore` / `InboxStore` to use another database. Requirement: `TryBegin` must be atomic per key.

Go: an unavailable inbox store defers the message (it is neither run unprotected nor does it spend an attempt), so a database outage cannot fault the messages that arrive during it. The Go SDK's code imports no PostgreSQL driver: you open the `*sql.DB`.
