# Transactional outbox (.NET: PostgreSQL, SQL Server, MongoDB, RavenDB)

> Python writes to and drains this same table (separated by scope): see [outbox-python.md](outbox-python.md). Do not give a .NET and a Python service the same scope name.

A service that changes its database and then publishes can crash between the two, or find the broker down: the change committed and the
message is lost. The outbox stores the message **in the same local transaction as the change**; a background dispatcher publishes
committed messages afterwards and retries until the broker confirms. The decision record is [ADR 004](adr/004-transactional-outbox.md).

> **What this is and is not.** Atomic: your business rows and the outbox row, because they share one PostgreSQL transaction. Not atomic:
> the database and the broker. The guarantee is **at-least-once**: a committed change eventually produces its message, possibly more than
> once. The wire message is identical to a normal `publish` / `send`; no other SDK needs to change.

## Use

```csharp
services.AddMessaging(o =>
{
    o.ApplicationName = "orders";
    o.AddPublisher<OrderSubmitted>();                       // the same registration as publishing directly
    o.UseOutbox(b => b.UsePostgres(connectionString));       // creates the table on first use; see "Schema and migrations"
});

// in your code, inside YOUR transaction on the SAME database:
await using var tx = await connection.BeginTransactionAsync();
// ... your business writes using tx ...
await outbox.EnqueueAsync(tx, new OrderSubmitted(orderId, total, now),
    new OutboxEnqueueOptions { OrderingKey = $"order-{orderId}" });
await tx.CommitAsync();                                      // both exist, or neither does
```

`IPostgresOutbox.EnqueueAsync` (events) and `EnqueueSendAsync(tx, endpoint, command)` ([commands](commands.md)) run the normal publish pipeline up to the
transport: the type must be registered, the payload is validated against its contract (a bad message fails *your* transaction), and the envelope,
correlation and trace headers are built and stored exactly as they will go on the wire. Entity Framework users pass `dbContext.Database.CurrentTransaction.GetDbTransaction()`
(an `NpgsqlTransaction`). The outbox table must be in the same database as the business data, or there is no atomicity.

## Dispatching

The hosted `OutboxDispatcher` repeats: **claim** a bounded batch (`BatchSize`, default 50) of due rows under a **lease** (`Lease`, default 1 minute),
**publish** each with its stored message id (the broker confirm is success), **record** the result. Any number of application instances can run it:
rows are claimed with `FOR UPDATE SKIP LOCKED`, so an instance never sees a row another holds.

| Event | What happens |
| --- | --- |
| Broker confirms | Row becomes `sent` |
| Publish fails (broker down, nack, unknown outcome, command endpoint not found) | Next attempt after an exponential delay (`RetryInitialDelay` 1 s, factor 2, up to `RetryMaxDelay` 5 min) |
| Broker unreachable (`TransportUnavailableException`, not an unknown outcome) | **PostgreSQL store:** retried without charging the attempt, so an outage never poisons committed messages; the delay grows with the row's age (a quarter of it, between `RetryInitialDelay` and `RetryMaxDelay`, at least one second). Other stores: an ordinary failed attempt (retry with backoff; counted against `MaxAttempts`) until they adopt the rule ([ADR 018](adr/018-outbox-stored-functions.md)) |
| `MaxAttempts` (default 10) reached | Row becomes **poison** (`failed`): kept, never retried automatically, logged as an error |
| Dispatcher crashes mid-batch | Its rows are reclaimed once the lease expires. The crashed attempt counts, so a record that keeps killing its dispatcher ends as poison |
| Crash after the confirm, before "sent" is recorded | The row is published again. This is the at-least-once duplicate |
| Shutdown mid-round | Unattempted rows are released without counting an attempt; a row whose publish was in flight keeps its attempt counted (its outcome is unknown) |
| Database error while recording a result | The rest of the batch is released at once (not held for the lease); the row whose result was lost is published again after its lease |
| Batch outlasts half the lease | The dispatcher stops publishing and releases the rest, so a slow broker cannot make rows expire while still queued in the batch. A result recorded after the claim was lost is logged as a warning |

Every attempt of a row publishes the **same `messageId`**. After an ambiguous confirm the retry is indistinguishable from the original, which is exactly
what the consumer [inbox](idempotency.md) (deduplication by `messageId`) is for; use both for effectively-once processing.

## Ordering, honestly

* No ordering key: **no ordering guarantee** (several dispatchers, retries and backoff reorder messages).
* With `OrderingKey`: messages of one key are published **one at a time, in order of their rows' sequence numbers**. A later row waits while an earlier row
  of its key is pending (waiting for a retry, or in flight) or failed. Different keys never wait for each other. The cost is throughput: one message per key per round.
* A **poison message blocks its key** until an operator requeues or discards it.
* The order is the order of the identity sequence. `Enqueue` takes a per-key transaction-scoped advisory lock, so writers of one key serialize until they
  commit and commit order equals sequence order (a second transaction for the same key waits for the first to finish).

## Operating it

| Task | How |
| --- | --- |
| Look at poison rows | `SELECT message_id, contract, attempts, last_error, failed_at FROM polytransit_outbox WHERE state = 'failed'` |
| Retry a poison message | `IOutboxStore.RequeueFailedAsync(messageId)` (attempts reset) |
| Drop a poison message (and unblock its key) | `IOutboxStore.DiscardFailedAsync(messageId)` |
| Backlog | `SELECT count(*), min(created_at) FROM polytransit_outbox WHERE state = 'pending'` |
| Retention | Sent rows are deleted after `Retention` (7 days) by the dispatcher, checked every `PurgeInterval` (1 hour) |

The schema is [outbox-postgres.sql](outbox-postgres.sql) and the functions are [outbox-postgres-functions.sql](outbox-postgres-functions.sql) (both also created by the library unless you pass `createSchema: false`). A message id that is already stored (even an identical retry) throws `OutboxDuplicateMessageException`. The database clock decides leases and
due times, so application hosts need no synchronised clocks.

Choose `Lease` well above the broker confirm timeout: a publish that outlives its lease can be published twice. Options are validated at startup (`MaxAttempts` ≥ 1, `Lease` > 0, `BatchSize` ≥ 1). Concurrent first-use schema creation is serialized with an advisory lock; production deployments should still run the SQL as a migration and pass `createSchema: false`. The table grows while the broker is down.

## Storage-neutral API and other databases (PT-710)

Application code can depend on `IMessageOutbox` instead of a database-specific type ([ADR 014](adr/014-outbox-storage-providers.md)):

```csharp
await outbox.EnqueueAsync(tx, new OrderSubmitted(orderId, total, now));   // tx is the provider's own transaction object
```

`tx` is whatever the configured provider joins (for PostgreSQL an `NpgsqlTransaction`). Any other object throws `OutboxTransactionMismatchException` before
anything is written. `IPostgresOutbox` still works and takes an `NpgsqlTransaction` directly; migration is optional.

* **Storage is not transport.** The provider stores prepared messages; the dispatcher publishes them through the messaging transport.
* **Provider registration:** `UsePostgres(...)` (and the older `UseOutboxPostgres(...)`) wraps `UseOutbox(b => b.UseProvider(store, writer))`. One provider per application; a missing or second provider, or a writer and store on different scopes, fails at startup. Without `UseOutbox` no outbox code runs and no database is needed.
* **Scope:** pass `scope:` to `UsePostgres` (or `UseOutboxPostgres`) when several applications share one database. Each dispatcher then claims only its own messages and ordering keys do not interact across scopes. The default scope (`""`) is the old behaviour. Upgrading adds an `owner` column to `polytransit_outbox` automatically (or run the `ALTER` in [outbox-postgres.sql](outbox-postgres.sql) as your migration); existing rows belong to the default scope, so keep the default for a database that already holds messages, or move them with `UPDATE polytransit_outbox SET owner = '<scope>'`.
* **Guarantees and limits** (atomicity only within one local transaction, at-least-once, no distributed transactions, per-provider ordering and locking) are specified in the ADR; providers must document anything weaker.
* **Writing a provider:** implement `IOutboxWriter` and `IOutboxStore` with the same `Scope`; the unit-test `FakeOutbox` is a reference, and every provider must pass the shared [conformance suite](outbox-provider-conformance.md).

## PostgreSQL: registration, schema and migrations (PT-711)

```csharp
o.UseOutbox(b => b.UsePostgres(connectionString, createSchema: false, scope: "orders"), x => x.BatchSize = 100);
o.UseOutbox(b => b.UsePostgres(existingNpgsqlDataSource));     // reuse the application's data source / pool
```

`UseOutboxPostgres(connectionString, configure, createSchema, scope)` and `IPostgresOutbox` are the original API and remain supported; they are exactly
`UseOutbox(b => b.UsePostgres(...))` plus the `NpgsqlTransaction`-typed convenience interface. New code should prefer `IMessageOutbox`; nothing needs to change in
existing applications and there is no removal date.

**Schema and migrations.** By default the library creates (and upgrades) `polytransit_outbox` on first use. In production, disable that and own the schema:

1. Apply [outbox-postgres.sql](outbox-postgres.sql) with your migration tool before deploying (it is idempotent: `CREATE ... IF NOT EXISTS`, and a guarded upgrade that adds the `owner` column and `owner`-leading indexes to a table created by an older version).
2. Keep the dispatcher `Lease` well above your longest publish: a result needs a live lease (the functions' fencing rule), so a publish that outlives it is published again rather than recorded as sent. Apply [outbox-postgres-functions.sql](outbox-postgres-functions.sql) after it (idempotent too). Since PT-954 the PostgreSQL store does every operation through these versioned functions ([ADR 018](adr/018-outbox-stored-functions.md)), the same ones the Python outbox calls, so the claim, ordering and fencing rules exist once. A database without them gives an `InvalidOperationException` naming the script.
3. Register with `createSchema: false`. The application role then needs only `EXECUTE` on `polytransit_outbox_enqueue_v1` and the worker role only `EXECUTE` on the dispatcher functions, no table privileges and no DDL rights. Granting `EXECUTE` does not isolate scopes: the owner scope is an argument and is not authenticated.
4. The `owner` column is the outbox scope ([ADR 014](adr/014-outbox-storage-providers.md)). Existing rows belong to the default scope (`''`).

**Data source.** The outbox keeps its own data source registration, so an `NpgsqlDataSource` the application registered elsewhere is never substituted for the one you pass here.

**Same transaction, same database.** The outbox row is written on the connection of the `NpgsqlTransaction` you pass, so it commits or rolls back with your business rows. Use a data source that points at the business database; a transaction on another database is a different transactional resource and gives no atomicity. As a guard, a transaction whose database **name** differs from the outbox's is refused with `OutboxTransactionMismatchException` (host and port are not compared, so the same name on another server is not caught). If your application legitimately reaches the database under a different name, such as a pooler alias, pass `verifyDatabase: false` to `UsePostgres`.

**Raw Npgsql:**

```csharp
await using var conn = await dataSource.OpenConnectionAsync();
await using var tx = await conn.BeginTransactionAsync();
await using (var cmd = new NpgsqlCommand("INSERT INTO orders ...", conn, tx)) await cmd.ExecuteNonQueryAsync();
await outbox.EnqueueAsync(tx, new OrderSubmitted(orderId, total, now));
await tx.CommitAsync();
```

**Entity Framework Core (Npgsql provider):** start the transaction on the `DbContext` and pass the underlying `NpgsqlTransaction`:

```csharp
await using var efTx = await db.Database.BeginTransactionAsync();
db.Orders.Add(order);
await db.SaveChangesAsync();
await outbox.EnqueueAsync((NpgsqlTransaction)efTx.GetDbTransaction(), new OrderSubmitted(order.Id, order.Total, now));
await efTx.CommitAsync();
```

(The EF context and the outbox must use the same database; `SaveChanges` without an explicit transaction commits on its own and cannot be joined. With `EnableRetryOnFailure`, wrap the whole unit in `db.Database.CreateExecutionStrategy().ExecuteAsync(...)`, as EF requires for any user-started transaction.)

**Delivery guarantees kept by this provider:** atomic enqueue; the prepared envelope and headers and the message id are stored and replayed unchanged; claims use `FOR UPDATE SKIP LOCKED` plus a lease and a claim token (a holder whose lease was taken over cannot record a result); retries with backoff; poison rows with requeue/discard; retention. A confirm that is not recorded (crash, database error) means the message is published **again** with the same message id after the lease: at-least-once, never exactly-once.

## A dedicated dispatcher worker (PT-712)

An application can write outbox rows in its own transaction and leave publishing to a separate process, so request-serving instances never run dispatch loops.

| `OutboxOptions.Mode` | Registers | Use |
| --- | --- | --- |
| `Combined` (default) | `IMessageOutbox` + dispatcher | one process does both (as before) |
| `WriterOnly` | `IMessageOutbox`, no dispatcher | the application; commits business + outbox rows, publishes nothing |
| `DispatcherOnly` | dispatcher, no `IMessageOutbox` | the worker; declares no message types |

```csharp
// application                                           // worker
o.UseOutbox(b => b.UsePostgres(cs, scope: "orders"),     o.UseOutbox(b => b.UsePostgres(cs, createSchema: false, scope: "orders"),
            x => x.Mode = OutboxMode.WriterOnly);                    x => x.Mode = OutboxMode.DispatcherOnly);
```

The worker connects to the **same outbox database** the application writes to (it needs no access to the application process) and serves exactly one scope; it publishes through the
configured transport (RabbitMQ by default; see below), creating the event exchange on first use because it never declared the type. Polling, leases, retries with backoff, poison handling, retention and
publisher confirms are the core dispatcher's, unchanged. There is deliberately **no HTTP enqueue API**: a remote write to another database would break local atomicity.

* **Samples:** [`Outbox.Writer`](../dotnet/samples/Outbox.Writer) (`POST /orders`, `?rollback=true`) and [`Outbox.Worker`](../dotnet/samples/Outbox.Worker); `docker compose --profile outbox up -d --build --wait` runs both against PostgreSQL and RabbitMQ.
* **Transport choice:** the sample worker reads `Messaging:Transport` (env `Messaging__Transport`): `rabbitmq` (default, unchanged), `azure` (`options.UseAzureServiceBus()`, settings in `Messaging:AzureServiceBus:*`, for example `ConnectionString`, `ProvisioningMode`) or `aws` (`options.UseAwsSnsSqs()`, `Messaging:AwsSnsSqs:*`: `Region`, `ServiceUrl`, `NamePrefix`, `ProvisioningMode`; credentials from the AWS default chain). Azure and AWS carry events only, as everywhere in .NET; an unknown value fails at startup. The worker never creates the table, whatever the transport.
* **Cross-SDK interop tool:** [`Outbox.Interop`](../dotnet/samples/Outbox.Interop) is test tooling with the command line every SDK's interop CLI shares: `write --scope S --contract C --text T` enqueues one prepared row (no registry) through the PostgreSQL store and prints `WROTE <id>`; `dispatch --scope S` creates the schema idempotently, starts the real `Outbox.Worker` with the interface variables (`POLYTRANSIT_POSTGRES_URL`, `POLYTRANSIT_TRANSPORT`, `POLYTRANSIT_AMQP_URL`, `POLYTRANSIT_ASB_CONNECTION_STRING`, `AWS_REGION`, `POLYTRANSIT_AWS_NAME_PREFIX`, `POLYTRANSIT_AWS_ENDPOINT_URL`) mapped onto its configuration, prints `READY` when `/health/ready` answers and stops the worker on SIGTERM. Build and run: `dotnet build samples/Outbox.Interop` then `dotnet samples/Outbox.Interop/bin/Debug/net10.0/Outbox.Interop.dll write ...` (building it also builds the worker).
* **Several workers:** run as many as you like per scope. Claims use `FOR UPDATE SKIP LOCKED` and leases, so no row is dispatched by two of them at once; a worker that dies mid-batch has its rows recovered when the lease expires (the unrecorded publish is then delivered again, same message id: at-least-once).
* **Graceful shutdown:** on stop the dispatcher finishes or releases its batch. Rows not yet handed to the transport are released without counting an attempt; a publish in flight keeps its attempt counted and is published again by the next claim.
* **Health:** `AddOutboxDispatcherCheck()` is unhealthy when the last dispatch round could not reach the database, or no round has finished for a long time while messaging is ready. It is healthy before the first round. Use it for readiness with `AddMessaging()` (the sample exposes `/health/live` and `/health/ready`).
* **Metrics** (meter `PolyTransit.Outbox`, tag `scope`): `polytransit.outbox.published`, `.retried`, `.poisoned`, `.claims_lost`, `.round_errors`. Backlog is a query (`SELECT count(*), min(created_at) FROM polytransit_outbox WHERE owner = '<scope>' AND state = 'pending'`); alert on a growing backlog, a rising `.poisoned`, and `.round_errors`.
* **Credentials:** use separate ones. For PostgreSQL the application's database role needs only `EXECUTE` on `polytransit_outbox_enqueue_v1` (plus its business tables) and the worker's only `EXECUTE` on the dispatcher functions and **no DDL** (run `outbox-postgres.sql` and `outbox-postgres-functions.sql` as migrations and use `createSchema: false`); the other stores need `INSERT` for the application and `SELECT, UPDATE, DELETE` for the worker. The worker holds the broker credential for publishing. A `WriterOnly` application still starts the messaging runtime (it validates messages against their contracts and the sample configures a transport), so it needs the contract registry settings, but it never publishes through the broker.
* **Failure behaviour:** a broker outage does not touch the application's transactions; rows wait and are published when it returns. A worker restart or absence only delays delivery. Rolled-back transactions leave no row, so nothing is ever published for them.

## SQL Server provider (PT-713)

```csharp
o.UseOutbox(b => b.UseSqlServer(connectionString, createSchema: false, scope: "orders"));   // package PolyTransit.Outbox.SqlServer
await outbox.EnqueueAsync(sqlTransaction, new OrderSubmitted(orderId, total, now));         // the same IMessageOutbox as with PostgreSQL
```

Pass the `SqlTransaction` of the connection that holds your business writes. The row is written on that connection, so it commits or rolls back with them. A transaction on a database with a different name is refused (`verifyDatabase: false` to opt out, for example behind an alias); server names are not compared, and the check needs `Initial Catalog` in the outbox connection string.

* **Time is UTC.** Leases, retry times, retention and the `created_at`/`sent_at`/`failed_at` columns are all `SYSUTCDATETIME()` (`datetime2(7)`), never local time and never an application clock.
* **Schema:** [outbox-sqlserver.sql](outbox-sqlserver.sql) is idempotent; run it as a migration and use `createSchema: false` in production (the application role then needs no DDL rights). The table is `dbo.polytransit_outbox` with an `owner` column for the scope.
* **Claiming:** one `UPDATE ... OUTPUT` over `TOP (n) ... WITH (UPDLOCK, READPAST, ROWLOCK)` ordered by `seq`, so concurrent dispatchers skip rows another holds. Lease fencing uses the claim token, as with PostgreSQL.
* **Ordering keys:** writers of one key serialize with a transaction-owned `sp_getapplock` (30 s timeout), so commit order equals sequence order. **Limitation:** a dispatcher round waits up to 1 second for a writer's *open* transaction that holds an earlier row of the same key, then returns nothing for that round (it retries on the next poll). Keep transactions that write ordered messages short.
* **EF Core:** `await db.Database.BeginTransactionAsync()` then pass `(SqlTransaction)efTx.GetDbTransaction()`; the same rules as for PostgreSQL apply (same database, execution strategy if retries are enabled).
* **Credentials:** the application needs `INSERT` on `dbo.polytransit_outbox`; a dispatcher worker needs `SELECT, UPDATE, DELETE`.
* **Limits:** contract, endpoint and ordering key are limited to 400 characters and the scope to 200; longer values are **rejected** with `ArgumentException` (never silently cut). Leases and retry delays are clamped to about 24 days. Claims use `OUTPUT ... INTO`, so triggers on the table are tolerated.

## MongoDB provider (PT-714)

```csharp
o.UseOutbox(b => b.UseMongoDb(connectionString, "orders", scope: "orders"));       // package PolyTransit.Outbox.MongoDb; or UseMongoDb(existingClient, "orders")
using var session = await client.StartSessionAsync();
await session.WithTransactionAsync(async (s, ct) =>
{
    await orders.InsertOneAsync(s, order, cancellationToken: ct);                    // your business write
    await outbox.EnqueueAsync(s, new OrderSubmitted(order.Id, order.Total, now));    // the same IMessageOutbox; the session is the transaction
    return 0;
});
```

* **Prerequisites (verified, never downgraded).** The deployment must be a **replica set or a sharded cluster**: multi-document transactions do not exist on a standalone `mongod`. The host **fails to start** with an actionable message otherwise (for development, a single-node replica set is enough: `mongod --replSet rs0`, then `rs.initiate()`). An enqueue with a session that has **no active transaction** throws, and a session from a client for a different deployment is refused (`OutboxTransactionMismatchException`); the message is never silently written outside your transaction. Use a majority write concern for your transactions (the MongoDB default for transactions) so a failover cannot lose a committed message.
* **All times are UTC** and come from the server clock (`$$NOW`) for leases, retry times and retention.
* **Claims** are one atomic `findOneAndUpdate` per row, so any number of dispatchers is safe; the lease is fenced with the claim token.
* **Ordering keys.** Each key has a small state document (`polytransit_outbox_keys`). Enqueueing with a key increments it **inside your transaction**, so two transactions that enqueue the same key conflict (`WriteConflict`, a `TransientTransactionError`) instead of waiting: use `WithTransactionAsync`, which retries, as MongoDB recommends. Commit order therefore equals key order. Only the first non-sent row of a key (the *head*) can be claimed; marking it sent (or discarding a poison head) promotes the next one in a dispatcher transaction. Throughput of one key is limited to the commit rate of that document; keys do not interact.
* **Schema:** [outbox-mongodb.js](outbox-mongodb.js) creates the collections and indexes (idempotent; otherwise the library does at start). Collections must exist before a transaction uses them, which is why they are created at start.
* **Sequence field:** claims are oldest-first by creation time (the writer's UTC clock; within a key, order is the key sequence). Unkeyed messages have no ordering guarantee anyway.
* **Key state cleanup:** a key's state document is deleted when its last non-sent row is marked sent or discarded, so the keys collection stays small.
* **Claim cost:** the due check uses the server clock inside the claim filter, so a very large backlog of rows that are all in retry back-off is scanned in creation order; keep retention and poison handling tidy.
* **Credentials:** both roles need `find`, `insert`, `update`, `remove` (`findAndModify`) on `polytransit_outbox` and `polytransit_outbox_keys`; the dispatcher also needs `createIndex`/`createCollection` unless you ran the script and set `createSchema: false`.

## RavenDB provider (PT-715)

```csharp
o.UseOutbox(b => b.UseRavenDb(documentStore, scope: "orders"));                     // package PolyTransit.Outbox.RavenDb; or UseRavenDb(urls, "database")
using var session = documentStore.OpenAsyncSession();
await session.StoreAsync(order);                                                    // your business document
await outbox.EnqueueAsync(session, new OrderSubmitted(order.Id, order.Total, now));  // the same IMessageOutbox; the session is the transaction
await session.SaveChangesAsync();                                                   // order and message commit together, or neither does
```

**What is atomic, exactly.** RavenDB commits everything one `SaveChangesAsync` sends as **one transaction on one database**. The outbox document, the key state document and your business documents written through the **same session** are in that transaction. Nothing is written until `SaveChangesAsync`; dropping the session writes nothing. A session for **another database** (`SessionOptions.Database`) or another cluster is refused (`CanJoin` false, `OutboxTransactionMismatchException`): its writes would not commit with the outbox row. No claim is made about several sessions, several databases or an external resource; use one session per unit of work.

* **Both transaction modes work.** A `SingleNode` session (the default) uses explicit change-vector checks, a `ClusterWide` session uses RavenDB's atomic guards. In a multi-node cluster a `SingleNode` transaction commits on one node and replicates afterwards; the dispatcher claims on its node, so keep the default (preferred node) read-balancing and accept that after a fail-over a row may be claimed twice. That is the at-least-once contract (stable message id), not a violation. `ClusterWide` sessions pay a consensus round per `SaveChangesAsync`; use them when your business data already needs them, and then pass `clusterWide: true` to `UseRavenDb` so the dispatcher's claims and key updates use the same atomic guards (do not mix modes on the same documents).
* **Claims** load the row and save it under optimistic concurrency (change vector): of two dispatchers racing for one row exactly one save succeeds. The lease is fenced with the claim token.
* **Ordering keys.** Each key has a state document (collection `PolyTransitOutboxKeys`, id hashed from the key). Enqueueing with a key updates it **in your session**, so two sessions that enqueue the same key conflict at `SaveChangesAsync` (`ConcurrencyException`, or `ClusterTransactionConcurrencyException` for cluster-wide sessions) instead of interleaving: **retry the whole unit of work** (re-open the session). Commit order equals key order. The key state keeps the ordered ids of the key's non-sent rows (so a very deep backlog of one key makes that small document larger); only the first (the *head*) is claimed, and marking it sent (or discarding poison) promotes the next row in one transaction, without any index query, and deletes the key state when it was the last. Keys are case-sensitive; RavenDB ids are not, so **scope names must differ by more than case**. Ordering uses the **key sequence in that document**, never a RavenDB identity or `HiLo` value: identities/HiLo are generated per node or per client and are not ordered across concurrent transactions, so they cannot define order.
* **Document ids** are `PolyTransitOutbox/{scope}/{messageId}`: the message id is the unique identity, and writing the same id twice conflicts.
* **Queries use a static index** (`PolyTransitOutbox/Dispatch`, created at start unless `createSchema: false`). Dispatcher queries wait for a non-stale index (up to 5 s, then use what the index has); every claim re-checks the document itself, so a lagging index can delay but never double-deliver.
* **All times are UTC.** RavenDB has no server-clock expression for writes, so leases, retry times and retention use the **UTC clock of the dispatcher process**; keep dispatcher clocks synchronized (a skew of a few seconds only shifts lease expiry).
* **Index definition** (for `createSchema: false`): map `from d in docs.PolyTransitOutbox select new { d.Owner, d.MessageId, d.State, d.CreatedAt, d.NextAttemptAt, d.LeaseUntil, d.OrderingKey, d.KeySeq, d.IsHead, d.SentAt }` named `PolyTransitOutbox/Dispatch`.
* The database must exist (the host **fails to start** with an actionable message otherwise).

## Not included

Exactly-once publishing, a global order, LISTEN/NOTIFY wake-ups (the dispatcher polls every `PollInterval`, default 1 s, and runs back-to-back while there is work),
and Python/TypeScript outboxes (PT-303 is .NET-only). `IOutboxStore` is the extension point for other databases.
