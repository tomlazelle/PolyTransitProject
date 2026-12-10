# ADR 004: Transactional outbox (.NET, PostgreSQL)

Status: accepted (PT-303). Protocol impact: **none**. The message that reaches the broker is byte-for-byte what `publish` / `send` would have sent.

## Context

`publish` confirms the message with the broker, but a service that changes its database and then publishes can crash, or find the broker
down, between the two: the business change committed and the message was lost. There is no transaction spanning a database and a broker,
and this framework does not pretend there is one. The outbox moves the problem into one place where it can be solved: the message is
written to the **same database, in the same local transaction** as the business change. A separate dispatcher publishes committed rows
afterwards, retrying until the broker confirms. The result is **at-least-once**: a committed change eventually produces its message, and
the message may be published more than once.

## Decision

### What is atomic, and what is not

* Atomic: the business rows and the outbox row, because they are written through one `NpgsqlTransaction` on one PostgreSQL database.
  If it rolls back, neither exists.
* Not atomic: the outbox row and the broker. The dispatcher publishes after commit. There is no claim of atomicity across separate stores.
* An outbox in a different database from the business data gives no atomicity; the API takes your transaction, so you cannot do that by accident.

### Writing

`IPostgresOutbox.EnqueueAsync(transaction, message, options)` (an event) and `EnqueueSendAsync(transaction, endpoint, command, options)`
(a command, [commands.md](../commands.md)) run the **normal publish pipeline up to the transport**: the message type must be registered
(`AddPublisher<T>` / `AddCommandSender<T>`), the payload is validated against its contract, the envelope and headers (including correlation
and `traceparent`) are built, and a new `messageId` is chosen. A message that does not satisfy its contract fails *inside your transaction*, not
later in the background. The envelope JSON and headers are stored as they will go on the wire, so the wire message does not depend on .NET
or on the dispatcher that eventually sends it.

### Dispatching

A hosted service (`OutboxDispatcher`) repeats: claim a bounded batch, publish each row through the configured transport, record the result.

* **Claim.** `SELECT ... FOR UPDATE SKIP LOCKED` picks pending rows that are due (`next_attempt_at <= now()`) and not leased, in `seq` order, sets a **lease**
  (`lease_until`, database clock) and a claim token, and counts the attempt. Any number of dispatcher instances can run: they never claim the same row.
* **Success.** The transport returned normally (the broker **confirmed**): the row becomes `sent`. Only the claim holder's token can write the result.
* **Failure.** Any failure (not confirmed, broker down, rejected, unknown outcome, endpoint not found for a command) schedules the next attempt at
  `now() + delay(attempts)` (the exponential ladder of [ADR 001](001-delayed-retry-topology.md), `RetrySchedule`).
  After `MaxAttempts` the row is **poison**: state `failed`, kept for an operator, never retried automatically.
* **Crash.** A dispatcher that dies keeps its rows leased until `lease_until`; then another claims them. The attempt that crashed counts
  (it was counted at claim), so a record that kills its dispatcher repeatedly ends as poison instead of looping forever.
* **Message id reuse.** Every attempt publishes the stored `messageId`. After an ambiguous confirm (timeout, connection lost) the retry cannot be told
  from the original, which is exactly what consumer-side deduplication by `messageId` ([idempotency.md](../idempotency.md)) is for.
* **At-least-once.** A message is published again if the dispatcher crashes after the broker confirmed but before the row was marked sent, or if a lease
  expires while a slow publish is in flight. Choose `Lease` well above the confirm timeout.

### Ordering

* Without an ordering key there is **no ordering guarantee** across messages (several dispatchers, retries). A single dispatcher claims in `seq` order.
* With `OrderingKey` set, rows of one key are published **one at a time, in `seq` order**: a row is claimable only when no earlier row of its key is still
  `pending` or `failed`. A retrying or in-flight predecessor therefore holds its successors back. A poison row **blocks its key** until an operator
  requeues or discards it. Rows of different keys do not wait for each other. The cost is throughput: one message per key per claim round.
* Order is by `seq` = the order the *inserts* got their sequence numbers, which can differ from commit order when transactions overlap. Use one key per
  aggregate and write that aggregate's messages in one transaction order if this matters.

### Operations

`IOutboxStore.RequeueFailedAsync(messageId)` returns a poison row to `pending` (attempts reset); `DiscardFailedAsync(messageId)` deletes it, which also
unblocks its ordering key. Sent rows are deleted after `Retention` (default 7 days) by the dispatcher.

### Not done

Exactly-once publish, a global order, an outbox for Python/TypeScript (PT-303 is .NET-only), LISTEN/NOTIFY wake-ups (the dispatcher polls), and
outboxes on other databases (`IOutboxStore` is the extension point).

## Consequences

* The business database becomes part of the publish path: it must be reachable to write, and the table grows while the broker is down.
* Consumers must tolerate duplicates; the inbox is the recommended partner.
