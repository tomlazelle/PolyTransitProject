# ADR 001: Delayed consumer retry through broker wait queues

Status: accepted (PT-101). Protocol impact: additive; protocol version stays `1`.

## Context

Until now a failing handler was retried by republishing the message to the consumer queue immediately, up to five attempts.
A transient fault (a database restart, a rate limit) was therefore burned through in milliseconds. We need a delay between
attempts that:

* survives a consumer restart (the wait must live in the broker, not in a timer in process memory),
* is the same in every SDK and observable in the topology,
* keeps the at-least-once guarantee: a message is never dropped by the retry machinery.

## Options

1. **Per-message TTL on one delay queue.** RabbitMQ only expires a message when it reaches the head of the queue, so a message
   with a short TTL waits behind one with a long TTL (head-of-line blocking). Rejected.
2. **Delayed-message exchange plugin.** Needs a plugin the operator may not run, and is not durable across node failures the
   way queues are. Rejected for a library that should work on a stock broker.
3. **One uniform-TTL wait queue per distinct delay (chosen).** Every message in a queue has the same TTL, so expiry order equals
   arrival order and nothing blocks. Expired messages dead-letter through the default exchange back to the consumer queue.
4. **In-process timer.** Loses the message's wait on restart, and an unacked message holds a prefetch slot. Rejected.

## Decision

### Schedule

delay(n) = min(`max`, round(`initial` × `factor`^(n−1))) milliseconds, where n is the number of the attempt that just failed
(1 = first). Rounding is half-up; the minimum is 1 ms. Defaults: initial 1 s, factor 2, max 60 s, 5 attempts in total.
**Jitter** is binary: each retry waits either delay(n) or half of it (random < 0.5 picks the full delay). Binary rather than
uniform jitter keeps the set of delays finite. `initial = 0` means immediate redelivery to the consumer queue (the previous
behaviour, no wait queues). Attempt `maxAttempts` failing is not retried; it goes to the error queue. The vectors in
`conformance/retry/*.json` pin the ladder, the rounding, the cap and the queue set for every SDK.

### Topology

For every consumer queue `Q` and every delay `d` in the schedule's *tiers* (all base delays for attempts 1…max−1 plus their
halves when jitter is on), the consumer declares at start:

| Queue | Arguments |
| --- | --- |
| `Q._retry.<d>` (durable) | `x-queue-type = quorum`, `x-dead-letter-strategy = at-least-once`, `x-overflow = reject-publish`, `x-message-ttl = d`, `x-dead-letter-exchange = ""`, `x-dead-letter-routing-key = Q` |

Because the set of tiers is computed from configuration, declaring them at start means the queue always exists before the
first retry. If instances of one application disagree on the schedule, queue arguments conflict only for the same name, i.e.
the same `d`, and those are identical by construction.

### Message flow

On a handler failure with attempts remaining the consumer publishes a **confirmed, mandatory** copy to
`Q._retry.<delay(n)>` through the default exchange, **then** ACKs the original. `mandatory` makes a missing wait queue fail
loudly (each SDK correlates a return with its own transfer by a per-transfer AMQP `correlation_id`, never by the optional message id) (the original is returned to the broker) instead of silently dropping the copy. Body and application headers are kept;
the broker's own `x-death` / `x-first-death-*` headers are removed so counting never depends on them; `x-retry-count` is
the only attempt counter. Added headers:

| Header | Value |
| --- | --- |
| `x-retry-count` | Failed attempts so far |
| `x-retry-reason` | Reason from the latest failure |
| `x-retry-timestamp` | ISO-8601 time of the latest failure |
| `x-original-queue` | The consumer queue the message belongs to (also added to `_invalid` and `_error` copies) |

Wait queues are quorum queues with at-least-once dead-lettering (this needs `reject-publish` overflow), so an expired message is
not lost if the consumer queue's node is briefly unavailable, and a parked message survives a node failure. When the TTL elapses the broker dead-letters the message into `Q` and any instance of the application may take it.

### Failure handling

* If the copy cannot be confirmed (connection loss, nack, return), the original is **nacked with requeue** after a one second
  pause, so a broken retry path cannot cause a hot redelivery loop, and nothing is lost.
* Invalid messages (contract failures) are never retried.
* Shutdown: a message parked in a wait queue stays there; it is redelivered after its TTL whenever a consumer is running.

## Consequences

* **Ordering is not preserved across a retry.** A retried message re-enters the queue behind messages that arrived during its
  wait. Consumers needing order must handle it themselves (for example by sequence numbers).
* Wait queues are durable and visible in the management UI; `messages_ready` in `Q._retry.*` is the retry backlog.
* A delay change in configuration creates new tier queues; old ones drain and may be deleted by an operator.
* Competing instances do not amplify retries: each failure creates exactly one copy.
* Cost is up to `2 × (max−1)` extra queues per consumer queue with jitter; the defaults declare 8 (500 ms … 8 s).
