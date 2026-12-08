# Operating PolyTransit: failed messages

A message ends up in `<queue>._error` when the handler kept failing, or in `<queue>._invalid` when it broke the contract
(see [protocol.md](protocol.md) sections 6.2 and 6.3). Nothing is ever deleted automatically. The admin tools let an operator
look at those queues and send messages back, without using the RabbitMQ management UI.

| SDK | Tool |
| --- | --- |
| .NET | `dotnet tool install PolyTransit.Admin` → `polytransit-admin`; library: `PolyTransit.RabbitMQ.Admin.FailedMessageAdmin` |
| Python | `polytransit-admin` (installed with the package); library: `polytransit.admin` |
| TypeScript | `polytransit-admin` (installed with the package); library: `polytransit/admin` |

All three behave identically and can replay messages written by any SDK.

## Inspect

```bash
export POLYTRANSIT_AMQP_URL=amqp://ops:secret@broker:5672/
polytransit-admin inspect orders-service.orders.order-submitted._error --limit 20
```

Prints, per message: `messageId`, `kind`, `queue`, `originalQueue`, `contract`, `contractVersion`, `reason`, `failedAt`,
`consumer`, `retryCount`, `replayCount`, `sizeBytes`. For invalid messages `errors` lists only the failing paths; the validation text can quote payload values, so it appears with `--show-payload` only. **The payload is not shown** because it
may contain personal or secret data; add `--show-payload` when you need it. Inspecting does not consume: messages are read and
put straight back (they may change position in the queue).

## Replay

```bash
polytransit-admin replay orders-service.orders.order-submitted._error --dry-run          # what would happen
polytransit-admin replay orders-service.orders.order-submitted._error --id <messageId>   # one message
polytransit-admin replay orders-service.orders.order-submitted._error --limit 50         # the first 50
```

* A replay moves messages **back to the queue named in `x-original-queue`** (the queue the consumer reads), so only the
  application that failed sees them again.
* The copy is published with publisher confirms and as `mandatory`; **only after the broker confirmed it is the original removed**.
  If the publish fails (broker down, target queue missing) the original stays where it was, the run stops and reports the failure
  (exit code 1).
* The **message id is preserved**, as is everything else except the failure and retry metadata. The copy loses
  `x-error-*`, `x-invalid-*` and `x-retry-*`, so it gets its full set of attempts again (the retry counter is reset
  deliberately: an operator replays after fixing the cause). It gains `x-replay-count` (incremented on every replay),
  `x-replayed-at` and `x-replayed-from`.
* A batch is capped (`--limit`, default 10, at most 1000). `Ctrl+C` stops between messages (the current one finishes first); whatever was not replayed stays put. A message id is replayed at most once per run, even if a running consumer sends it straight back. If the scan limit (10,000 messages) is hit before the queue was fully searched, the report says `incomplete` and the exit code is 1.
* Replaying an `_invalid` message sends it back to the consumer, which validates it again. Do that after fixing the consumer's
  contract version or the data, otherwise it returns to `_invalid` with `x-replay-count` increased.
* Replaying is at-least-once: if the tool is killed after the broker confirmed the copy but before the original was acknowledged,
  the message exists twice. Consumers should be idempotent (PT-103); the preserved message id is the deduplication key.

## Access control

The tools speak AMQP with the credentials you give them. There is no HTTP endpoint and no unauthenticated mode, and none should
be added. Create a dedicated RabbitMQ user for operators instead of reusing application credentials:

```bash
rabbitmqctl add_user ops '<password>'
# configure: nothing; write: the default exchange only (replay); read: the failure queues only (inspect and replay)
rabbitmqctl set_permissions -p / ops '^$' '^amq\.default$' '^.*\._(error|invalid)$'
```

This grant was checked against a real broker: inspect and replay both work with it.

Grant it only to people allowed to see failed message metadata and to re-inject messages, and keep the credentials out of
shell history (use the environment variable, not `--amqp-url`).
