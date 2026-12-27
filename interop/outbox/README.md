# Cross-SDK outbox interop

Proves that a row written by any SDK into the shared `polytransit_outbox` table is dispatched by any SDK's dispatcher over a transport and received under the same message id: every writer × every dispatcher (4 × 4 = 16 pairs) per transport.

Each SDK has a small CLI (test tooling, nothing here ships in a package) with the same commands: `write --scope S --contract C --text T` (prints `WROTE <id>`), `dispatch --scope S` (prints `READY`, runs until SIGTERM) and, in Python only, `consume --contract C --app A` (prints `READY`, then `RECEIVED <id> <writer>`). The .NET dispatcher is the real sample `dotnet/samples/Outbox.Worker`.

```
bash interop/outbox/build.sh
export POLYTRANSIT_POSTGRES_URL=postgresql://polytransit:polytransit@localhost:5432/polytransit
python interop/outbox/run.py --transport rabbitmq   # POLYTRANSIT_AMQP_URL
python interop/outbox/run.py --transport aws        # AWS_REGION + credentials; POLYTRANSIT_AWS_NAME_PREFIX (default ptsmoke-), POLYTRANSIT_AWS_ENDPOINT_URL for LocalStack
python interop/outbox/run.py --transport azure      # POLYTRANSIT_ASB_CONNECTION_STRING
```

Each pair uses a fresh scope and contract, starts the consumer and the dispatcher, writes one row and passes only if the consumer receives the same message id and the row ends `sent`. The driver exits non-zero if any pair fails. CI runs RabbitMQ and LocalStack on every push; the real clouds run in the `live-cloud` workflow (`docs/live-cloud.md`).

## Failure windows (`failure.py`)

`python interop/outbox/failure.py --transport rabbitmq|aws|azure` runs three scenarios against each SDK's dispatcher (4 x 3 = 12 per transport), with a Python consumer subscribed first:

| Scenario | What it proves |
| --- | --- |
| `crash_after_publish` | A dispatcher claimed the row, published it and died before recording the result. The next dispatcher leaves the row alone while the dead one's lease lasts, then publishes it again: the consumer sees the same message id twice, the row ends `sent`, nothing is lost. |
| `stale_claim_fenced` | A dispatcher claimed the row and stalled without publishing. The dispatcher under test publishes it once after the lease ends; the stalled one's late `complete` and `fail` with its old fencing token are refused and the row stays `sent`. |
| `poison_blocks_key` | Two rows share an ordering key and the first is poison. The dispatcher publishes neither past it; after `polytransit_outbox_requeue_failed_v1` it publishes both, in key order: the first row's `sent_at` is not later than the second's on every transport, and the consumer receives them in that order on RabbitMQ only (a standard SQS queue or a topic subscription does not guarantee delivery order, #461). |

The crashed or stalled dispatcher is **simulated by the script**: it claims, publishes and records results through the shared stored functions (`polytransit_outbox_claim_v1`, `_complete_v1`, `_fail_v1`), which is exactly what every SDK does, and the lease is ended on the database clock instead of waiting for it. A real `kill -9` of each language's dispatcher is not exercised: its timing around the publish is not controllable, and the outcome in the table is the same state. The keyed rows are written through `polytransit_outbox_enqueue_v1` directly because only the .NET writer sets ordering keys. Run it with the same environment as `run.py`; CI runs it on RabbitMQ and LocalStack after the pair run.
