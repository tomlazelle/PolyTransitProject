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
