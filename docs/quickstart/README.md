# Quickstart: define, publish, consume

Each guide is short and does the same three things with the same contract, so the SDKs can talk to each other:

1. **Define** a message (a contract).
2. **Publish** it.
3. **Consume** it.

| Language | Guide |
| --- | --- |
| .NET 10 | [dotnet.md](dotnet.md) |
| Python 3.11+ | [python.md](python.md) |
| TypeScript / Node 20+ | [typescript.md](typescript.md) |
| Go 1.26+ | [go.md](go.md) |

## Before you start: the contract and a local broker

A message is defined by a **contract**: a JSON Schema file, the same for every language. Contracts live in
[`contracts/`](../../contracts) as `<domain>/<name>/<version>.json`. This is the one used below
(`contracts/orders/order-submitted/1.0.json`):

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "orders.order-submitted:1.0",
  "type": "object",
  "additionalProperties": false,
  "required": ["orderId", "total", "submittedAt"],
  "properties": {
    "orderId": { "type": "string", "format": "uuid" },
    "total": { "type": "number", "minimum": 0 },
    "submittedAt": { "type": "string", "format": "date-time" }
  }
}
```

Start RabbitMQ and the Contract Registry (the registry seeds everything in `contracts/` at startup):

```bash
docker compose up -d rabbitmq contract-registry
```

To add your own contract, put a new file in `contracts/` and restart the registry, or `POST /contracts` to it with
`{"name": "...", "version": "1.0", "schemaType": "json-schema", "schemaVersion": "2020-12", "schema": { ... }}`.
Versions are immutable: change a contract by adding a new version.

Every program below uses these settings (all SDKs read the same values):

| Setting | Local value |
| --- | --- |
| Registry URL | `http://localhost:5050` |
| AMQP URL | `amqp://guest:guest@localhost:5672/` |
| Application name | any name unique to your app; it names your queues (`<app>.<contract>`) |

What you get for free: the payload is validated against the contract **before** it is published (an invalid one raises
and never reaches the broker), and again **before** your handler runs (an invalid inbound message goes to
`<queue>._invalid`). A handler that throws is retried with a delay, then moved to `<queue>._error`.

Next: [delivery semantics](../delivery-semantics.md), [idempotent consumers](../idempotency.md),
[inspecting and replaying failures](../operations.md), and the [wire protocol](../protocol.md).
