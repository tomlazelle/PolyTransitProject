# TypeScript / Node quickstart

Node 20+, ESM. From the repository root: `cd typescript && npm ci && npm run build`, then import from `polytransit`.
Prerequisite: the broker and registry from the [quickstart overview](README.md).

TypeScript works with the contract's JSON directly, so **defining the message is declaring which contract you use**; the
schema comes from the registry at startup. Add a type for your own convenience if you like; the SDK validates at runtime.

## Publish

```ts
import { randomUUID } from "node:crypto";
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "order-producer",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost:5672/",
});
m.publishes("orders.order-submitted:1.0");               // declare the contract (name:version)

await m.start();                                          // fetch contracts, connect, declare topology
await m.publish("orders.order-submitted", {
  orderId: randomUUID(),
  total: 125.5,
  submittedAt: new Date().toISOString(),
});                                                       // resolves once the broker confirmed it
await m.stop();
```

A payload that breaks the contract (for example `total: -5`) rejects before anything is sent.

## Consume

```ts
import { Messaging } from "polytransit";

const m = new Messaging({
  applicationName: "order-consumer",
  registryUrl: "http://localhost:5050",
  amqpUrl: "amqp://guest:guest@localhost:5672/",
});
m.consumes("orders.order-submitted:1.0", async (ctx) => {   // only validated messages arrive here
  console.log("order", ctx.payload.orderId, "total", ctx.payload.total, "from", ctx.source);
  // throw to have the message retried, then moved to the error queue
});

await m.start();
process.on("SIGTERM", async () => { await m.stop(); process.exit(0); });   // lets in-flight handlers finish
```

Run the consumer first, then the producer. More options (retry, idempotency inbox, cancellation): [typescript/README.md](../../typescript/README.md).
