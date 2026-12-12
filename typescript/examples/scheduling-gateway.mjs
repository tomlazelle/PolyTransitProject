// Scheduling through the PolyTransit scheduling gateway (PT-631 native PostgreSQL scheduler; the same client serves Hangfire and Quartz). Requires `npm run build`.
//   POLYTRANSIT_GATEWAY_BACKEND=postgres docker compose --profile gateway up -d --build --wait
//   node examples/scheduling-gateway.mjs
// The gateway listens on http://localhost:5052 (auth disabled in the compose file; a real deployment passes token). 202 means durable, not delivered:
// the message is published, once the due time passes, by the gateway's dispatcher, at-least-once with the message id returned here.
import { randomUUID } from "node:crypto";
import { Messaging, Scheduler, createProvider } from "../dist/index.js";

const gateway = process.env.POLYTRANSIT_SCHEDULING_GATEWAY_URL ?? "http://localhost:5052";
const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL ?? "http://localhost:5050";
const amqpUrl = process.env.POLYTRANSIT_AMQP_URL ?? "amqp://guest:guest@localhost/";

const received = [];
const consumer = new Messaging({ applicationName: "ts-sched-demo", registryUrl, amqpUrl });
consumer.consumes("orders.order-cancelled:1.0", async (ctx) => {
  received.push(ctx);
  console.log("delivered:", ctx.payload.orderId, "message", ctx.messageId);
});
await consumer.start();

const scheduler = new Scheduler({ provider: createProvider("native", { baseUrl: gateway, token: process.env.POLYTRANSIT_SCHEDULING_TOKEN }), registryUrl });
scheduler.events("orders.order-cancelled:1.0");
await scheduler.start();

const orderId = randomUUID();
const result = await scheduler.scheduleEvent(
  "orders.order-cancelled", { orderId, reason: "payment window expired", cancelledAt: "2030-01-01T00:00:00Z" }, new Date(Date.now() + 5000), { idempotencyKey: `expire:${orderId}` });
console.log("scheduled:", result.id, result.outcome, "message", result.messageId);
for (let i = 0; i < 60 && received.length === 0; i++) await new Promise((r) => setTimeout(r, 500));
console.log("status:", (await scheduler.getStatus(result.id))?.status);
await scheduler.close();
await consumer.stop();
