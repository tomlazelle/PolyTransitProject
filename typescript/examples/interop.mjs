// Tiny CLI used by the cross-language interop matrix (interop/run.py). Requires `npm run build`.
//   interop.mjs consume <application-name>   prints READY, then one 'RECEIVED <contract> <orderId> <source>' per message
//   interop.mjs produce <source-name>        publishes one order-submitted and one order-cancelled, prints the order id
import { randomUUID } from "node:crypto";
import { Messaging } from "../dist/index.js";

const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL ?? "http://localhost:5050";
const amqpUrl = process.env.POLYTRANSIT_AMQP_URL ?? "amqp://guest:guest@localhost:5672/";
const SUBMITTED = "orders.order-submitted:1.0";
const CANCELLED = "orders.order-cancelled:1.0";
const [mode, name] = process.argv.slice(2);

const m = new Messaging({ applicationName: name, registryUrl, amqpUrl });
if (mode === "consume") {
  const on = (ctx) => console.log("RECEIVED", ctx.contract.name, ctx.payload.orderId, ctx.source);
  m.consumes(SUBMITTED, on);
  m.consumes(CANCELLED, on);
  await m.start();
  console.log("READY");
  process.on("SIGTERM", async () => { await m.stop(); process.exit(0); });
} else {
  m.publishes(SUBMITTED);
  m.publishes(CANCELLED);
  const orderId = randomUUID();
  await m.start();
  await m.publish("orders.order-submitted", { orderId, total: 19.99, submittedAt: "2026-10-02T20:30:00Z" });
  await m.publish("orders.order-cancelled", { orderId, reason: "interop", cancelledAt: "2026-10-02T21:00:00Z" });
  await m.stop();
  console.log(JSON.stringify({ orderId }));
}
