// Tiny CLI used by the cross-language interop matrix (interop/run.py). Requires `npm run build`.
//   interop.mjs consume <application-name>   prints READY, then one 'RECEIVED <contract> <orderId> <source>' per message
//   interop.mjs produce <source-name>        publishes one order-submitted and one order-cancelled, prints the order id
//   interop.mjs send <source-name> <endpoint> <order-id>   sends one orders.cancel-order command to the endpoint, prints {"orderId"} or {"error"}
//   interop.mjs trace <application-name>     prints READY; consumes order-cancelled and prints this SDK's spans as 'SPAN <json>' lines
import { randomUUID } from "node:crypto";
import { EndpointNotFoundError, Messaging } from "../dist/index.js";

const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL ?? "http://localhost:5050";
const amqpUrl = process.env.POLYTRANSIT_AMQP_URL ?? "amqp://guest:guest@localhost:5672/";
const SUBMITTED = "orders.order-submitted:1.0";
const CANCELLED = "orders.order-cancelled:1.0";
const CANCEL_ORDER = "orders.cancel-order:1.0"; // used as a command
const [mode, name, endpoint, orderIdArg] = process.argv.slice(2);

if (mode === "trace") {
  const { context, trace } = await import("@opentelemetry/api");
  const { AsyncLocalStorageContextManager } = await import("@opentelemetry/context-async-hooks");
  const { BasicTracerProvider, SimpleSpanProcessor } = await import("@opentelemetry/sdk-trace-base");
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const exporter = {
    export(spans, done) {
      for (const s of spans) {
        if (s.instrumentationScope.name !== "polytransit") continue;
        const a = s.attributes;
        console.log("SPAN " + JSON.stringify({
          sdk: "typescript", kind: ["internal", "server", "client", "producer", "consumer"][s.kind], name: s.name,
          trace: s.spanContext().traceId, span: s.spanContext().spanId, parent: s.parentSpanContext?.spanId ?? null,
          message: a["messaging.message.id"], correlation: a["messaging.message.conversation_id"], causation: a["polytransit.message.causation_id"],
        }));
      }
      done({ code: 0 });
    },
    shutdown: async () => {},
  };
  trace.setGlobalTracerProvider(new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(exporter)] }));
}

const m = new Messaging({ applicationName: name, registryUrl, amqpUrl });
if (mode === "trace") {
  m.consumes(CANCELLED, async () => {});
  await m.start();
  console.log("READY");
  process.on("SIGTERM", async () => { await m.stop(); process.exit(0); });
} else if (mode === "consume") {
  const on = (ctx) => console.log("RECEIVED", ctx.contract.name, ctx.payload.orderId, ctx.source);
  m.consumes(SUBMITTED, on);
  m.consumes(CANCELLED, on);
  m.handles(CANCEL_ORDER, (ctx) => console.log("COMMAND", ctx.payload.orderId, ctx.source));
  await m.start();
  console.log("READY");
  process.on("SIGTERM", async () => { await m.stop(); process.exit(0); });
} else if (mode === "send") {
  m.sends(CANCEL_ORDER);
  await m.start();
  try {
    await m.send("orders.cancel-order", endpoint, { orderId: orderIdArg, reason: "interop" });
    console.log(JSON.stringify({ orderId: orderIdArg }));
  } catch (e) {
    if (!(e instanceof EndpointNotFoundError)) throw e;
    console.log(JSON.stringify({ error: "EndpointNotFound" }));
  }
  await m.stop();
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
