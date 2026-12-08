// Barista service (TypeScript SDK): makes the drinks.
//
// Consumes  coffee.drink-requested
// Publishes coffee.drink-started, then (after brewing) coffee.drink-ready
import { Messaging } from "polytransit";

const log = (msg) => console.log(`${new Date().toISOString()} barista-service: ${msg}`);
const baristaName = process.env.BARISTA_NAME ?? "Sam";
const brewMs = { tall: 1000, grande: 1500, venti: 2000 }; // venti takes longer
const speed = Number(process.env.BREW_SPEED ?? "1");

const m = new Messaging({
  applicationName: "barista-service",
  registryUrl: process.env.POLYTRANSIT_REGISTRY_URL ?? "http://localhost:5050",
  amqpUrl: process.env.POLYTRANSIT_AMQP_URL ?? "amqp://guest:guest@localhost:5672/",
  startupRetryTimeoutMs: 60_000,
  logger: { info: () => {}, warn: (s) => log(`WARN ${s}`), error: (s) => log(`ERROR ${s}`) },
});
m.publishes("coffee.drink-started:1.0");
m.publishes("coffee.drink-ready:1.0");

m.consumes("coffee.drink-requested:1.0", async (ctx) => {
  const d = ctx.payload;
  log(`${baristaName} starts a ${d.size} ${d.drink} (${d.milk} milk, +${d.extraShots} shots) for ${d.customerName}`);
  await m.publish("coffee.drink-started", {
    orderId: d.orderId, drinkId: d.drinkId, baristaName, startedAt: new Date().toISOString(),
  }, { causationId: ctx.messageId });

  await new Promise((r) => setTimeout(r, (brewMs[d.size] ?? 1500) * speed));

  await m.publish("coffee.drink-ready", { orderId: d.orderId, drinkId: d.drinkId, readyAt: new Date().toISOString() },
    { causationId: ctx.messageId });
  log(`drink ${d.drinkId} for ${d.customerName} is ready`);
});

await m.start();
log("barista-service ready");

for (const sig of ["SIGINT", "SIGTERM"]) {
  process.on(sig, async () => {
    await m.stop();
    process.exit(0);
  });
}
