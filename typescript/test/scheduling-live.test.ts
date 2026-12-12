// End to end against a running stack: the scheduling gateway (any backend), PostgreSQL, RabbitMQ and the Contract Registry.
//
//   POLYTRANSIT_GATEWAY_BACKEND=postgres docker compose --profile gateway up -d --build --wait
//   POLYTRANSIT_SCHEDULING_GATEWAY_URL=http://localhost:5052 POLYTRANSIT_AMQP_URL=amqp://guest:guest@localhost/ POLYTRANSIT_REGISTRY_URL=http://localhost:5050 \
//     node node_modules/vitest/vitest.mjs run test/scheduling-live.test.ts
//
// POLYTRANSIT_SCHEDULING_PROVIDER names the backend the gateway runs (native | hangfire; quartz arrives with PT-633; default native).
// Set POLYTRANSIT_SCHEDULING_COMPOSE=1 as well to run the restart and broker-outage tests, which stop and start the compose services.
// Without the variables these tests are skipped.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  ContractValidationError, Messaging, Scheduler, ScheduleConflictError, SchedulerUnavailableError, createProvider, type MessageContext, type ScheduleStatus,
} from "../src/index.js";
import { GatewayScheduleProvider } from "../src/scheduling-gateway.js";

const GATEWAY = process.env["POLYTRANSIT_SCHEDULING_GATEWAY_URL"];
const AMQP = process.env["POLYTRANSIT_AMQP_URL"];
const REGISTRY = process.env["POLYTRANSIT_REGISTRY_URL"];
const TOKEN = process.env["POLYTRANSIT_SCHEDULING_TOKEN"];
const PROVIDER = process.env["POLYTRANSIT_SCHEDULING_PROVIDER"] ?? "native";
const COMPOSE = process.env["POLYTRANSIT_SCHEDULING_COMPOSE"] === "1";
const BACKEND_NAME: Record<string, string> = { native: "native-postgres", hangfire: "hangfire", quartz: "quartz" };
const live = GATEWAY && AMQP && REGISTRY ? describe : describe.skip;
const composeIt = COMPOSE ? it : it.skip;
const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..", "..");

const CANCELLED = "orders.order-cancelled:1.0";
const order = () => ({ orderId: randomUUID(), reason: "payment window expired", cancelledAt: "2031-01-01T00:00:00Z" });
const scheduler = () => {
  const s = new Scheduler({ provider: createProvider(PROVIDER, { baseUrl: GATEWAY, token: TOKEN }), registryUrl: REGISTRY! }); // validated here AND by the gateway
  s.events(CANCELLED);
  return s;
};
const compose = (...args: string[]) => execFileSync("docker", ["compose", "--profile", "gateway", ...args], { cwd: ROOT, timeout: 180_000, stdio: "pipe" });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function until(pred: () => boolean | Promise<boolean>, ms: number) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await pred()) return true;
    await sleep(200);
  }
  return false;
}

async function consumer(got: MessageContext[]) {
  const m = new Messaging({ applicationName: "vitest-sched-" + randomUUID().slice(0, 8), registryUrl: REGISTRY!, amqpUrl: AMQP! });
  m.consumes(CANCELLED, async (ctx) => { got.push(ctx); });
  await m.start(); // the queue must exist before the dispatch, or the broker drops the event
  return m;
}

const untilStatus = (s: Scheduler, id: string, status: ScheduleStatus, ms: number) => until(async () => (await s.getStatus(id))?.status === status, ms);

live("scheduling gateway, end to end", () => {
  it("a scheduled event is delivered with the scheduled message id, and accepted is not delivered", async () => {
    const got: MessageContext[] = [];
    const c = await consumer(got);
    const s = scheduler();
    try {
      await s.start();
      expect(s.capabilities).toMatchObject({ provider: BACKEND_NAME[PROVIDER], cancel: true, reschedule: true, idempotentCreate: true, durable: true });
      const payload = order();
      const r = await s.scheduleEvent("orders.order-cancelled", payload, new Date(Date.now() + 3000), { idempotencyKey: randomUUID(), correlationId: "corr-1" });
      expect(r).toMatchObject({ outcome: "created", status: "scheduled" });
      expect(got).toHaveLength(0);
      expect(await until(() => got.length > 0, 30_000)).toBe(true);
      expect(got[0]).toMatchObject({ payload, messageId: r.messageId, correlationId: "corr-1" });
      expect(await untilStatus(s, r.id, "dispatched", 15_000)).toBe(true);
    } finally {
      await s.close();
      await c.stop();
    }
  }, 60_000);

  it("idempotency, status, reschedule, cancel and validation against the real gateway", async () => {
    const s = scheduler();
    await s.start();
    try {
      const due = new Date(Date.now() + 3_600_000);
      const key = randomUUID();
      const payload = order();
      const first = await s.scheduleEvent("orders.order-cancelled", payload, due, { idempotencyKey: key });
      const again = await s.scheduleEvent("orders.order-cancelled", payload, due, { idempotencyKey: key });
      expect(again).toMatchObject({ outcome: "alreadyExists", id: first.id, messageId: first.messageId });
      await expect(s.scheduleEvent("orders.order-cancelled", order(), due, { idempotencyKey: key })).rejects.toBeInstanceOf(ScheduleConflictError);

      const info = await s.getStatus(first.id);
      expect(info).toMatchObject({ status: "scheduled", messageId: first.messageId });
      expect(Math.abs(info!.dueAtUtc.getTime() - due.getTime())).toBeLessThan(2);

      const later = new Date(due.getTime() + 600_000);
      const moved = await s.reschedule(first.id, later);
      expect(moved.outcome).toBe("rescheduled");
      expect(Math.abs(moved.dueAtUtc!.getTime() - later.getTime())).toBeLessThan(2);
      expect((await s.getStatus(first.id))!.messageId).toBe(first.messageId);

      expect(await s.cancel(first.id)).toBe("cancelled");
      expect(await s.cancel(first.id)).toBe("alreadyCancelled");
      expect((await s.reschedule(first.id, later)).outcome).toBe("cancelled");
      expect(await s.cancel("sch_" + "0".repeat(32))).toBe("notFound");
      expect(await s.getStatus("sch_" + "0".repeat(32))).toBeUndefined();

      await expect(s.scheduleEvent("orders.order-cancelled", { ...order(), reason: "" }, due)).rejects.toBeInstanceOf(ContractValidationError); // refused locally
    } finally {
      await s.close();
    }
  }, 60_000);

  it("a retry after a lost response with the same key finds the same schedule", async () => {
    const key = randomUUID();
    const due = new Date(Date.now() + 3_600_000);
    const payload = order();
    const real = fetch;
    let lose = true;
    const lossy = (async (url: string, init: RequestInit) => {
      const res = await real(url, init); // the gateway applies it...
      if (lose && init.method === "POST") {
        lose = false;
        throw Object.assign(new TypeError("fetch failed"), { cause: { code: "UND_ERR_SOCKET" } }); // ...but the answer never arrives
      }
      return res;
    }) as unknown as typeof fetch;
    const s = new Scheduler({ provider: new GatewayScheduleProvider({ baseUrl: GATEWAY!, token: TOKEN, fetch: lossy }), registryUrl: REGISTRY! });
    s.events(CANCELLED);
    await s.start();
    try {
      const e = (await s.scheduleEvent("orders.order-cancelled", payload, due, { idempotencyKey: key }).catch((x) => x)) as SchedulerUnavailableError;
      expect(e).toBeInstanceOf(SchedulerUnavailableError);
      expect(e.maybeApplied).toBe(true);
      const retried = await s.scheduleEvent("orders.order-cancelled", payload, due, { idempotencyKey: key });
      expect(retried.outcome).toBe("alreadyExists");
      expect(await s.cancel(retried.id)).toBe("cancelled");
    } finally {
      await s.close();
    }
  }, 60_000);

  it("a schedule that is already late is delivered at once and reports when", async () => {
    const got: MessageContext[] = [];
    const c = await consumer(got);
    const s = scheduler();
    try {
      await s.start();
      const r = await s.scheduleEvent("orders.order-cancelled", order(), new Date(Date.now() - 30_000));
      expect(await until(() => got.length > 0, 30_000)).toBe(true);
      expect(got[0]!.messageId).toBe(r.messageId);
      expect(await untilStatus(s, r.id, "dispatched", 15_000)).toBe(true);
      const info = (await s.getStatus(r.id))!;
      expect(info.dispatchedAtUtc!.getTime()).toBeGreaterThanOrEqual(info.dueAtUtc.getTime());
    } finally {
      await s.close();
      await c.stop();
    }
  }, 60_000);

  it("the gateway validates even when the client does not", async () => {
    const s = new Scheduler({ provider: createProvider(PROVIDER, { baseUrl: GATEWAY, token: TOKEN }) });
    s.events(CANCELLED, { validate: false });
    await s.start();
    try {
      const e = (await s.scheduleEvent("orders.order-cancelled", { ...order(), reason: "" }, new Date(Date.now() + 3_600_000)).catch((x) => x)) as ContractValidationError;
      expect(e).toBeInstanceOf(ContractValidationError);
      expect(e.errors.some((x) => x.path.includes("reason"))).toBe(true);
    } finally {
      await s.close();
    }
  }, 30_000);

  composeIt("a schedule survives a gateway restart", async () => {
    const got: MessageContext[] = [];
    const c = await consumer(got);
    const s = scheduler();
    try {
      await s.start();
      const r = await s.scheduleEvent("orders.order-cancelled", order(), new Date(Date.now() + 25_000));
      compose("restart", "scheduling-gateway");
      expect(await until(() => got.length > 0, 90_000)).toBe(true);
      expect(got[0]!.messageId).toBe(r.messageId);
    } finally {
      await s.close();
      await c.stop();
    }
  }, 150_000);

  composeIt("a schedule due during a broker outage is delivered after it", async () => {
    const got: MessageContext[] = [];
    const c = await consumer(got);
    const s = scheduler();
    try {
      await s.start();
      const r = await s.scheduleEvent("orders.order-cancelled", order(), new Date(Date.now() + 8000));
      compose("stop", "rabbitmq");
      try {
        await sleep(14_000); // the due time passes with no broker
        const info = await s.getStatus(r.id); // the gateway and the stored schedule are still there
        expect(info).toBeDefined();
        expect(info!.status).not.toBe("dispatched");
      } finally {
        compose("start", "rabbitmq");
      }
      expect(await until(() => got.length > 0, 120_000)).toBe(true);
      expect(got[0]!.messageId).toBe(r.messageId);
      expect(await untilStatus(s, r.id, "dispatched", 60_000)).toBe(true);
    } finally {
      await s.close();
      await c.stop();
    }
  }, 240_000);
});
