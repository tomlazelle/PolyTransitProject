// Needs a running stack (RabbitMQ + Contract Registry with the repo's contracts seeded), e.g. `docker compose up -d`.
// POLYTRANSIT_AMQP_URL, POLYTRANSIT_REGISTRY_URL, and (cross-language test) POLYTRANSIT_SAMPLE_PRODUCER_URL.
import { randomUUID } from "node:crypto";
import amqp from "amqplib";
import { describe, expect, it } from "vitest";
import { ContractValidationError, Messaging, StartupError, type MessageContext } from "../src/index.js";

const AMQP = process.env["POLYTRANSIT_AMQP_URL"];
const REGISTRY = process.env["POLYTRANSIT_REGISTRY_URL"];
const PRODUCER = process.env["POLYTRANSIT_SAMPLE_PRODUCER_URL"];
const enabled = !!(AMQP && REGISTRY);
const SUBMITTED = "orders.order-submitted:1.0";
const NAME = "orders.order-submitted";

const order = (total = 12.5) => ({ orderId: randomUUID(), total, submittedAt: "2026-10-02T20:30:00Z" });
const app = () => "vitest-" + randomUUID().slice(0, 8);
const make = (name = app(), extra: Record<string, unknown> = {}) =>
  new Messaging({ applicationName: name, registryUrl: REGISTRY!, amqpUrl: AMQP!, ...extra });

async function until(pred: () => boolean, ms = 15_000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (pred()) return true;
    await new Promise((r) => setTimeout(r, 50));
  }
  return false;
}

async function drain(queue: string) {
  const conn = await amqp.connect(AMQP!);
  try {
    const ch = await conn.createChannel();
    await ch.assertQueue(queue, { durable: true });
    const out = [];
    for (let m = await ch.get(queue, { noAck: true }); m; m = await ch.get(queue, { noAck: true })) out.push(m);
    return out;
  } finally {
    await conn.close();
  }
}

describe.skipIf(!enabled)("integration (real RabbitMQ)", () => {
  it("publish and consume round trip", async () => {
    const got: MessageContext[] = [];
    const m = make();
    m.publishes(SUBMITTED);
    m.consumes(SUBMITTED, (ctx) => void got.push(ctx));
    await m.start();
    try {
      const o = order();
      const id = await m.publish(NAME, o);
      expect(await until(() => got.length > 0)).toBe(true);
      expect(got[0]!.messageId).toBe(id);
      expect(got[0]!.payload).toEqual(o);
      expect(got[0]!.source).toBe(m.applicationName);
    } finally {
      await m.stop();
    }
  });

  it("invalid payload is never published", async () => {
    const m = make();
    m.publishes(SUBMITTED);
    await m.start();
    try {
      const err = await m.publish(NAME, { ...order(), total: -1 }).catch((e) => e);
      expect(err).toBeInstanceOf(ContractValidationError);
      expect(err.errors.some((e: { path: string }) => e.path === "$.total")).toBe(true);
    } finally {
      await m.stop();
    }
  });

  it("wire format matches the protocol", async () => {
    const name = app();
    const conn = await amqp.connect(AMQP!);
    const ch = await conn.createChannel();
    const m = make(name);
    m.publishes(SUBMITTED);
    await m.start();
    await ch.assertQueue(`${name}.raw`, { exclusive: true });
    await ch.bindQueue(`${name}.raw`, `message.${NAME}`, "");
    await m.publish(NAME, order());
    let msg: Awaited<ReturnType<typeof ch.get>> = false;
    await until(() => false, 500);
    for (let i = 0; i < 40 && !msg; i++) {
      msg = await ch.get(`${name}.raw`, { noAck: true });
      if (!msg) await new Promise((r) => setTimeout(r, 100));
    }
    await m.stop();
    await conn.close();
    if (!msg) throw new Error("no message captured");
    const env = JSON.parse(msg.content.toString());
    expect(Object.keys(env).sort()).toEqual(
      ["causationId", "contractVersion", "correlationId", "messageId", "messageType", "payload", "source", "timestamp"],
    );
    expect(env.timestamp.endsWith("Z")).toBe(true);
    expect(env.source).toBe(name);
    expect(Object.keys(msg.properties.headers ?? {}).sort()).toEqual(
      ["x-contract-version", "x-message-id", "x-message-type", "x-messaging-protocol-version", "x-source"],
    );
    expect(msg.properties.headers!["x-messaging-protocol-version"]).toBe("1");
    expect(msg.properties.deliveryMode).toBe(2);
  });

  it("failing handler is retried then moved to the error queue", async () => {
    const name = app();
    let calls = 0;
    const m = make(name, { maxConsumerAttempts: 3 });
    m.publishes(SUBMITTED);
    m.consumes(SUBMITTED, () => {
      calls++;
      throw new Error("boom");
    });
    await m.start();
    try {
      await m.publish(NAME, order());
      expect(await until(() => calls >= 3)).toBe(true);
      await new Promise((r) => setTimeout(r, 500));
    } finally {
      await m.stop();
    }
    expect(calls).toBe(3);
    const errors = await drain(`${name}.${NAME}._error`);
    expect(errors).toHaveLength(1);
    const h = errors[0]!.properties.headers!;
    expect(h["x-retry-count"]).toBe("2");
    expect(h["x-error-consumer"]).toBe(name);
    expect(h["x-error-reason"]).toBeTruthy();
  });

  it("retry waits in the broker for the configured delay", async () => {
    const name = app();
    const times: number[] = [];
    const m = make(name, { retryInitialDelayMs: 1500, retryMaxDelayMs: 1500, retryJitter: false });
    m.publishes(SUBMITTED);
    m.consumes(SUBMITTED, () => {
      times.push(Date.now());
      if (times.length === 1) throw new Error("boom");
    });
    await m.start();
    try {
      await m.publish(NAME, order());
      expect(await until(() => times.length >= 2)).toBe(true);
    } finally {
      await m.stop();
    }
    expect(times[1]! - times[0]!).toBeGreaterThanOrEqual(1400);
  });

  it("an exhausted message keeps its origin and retry metadata", async () => {
    const name = app();
    const m = make(name, { maxConsumerAttempts: 2, retryInitialDelayMs: 200, retryMaxDelayMs: 200, retryJitter: false });
    m.publishes(SUBMITTED);
    m.consumes(SUBMITTED, () => {
      throw new Error("boom");
    });
    await m.start();
    try {
      await m.publish(NAME, order());
      await new Promise((r) => setTimeout(r, 2500));
    } finally {
      await m.stop();
    }
    const errors = await drain(`${name}.${NAME}._error`);
    expect(errors).toHaveLength(1);
    const h = errors[0]!.properties.headers!;
    expect(h["x-original-queue"]).toBe(`${name}.${NAME}`);
    expect(h["x-retry-count"]).toBe("1");
    expect(h["x-retry-reason"]).toBeTruthy();
    expect(h["x-retry-timestamp"]).toBeTruthy();
    expect(h["x-death"]).toBeUndefined();
  });

  it("invalid inbound goes to the invalid queue and the handler is not called", async () => {
    const name = app();
    let called = 0;
    const m = make(name);
    m.consumes(SUBMITTED, () => void called++);
    await m.start();
    try {
      const conn = await amqp.connect(AMQP!);
      const ch = await conn.createChannel();
      ch.publish(`message.${NAME}`, "", Buffer.from("not json"), { headers: { "x-messaging-protocol-version": "1" } });
      await ch.close();
      await conn.close();
      await new Promise((r) => setTimeout(r, 1000));
    } finally {
      await m.stop();
    }
    expect(called).toBe(0);
    const inv = await drain(`${name}.${NAME}._invalid`);
    expect(inv).toHaveLength(1);
    expect(inv[0]!.content.toString()).toBe("not json");
    expect(inv[0]!.properties.headers!["x-invalid-reason"]).toBeTruthy();
  });

  it("unknown contract fails startup naming it", async () => {
    const m = make();
    m.publishes("orders.never-registered:1.0");
    await expect(m.start()).rejects.toThrow(StartupError);
    await expect(m.start()).rejects.toThrow(/orders\.never-registered:1\.0/);
  });

  it("graceful stop waits for the in-flight handler", async () => {
    let started = false;
    const finished: number[] = [];
    const m = make();
    m.publishes(SUBMITTED);
    m.consumes(SUBMITTED, async () => {
      started = true;
      await new Promise((r) => setTimeout(r, 1000));
      finished.push(1);
    });
    await m.start();
    await m.publish(NAME, order());
    expect(await until(() => started)).toBe(true);
    await m.stop();
    expect(finished).toEqual([1]);
  });

  it.skipIf(!PRODUCER)(".NET producer to TypeScript consumer", async () => {
    const got: MessageContext[] = [];
    const m = make();
    m.consumes(SUBMITTED, (ctx) => void got.push(ctx));
    await m.start();
    try {
      const r = await fetch(`${PRODUCER}/orders`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ total: 42.5 }) });
      expect(r.status).toBe(202);
      const { orderId } = (await r.json()) as { orderId: string };
      expect(await until(() => got.length > 0)).toBe(true);
      expect(got[0]!.payload.orderId).toBe(orderId);
      expect(got[0]!.payload.total).toBe(42.5);
      expect(got[0]!.source).toBe("sample-producer");
    } finally {
      await m.stop();
    }
  });

  it.skipIf(!process.env["POLYTRANSIT_RESTART_BROKER_CMD"])("survives a broker restart", async () => {
    const { execSync } = await import("node:child_process");
    const { dirname, join } = await import("node:path");
    const { fileURLToPath } = await import("node:url");
    const repoRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
    const got: MessageContext[] = [];
    const m = make(app(), { networkRecoveryIntervalMs: 500 });
    m.publishes(SUBMITTED);
    m.consumes(SUBMITTED, (ctx) => void got.push(ctx));
    await m.start();
    try {
      await m.publish(NAME, order());
      expect(await until(() => got.length === 1)).toBe(true);

      execSync(process.env["POLYTRANSIT_RESTART_BROKER_CMD"]!, { cwd: repoRoot, stdio: "ignore" });
      let recovered = false;
      for (let i = 0; i < 120 && !recovered; i++) {
        try {
          await m.publish(NAME, order());
          recovered = true;
        } catch {
          await new Promise((r) => setTimeout(r, 500));
        }
      }
      expect(recovered, "publisher did not recover after the broker restart").toBe(true);
      expect(await until(() => got.length >= 2, 30_000), "consumer did not resume").toBe(true);
    } finally {
      await m.stop();
    }
  }, 120_000);
});
