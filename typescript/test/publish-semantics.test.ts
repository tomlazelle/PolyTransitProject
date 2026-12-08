// PT-104: what publish() promises, proven against a real broker with injected faults (docs/delivery-semantics.md).
// Needs the Compose stack. POLYTRANSIT_AMQP_URL and POLYTRANSIT_REGISTRY_URL are required; optional:
//   POLYTRANSIT_MGMT_URL          RabbitMQ management API, e.g. http://localhost:15672 (durability checks)
//   POLYTRANSIT_PAUSE_BROKER_CMD / POLYTRANSIT_UNPAUSE_BROKER_CMD   e.g. "docker compose pause rabbitmq" (ambiguous outcomes)
import { randomUUID } from "node:crypto";
import { execSync } from "node:child_process";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import amqp, { type Channel, type ChannelModel } from "amqplib";
import { afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  Messaging, PublishOutcomeUnknownError, PublishRejectedError, TransportUnavailableError, UnroutableMessageError,
} from "../src/index.js";

const AMQP = process.env["POLYTRANSIT_AMQP_URL"];
const REGISTRY = process.env["POLYTRANSIT_REGISTRY_URL"];
const MGMT = process.env["POLYTRANSIT_MGMT_URL"];
const PAUSE = process.env["POLYTRANSIT_PAUSE_BROKER_CMD"];
const UNPAUSE = process.env["POLYTRANSIT_UNPAUSE_BROKER_CMD"];
const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");

const CONTRACT = "tests.publish-semantics";
const EXCHANGE = `message.${CONTRACT}`;
const SCHEMA = {
  $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", additionalProperties: false,
  required: ["id"], properties: { id: { type: "string", format: "uuid" } },
};
const payload = () => ({ id: randomUUID() });
const sh = (cmd: string) => execSync(cmd, { cwd: root, stdio: "ignore" });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function until(pred: () => Promise<boolean>, ms = 15_000) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await pred()) return true;
    await sleep(100);
  }
  return false;
}

describe.skipIf(!(AMQP && REGISTRY))("publish semantics (real RabbitMQ, injected faults)", () => {
  let conn: ChannelModel;
  let ch: Channel;
  const cleanup: (() => Promise<void>)[] = [];

  beforeAll(async () => {
    const r = await fetch(`${REGISTRY}/contracts`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: CONTRACT, version: "1.0", schemaType: "json-schema", schemaVersion: "2020-12", schema: SCHEMA }),
    });
    expect([200, 201]).toContain(r.status);
  });

  beforeEach(async () => {
    conn = await amqp.connect(AMQP!);
    ch = await conn.createChannel();
    await ch.assertExchange(EXCHANGE, "fanout", { durable: true });
    await ch.deleteExchange(EXCHANGE);   // start from an exchange nobody is bound to (also unbinds earlier tests' queues)
  });

  afterEach(async () => {
    if (UNPAUSE) try { sh(UNPAUSE); } catch { /* not paused */ }
    for (const c of cleanup.splice(0)) await c();
    await conn.close();
  });

  const producer = async (extra: Record<string, unknown> = {}) => {
    const m = new Messaging({ applicationName: "pt104-" + randomUUID().slice(0, 6), registryUrl: REGISTRY!, amqpUrl: AMQP!, ...extra });
    m.publishes(`${CONTRACT}:1.0`);
    await m.start();
    cleanup.push(() => m.stop().catch(() => {}));
    return m;
  };
  const bind = async (name: string, args?: Record<string, unknown>) => {
    const q = `${name}-${randomUUID().slice(0, 6)}`;
    await ch.assertQueue(q, { durable: true, arguments: args });
    await ch.bindQueue(q, EXCHANGE, "");
    return q;
  };
  const count = async (q: string) => (await ch.checkQueue(q)).messageCount;

  it("a confirmed publish is a persistent message in a durable queue on a durable exchange", async () => {
    const m = await producer();
    const q = await bind("durable");
    await m.publish(CONTRACT, payload());
    expect(await count(q)).toBe(1);
    const msg = await ch.get(q, { noAck: true });
    expect(msg && msg.properties.deliveryMode).toBe(2);
    if (MGMT) {
      const auth = { headers: { authorization: "Basic " + Buffer.from("guest:guest").toString("base64") } };
      const ex = await (await fetch(`${MGMT}/api/exchanges/%2F/${EXCHANGE}`, auth)).json() as { durable: boolean; type: string };
      expect(ex).toMatchObject({ durable: true, type: "fanout" });
      const queue = await (await fetch(`${MGMT}/api/queues/%2F/${q}`, auth)).json() as { durable: boolean };
      expect(queue.durable).toBe(true);
    }
  });

  it("with nobody subscribed a publish succeeds by default", async () => {
    const m = await producer();
    await m.publish(CONTRACT, payload());   // confirmed by the broker, then dropped: no queue is bound
  });

  it("failOnUnroutable rejects with UnroutableMessageError when nobody is subscribed", async () => {
    const m = await producer({ failOnUnroutable: true });
    await expect(m.publish(CONTRACT, payload())).rejects.toBeInstanceOf(UnroutableMessageError);
  });

  it("failOnUnroutable succeeds with a bound queue and does not leak between publishes", async () => {
    const m = await producer({ failOnUnroutable: true });
    const q = await bind("routable");
    await m.publish(CONTRACT, payload());
    await m.publish(CONTRACT, payload());
    expect(await count(q)).toBe(2);
  });

  it("a broker that refuses the message gives PublishRejectedError", async () => {
    const m = await producer();
    // A full queue with overflow=reject-publish makes the broker nack the next publish: a real negative acknowledgement.
    const q = await bind("full", { "x-max-length": 1, "x-overflow": "reject-publish" });
    await m.publish(CONTRACT, payload());
    await expect(m.publish(CONTRACT, payload())).rejects.toBeInstanceOf(PublishRejectedError);
    expect(await count(q)).toBe(1);
  });

  it.skipIf(!(PAUSE && UNPAUSE))("no confirm in time is outcome-unknown and the message may have been accepted", async () => {
    const m = await producer({ confirmTimeoutMs: 1500 });
    const q = await bind("timeout");
    sh(PAUSE!);
    const failure = await m.publish(CONTRACT, payload()).catch((e) => e);
    sh(UNPAUSE!);
    expect(failure).toBeInstanceOf(PublishOutcomeUnknownError);
    expect(failure).toBeInstanceOf(TransportUnavailableError);   // existing "broker unavailable" handling still applies
    // The ambiguity is real: the broker had the message after all. A retry here would create a duplicate.
    expect(await until(async () => (await count(q)) === 1)).toBe(true);
  });

  it.skipIf(!(PAUSE && UNPAUSE))("aborting while waiting for the confirm leaves the outcome unknown", async () => {
    const m = await producer();
    const q = await bind("abort");
    sh(PAUSE!);
    const controller = new AbortController();
    setTimeout(() => controller.abort(), 700);
    await expect(m.publish(CONTRACT, payload(), { signal: controller.signal })).rejects.toMatchObject({ name: "AbortError" });
    sh(UNPAUSE!);
    expect(await until(async () => (await count(q)) === 1)).toBe(true);   // abort after the send does not recall the message
  });

  it("aborting before the send publishes nothing", async () => {
    const m = await producer();
    const q = await bind("preabort");
    await expect(m.publish(CONTRACT, payload(), { signal: AbortSignal.abort() })).rejects.toMatchObject({ name: "AbortError" });
    await sleep(500);
    expect(await count(q)).toBe(0);
  });

  it("publishing with the runtime stopped is definitely not sent", async () => {
    const m = await producer();
    await m.stop();
    const failure = await m.publish(CONTRACT, payload()).catch((e) => e);
    expect(failure).toBeInstanceOf(TransportUnavailableError);
    expect(failure).not.toBeInstanceOf(PublishOutcomeUnknownError);   // the safe-to-retry case
  });

  it.skipIf(!(PAUSE && UNPAUSE))("retrying after an unknown outcome can deliver twice, so consumers must deduplicate", async () => {
    const m = await producer({ confirmTimeoutMs: 1000 });
    const q = await bind("duplicate");
    const body = payload();
    sh(PAUSE!);
    await expect(m.publish(CONTRACT, body)).rejects.toBeInstanceOf(PublishOutcomeUnknownError);
    sh(UNPAUSE!);
    expect(await until(async () => (await count(q)) === 1)).toBe(true);
    await m.publish(CONTRACT, body);   // the caller's retry
    expect(await until(async () => (await count(q)) === 2)).toBe(true);
    const ids = new Set<string>();
    for (let msg = await ch.get(q, { noAck: true }); msg; msg = await ch.get(q, { noAck: true })) ids.add(msg.properties.messageId);
    expect(ids.size).toBe(2);   // each publish gets a fresh messageId: the framework does not deduplicate for you
  });
});
