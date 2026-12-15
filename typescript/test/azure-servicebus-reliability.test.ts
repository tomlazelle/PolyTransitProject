// PT-935: fault and recovery over Azure Service Bus (docs/azure-service-bus-typescript.md#reliability-how-settlement-maps-to-service-bus).
// Against the Service Bus emulator (see azure-servicebus.test.ts): every disposition mapped to its Service Bus operation, retry and defer identity, lock renewal and loss, the broker's own
// delivery counting, replay identity, duplicates and the inbox, the transport's counters, and the transactional outbox dispatching through the adapter (the outbox tests also need PostgreSQL,
// POLYTRANSIT_POSTGRES_URL; the unknown-outcome test also needs POLYTRANSIT_ASB_PAUSE_CMD / POLYTRANSIT_ASB_UNPAUSE_CMD). The emulator's entities lock a delivery for 5 seconds and allow 10 deliveries
// (conformance/servicebus/emulator-config.json).
import { execSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { ServiceBusClient } from "@azure/service-bus";
import pg from "pg";
import { describe, expect, it } from "vitest";
import {
  ContractIdentity, InMemoryInboxStore, Messaging, OutboxDispatcher, PostgresOutboxStore, PostgresOutboxWriter, SchemaValidator,
  type InboundResult, type InboundTransportMessage, type MessageContext, type OutboundTransportMessage,
} from "../src/index.js";
import { RetrySchedule } from "../src/retry.js";
import { recordToMessage } from "../src/outbox.js";
import { AzureServiceBusTransport, type AzureServiceBusOptions } from "../src/azure-servicebus.js";

const EMULATOR = process.env.POLYTRANSIT_ASB_CONNECTION_STRING;
const PG = process.env.POLYTRANSIT_POSTGRES_URL;
const PAUSE = process.env.POLYTRANSIT_ASB_PAUSE_CMD, UNPAUSE = process.env.POLYTRANSIT_ASB_UNPAUSE_CMD;
const emulator = EMULATOR ? describe : describe.skip;
const emulatorPg = EMULATOR && PG ? describe : describe.skip;
const itPause = PAUSE && UNPAUSE ? it : it.skip;

// Topics conf.az00..39 are shared with azure-servicebus.test.ts: that file uses the first ones, this one starts at 20. Run the two files one at a time (the unknown-outcome test pauses the emulator).
let topicCounter = 20;
const nextTopic = () => {
  const n = topicCounter++;
  if (n >= 40) throw new Error("the emulator configuration has 40 topics; add more to conformance/servicebus/emulator-config.json");
  return `conf.az${String(n).padStart(2, "0")}`;
};
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean | Promise<boolean>, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await wait(100);
  }
}
const options = (extra: Partial<AzureServiceBusOptions> = {}): AzureServiceBusOptions => ({ connectionString: EMULATOR!, useManagementApi: false, operationTimeoutMs: 10_000, maxRetries: 1, ...extra });
const SCHEMA = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", required: ["text"], properties: { text: { type: "string" } }, additionalProperties: false };

/** A transport-level handler: `decide(message, n)` returns what the pipeline would, so each disposition is driven directly. */
class Script {
  seen: InboundTransportMessage[] = [];
  constructor(private readonly decide: (m: InboundTransportMessage, n: number) => InboundResult | Promise<InboundResult>) {}
  async handle(message: InboundTransportMessage): Promise<InboundResult> {
    this.seen.push(message);
    return this.decide(message, this.seen.length);
  }
}
const ack = (): InboundResult => ({ disposition: "ack", errors: [] });

function message(topic: string, text = "x"): OutboundTransportMessage {
  const id = randomUUID();
  const envelope = { messageId: id, messageType: topic, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "azproducer", payload: { text } };
  return {
    contract: ContractIdentity.parse(`${topic}:1.0`), body: Buffer.from(JSON.stringify(envelope)),
    headers: { "x-message-id": id, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "azproducer" },
  };
}

async function transports(topic: string, app: string, handler: Script, extra: Partial<AzureServiceBusOptions> = {}) {
  const consumer = new AzureServiceBusTransport(app, options(extra));
  const producer = new AzureServiceBusTransport("azproducer", options());
  producer.declarePublisher(ContractIdentity.parse(`${topic}:1.0`));
  await consumer.start();
  await producer.start();
  await consumer.startConsuming([{ contract: ContractIdentity.parse(`${topic}:1.0`), handler, command: false }], { retry: new RetrySchedule(5, 0, 0, 1, false), shutdownTimeoutMs: 5000 });
  return { consumer, producer, close: async () => { await producer.stop(); await consumer.stop(); } };
}

async function deadLetters(topic: string, app: string, waitMs = 10_000) {
  const client = new ServiceBusClient(EMULATOR!);
  try {
    const receiver = client.createReceiver(topic, app, { subQueueType: "deadLetter", receiveMode: "peekLock", skipParsingBodyAsJson: true });
    const messages = await receiver.receiveMessages(10, { maxWaitTimeInMs: waitMs });
    for (const m of messages) await receiver.completeMessage(m);
    await receiver.close();
    return messages;
  } finally {
    await client.close();
  }
}

function bus(app: string, topic: string, handler?: (ctx: MessageContext) => void | Promise<void>, o: { publish?: boolean; attempts?: number; inbox?: boolean } = {}): Messaging {
  const m = new Messaging({
    applicationName: app, transport: new AzureServiceBusTransport(app, options()), retryInitialDelayMs: 0, retryJitter: false, maxConsumerAttempts: o.attempts ?? 5,
    shutdownTimeoutMs: 5000, ...(o.inbox ? { inbox: new InMemoryInboxStore() } : {}),
  } as any);
  if (o.publish !== false) m.publishes(`${topic}:1.0`, { validate: false });
  if (handler) m.consumes(`${topic}:1.0`, handler, { validate: false });
  return m;
}

emulator("Azure Service Bus reliability and recovery", () => {
  it("maps every disposition to its Service Bus operation with no silent loss", async () => {
    const topic = nextTopic();
    const handler = new Script((m) => {
      const kind = JSON.parse(m.body.toString()).payload.text as string;
      const count = Number(m.headers["x-retry-count"] ?? "0");
      switch (kind) {
        case "ack": return ack();
        case "retry-once": return count === 0 ? { disposition: "retry", reason: "try again", errors: [] } : ack();
        case "defer-once": return m.headers["x-retry-reason"] === undefined ? { disposition: "defer", reason: "busy", errors: [] } : ack();
        case "fault": return { disposition: "fault", reason: "gave up", errors: [] };
        case "invalid": return { disposition: "invalid", reason: "bad shape", errors: [{ path: "$.text", message: "must be shorter" }] };
        default: return { disposition: "discard", reason: "drop it", errors: [] };
      }
    });
    const { consumer, producer, close } = await transports(topic, "azapp1", handler);
    const sent: Record<string, OutboundTransportMessage> = {};
    for (const kind of ["ack", "retry-once", "defer-once", "fault", "invalid", "discard"]) sent[kind] = message(topic, kind);
    let settled: Record<string, number>;
    try {
      for (const m of Object.values(sent)) await producer.publish(m);
      await until(() => handler.seen.length >= 8);   // 6 first deliveries + the retry copy + the defer copy
      await wait(3000);                              // nothing else arrives: no redelivery of settled messages
      settled = { ...consumer.stats.settled };
    } finally {
      await close();
    }
    const byId = new Map<string, InboundTransportMessage[]>();
    for (const m of handler.seen) byId.set(m.headers["x-message-id"]!, [...(byId.get(m.headers["x-message-id"]!) ?? []), m]);
    const of = (kind: string) => byId.get(sent[kind]!.headers["x-message-id"]!)!;
    for (const kind of ["ack", "fault", "invalid", "discard"]) expect(of(kind), kind).toHaveLength(1);   // settled, never redelivered
    expect(of("retry-once").map((m) => m.headers["x-retry-count"] ?? "0")).toEqual(["0", "1"]);          // the attempt is counted; the canonical id is stable
    expect(of("retry-once")[1]!.headers["x-retry-reason"]).toBe("try again");
    expect(of("retry-once")[1]!.headers["x-retry-timestamp"]).toBeDefined();
    expect(of("defer-once")).toHaveLength(2);
    expect(of("defer-once")[1]!.headers["x-retry-count"] ?? "0").toBe("0");                              // a deferral spends no attempt
    expect(of("defer-once")[1]!.headers["x-retry-reason"]).toBe("busy");
    expect(of("retry-once")[1]!.headers["x-target-application"]).toBeUndefined();                       // routing is not shown to handlers
    expect(settled).toEqual({ ack: 3, retry: 1, defer: 1, fault: 1, invalid: 1, discard: 1 });

    const parked = await deadLetters(topic, "azapp1");
    expect(parked.map((m) => m.deadLetterReason).sort()).toEqual(["fault", "invalid"]);                  // Discard is dropped, not parked
    for (const m of parked) {
      const props = m.applicationProperties as Record<string, string>;
      const invalid = m.deadLetterReason === "invalid";
      expect(props["x-message-id"]).toBe(sent[invalid ? "invalid" : "fault"]!.headers["x-message-id"]);   // identity survives parking
      const description = m.deadLetterErrorDescription ?? "";
      if (invalid) for (const part of ["bad shape", "must be shorter", "x-invalid-consumer=azapp1"]) expect(description).toContain(part);
      else for (const part of ["gave up", "x-error-consumer=azapp1"]) expect(description).toContain(part);
    }
  }, 120_000);

  it("keeps a long handler's lock renewed, so it is not redelivered", async () => {
    const topic = nextTopic();
    const handler = new Script(async () => { await wait(13_000); return ack(); });   // 2.5 times the emulator's 5 second lock
    const { consumer, producer, close } = await transports(topic, "azapp1", handler, { maxConcurrentCalls: 2 });
    try {
      await producer.publish(message(topic));
      await until(() => consumer.stats.settled["ack"] === 1, 40_000);
      await wait(2000);
    } finally {
      await close();
    }
    expect(handler.seen).toHaveLength(1);
    expect(consumer.stats.lockLost).toBe(0);
    expect(consumer.stats.abandoned).toBe(0);
  }, 90_000);

  it("redelivers a handler that outlives its lock under the same id and counts the lost lock", async () => {
    const topic = nextTopic();
    const handler = new Script(async (_m, n) => { if (n === 1) await wait(13_000); return ack(); });
    const { consumer, producer, close } = await transports(topic, "azapp1", handler, { maxConcurrentCalls: 2, maxAutoLockRenewalMs: 0 });   // renewal off
    const sent = message(topic);
    try {
      await producer.publish(sent);
      await until(() => consumer.stats.lockLost >= 1, 40_000);   // the first handler finished after the broker took its lock back
    } finally {
      await close();
    }
    expect(handler.seen.length).toBeGreaterThanOrEqual(2);
    expect(new Set(handler.seen.map((m) => m.headers["x-message-id"]))).toEqual(new Set([sent.headers["x-message-id"]]));   // the same id arrives again: handlers tolerate duplicates
  }, 90_000);

  it("dead-letters a message that keeps failing on infrastructure at the broker's delivery limit, not losing it", async () => {
    const topic = nextTopic();
    const handler = new Script(() => { throw new Error("the handler's dependency is down"); });   // escapes the pipeline: abandoned, not settled by a disposition
    const { consumer, producer, close } = await transports(topic, "azapp1", handler);
    const sent = message(topic);
    try {
      await producer.publish(sent);
      await until(() => consumer.stats.abandoned >= 10, 90_000);   // the emulator's max delivery count is 10; each abandon waits one second
      await wait(2000);
    } finally {
      await close();
    }
    expect(handler.seen).toHaveLength(10);
    expect(consumer.stats.abandoned).toBe(10);
    expect(consumer.stats.settled).toEqual({});
    const parked = await deadLetters(topic, "azapp1");
    expect(parked.map((m) => m.deadLetterReason)).toEqual(["MaxDeliveryCountExceeded"]);
    expect((parked[0]!.applicationProperties as Record<string, string>)["x-message-id"]).toBe(sent.headers["x-message-id"]);
  }, 150_000);

  it("counts publishes and their failures", async () => {
    const topic = nextTopic();
    const producer = bus("azproducer", topic);
    const missing = bus("azproducer2", "conf.nosuchtopic");
    await producer.start();
    await missing.start();
    try {
      await producer.publish(topic, { text: "x" });
      await producer.publish(topic, { text: "y" });
      await expect(missing.publish("conf.nosuchtopic", { text: "x" })).rejects.toThrow();
      const m = missing.messageTransport as AzureServiceBusTransport, p = producer.messageTransport as AzureServiceBusTransport;
      expect(m.stats.publishFailed).toEqual({ "not-sent": 1 });
      expect(m.stats.published).toBe(0);
      expect(p.stats.published).toBe(2);
      expect(p.stats.publishFailed).toEqual({});
    } finally {
      await missing.stop();
      await producer.stop();
    }
  }, 60_000);

  it("delivers a message published twice under one id twice and runs the handler once with the inbox", async () => {
    const topic = nextTopic();
    const runs: string[] = [];
    const consumer = bus("azapp1", topic, (ctx) => void runs.push(ctx.messageId), { publish: false, inbox: true });
    const producer = bus("azproducer", topic);
    await consumer.start();
    await producer.start();
    let prepared: OutboundTransportMessage;
    try {
      prepared = producer.prepareEvent(topic, { text: "once" });   // what a retry after an unknown outcome publishes again: the same id
      await producer.messageTransport.publish(prepared);
      await producer.messageTransport.publish(prepared);
      await until(() => ((consumer.messageTransport as AzureServiceBusTransport).stats.settled["ack"] ?? 0) >= 2, 30_000);   // the broker delivered both; both were acknowledged
    } finally {
      await producer.stop();
      await consumer.stop();
    }
    expect(runs).toEqual([prepared.headers["x-message-id"]]);   // at-least-once on the wire, exactly once for the handler
  }, 60_000);

  it("keeps identity when a dead letter is replayed, and gives it a full set of attempts", async () => {
    const topic = nextTopic();
    let healthy = false;
    const handled: [string, string][] = [];
    const consumer = bus("azapp1", topic, (ctx) => {
      if (!healthy) throw new Error("bug");
      handled.push([ctx.messageId, `${ctx.headers["x-retry-count"] ?? "0"}/${ctx.headers["x-replay-count"] ?? "0"}`]);
    }, { publish: false, attempts: 2 });
    const other = bus("azapp2", topic, () => {}, { publish: false });
    const producer = bus("azproducer", topic);
    for (const m of [consumer, other, producer]) await m.start();
    const client = new ServiceBusClient(EMULATOR!);
    try {
      const originalId = await producer.publish(topic, { text: "replay me" });
      await until(() => (consumer.messageTransport as AzureServiceBusTransport).stats.settled["fault"] === 1, 30_000);
      healthy = true;
      // The documented recipe (docs/azure-service-bus.md): same entity, same x-message-id, a fresh broker id, no retry or failure state, targeted at the failing application.
      const dead = client.createReceiver(topic, "azapp1", { subQueueType: "deadLetter", receiveMode: "peekLock", skipParsingBodyAsJson: true });
      const [parked] = await dead.receiveMessages(1, { maxWaitTimeInMs: 10_000 });
      expect(parked, "the dead letter is on the queue").toBeDefined();
      const props = parked!.applicationProperties as Record<string, string>;
      const keep = Object.fromEntries(Object.entries(props).filter(([k]) => !/^x-(retry|error|invalid)-/.test(k)));
      const sender = client.createSender(topic);
      await sender.sendMessages({
        body: parked!.body as Buffer, contentType: "application/json", messageId: randomUUID().replaceAll("-", ""), correlationId: parked!.correlationId,
        applicationProperties: { ...keep, "x-target-application": "azapp1", "x-replay-count": "1" },
      });
      await sender.close();
      await dead.completeMessage(parked!);
      await dead.close();
      await until(() => handled.length === 1, 30_000);
      await wait(2000);
      expect(handled).toEqual([[originalId, "0/1"]]);   // the canonical id, a full set of attempts (retry count 0), the audit count
    } finally {
      await client.close();
      for (const m of [producer, other, consumer]) await m.stop();
    }
  }, 90_000);
});

// -- the transactional outbox dispatching through the adapter --------------------------------------------------------------
emulatorPg("Azure Service Bus with the PostgreSQL outbox", () => {
  const silent = { info() {}, warn() {}, error() {} };

  async function withPool<T>(work: (pool: pg.Pool) => Promise<T>): Promise<T> {
    const pool = new pg.Pool({ connectionString: PG, max: 4 });
    try {
      await new PostgresOutboxStore("setup", pool, silent).createSchema();
      return await work(pool);
    } finally {
      await pool.end();
    }
  }

  /** A validated producer Messaging (schema loaded directly), a scope's store and a dispatcher over a started Azure transport. */
  async function outbox(pool: pg.Pool, topic: string) {
    const m = new Messaging({ applicationName: "azoutbox", transport: new AzureServiceBusTransport("azoutbox", options({ operationTimeoutMs: 5000, maxRetries: 0 })) } as any);
    m.publishes(`${topic}:1.0`);
    (m as any).store.add({ identity: ContractIdentity.parse(`${topic}:1.0`), hash: "sha256:x", validator: new SchemaValidator(SCHEMA) });
    const scope = "az-" + randomUUID().slice(0, 10);
    const store = new PostgresOutboxStore(scope, pool, silent);
    await m.messageTransport.start();
    const client = await pool.connect();
    let id: string;
    try {
      await client.query("BEGIN");
      id = await new PostgresOutboxWriter(scope, m).enqueueEvent(client, topic, { text: "from the outbox" });
      await client.query("COMMIT");
    } finally {
      client.release();
    }
    const dispatcher = new OutboxDispatcher(store, m.messageTransport, { retryInitialDelayMs: 0, retryMaxDelayMs: 0, pollIntervalMs: 50, leaseMs: 30_000 }, silent);
    return { m, store, dispatcher, id, scope };
  }

  it("delivers a row through Service Bus under the stored message id", async () => {
    const topic = nextTopic();
    const got: string[] = [];
    const consumer = bus("azapp1", topic, (ctx) => void got.push(ctx.messageId), { publish: false });
    await consumer.start();
    await withPool(async (pool) => {
      const { m, store, dispatcher, id } = await outbox(pool, topic);
      try {
        expect((await dispatcher.runOnce()).sent).toBe(1);
        await until(() => got.length === 1);
        expect(got[0]).toBe(id);
        expect(await store.counts()).toEqual({ pending: 0, sent: 1, failed: 0 });
      } finally {
        await m.messageTransport.stop();
        await consumer.stop();
      }
    });
  }, 60_000);

  itPause("leaves the row pending after an unknown outcome and reuses the message id on the retry", async () => {
    const topic = nextTopic();
    const got: string[] = [];
    const consumer = bus("azapp1", topic, (ctx) => void got.push(ctx.messageId), { publish: false });
    await consumer.start();
    await withPool(async (pool) => {
      const { m, store, dispatcher, id, scope } = await outbox(pool, topic);
      try {
        await m.messageTransport.publish(message(topic, "warm-up"));   // opens the connection and the sender first: the pause then hits a send, not a connect
        execSync(PAUSE!);
        let result;
        try {
          result = await dispatcher.runOnce();   // the broker never answers: the outcome is unknown
        } finally {
          execSync(UNPAUSE!);
        }
        expect(result.sent).toBe(0);
        expect(result.retried).toBe(1);
        expect((m.messageTransport as AzureServiceBusTransport).stats.publishFailed).toEqual({ unknown: 1 });   // a send the broker never answered, not a connect failure
        expect((await store.counts()).pending).toBe(1);
        const deadline = Date.now() + 90_000;
        while ((await store.counts()).sent === 0) {   // the SDK reconnects; the same row goes out again under the same id
          if (Date.now() > deadline) throw new Error("the dispatcher never recovered");
          await pool.query("UPDATE polytransit_outbox SET next_attempt_at = now() WHERE owner = $1", [scope]);
          await dispatcher.runOnce();
          await wait(1000);
        }
        await until(() => got.includes(id), 30_000);
        expect(new Set(got.filter((g) => g === id)).size).toBe(1);   // possibly twice (the first send may have landed), always the one id
      } finally {
        await m.messageTransport.stop();
        await consumer.stop();
      }
    });
  }, 180_000);

  it("publishes a row again under the same id when a dispatcher dies after the broker accepted it", async () => {
    const topic = nextTopic();
    const got: string[] = [];
    const consumer = bus("azapp1", topic, (ctx) => void got.push(ctx.messageId), { publish: false, inbox: true });
    await consumer.start();
    await withPool(async (pool) => {
      const { m, store, dispatcher, id } = await outbox(pool, topic);
      try {
        const [record] = await store.claim(10, 1000, 10);   // a dispatcher claims the row ...
        await m.messageTransport.publish(recordToMessage(record!));   // ... the broker accepts it ...
        await wait(1500);                                   // ... and the dispatcher dies before recording "sent": the lease expires
        expect((await dispatcher.runOnce()).sent).toBe(1);  // another dispatcher publishes the row again
        await until(() => ((consumer.messageTransport as AzureServiceBusTransport).stats.settled["ack"] ?? 0) >= 2, 30_000);
        expect(got).toEqual([id]);                          // twice on the wire with one id, once for the handler (the inbox); never lost
        expect(await store.counts()).toEqual({ pending: 0, sent: 1, failed: 0 });
      } finally {
        await m.messageTransport.stop();
        await consumer.stop();
      }
    });
  }, 90_000);
});
