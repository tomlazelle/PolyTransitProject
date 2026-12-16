// PT-945: fault and recovery over AWS SNS/SQS (docs/aws-sns-sqs-typescript.md#reliability-how-settlement-maps-to-sqs).
// Against LocalStack (see aws-sns-sqs.test.ts): visibility extension and expiry, SQS's own redrive to the parking queue, replay identity, duplicates and the inbox, the transport's counters, a
// paused broker, and the transactional outbox dispatching through the adapter (the outbox tests also need PostgreSQL, POLYTRANSIT_POSTGRES_URL). The paused-broker tests need
// POLYTRANSIT_AWS_PAUSE_CMD / POLYTRANSIT_AWS_UNPAUSE_CMD (`docker pause` / `docker unpause` of the LocalStack container).
import { execSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { CreateTopicCommand, DeleteTopicCommand, SNSClient } from "@aws-sdk/client-sns";
import { DeleteMessageCommand, DeleteQueueCommand, GetQueueUrlCommand, ReceiveMessageCommand, SendMessageCommand, SQSClient, type Message } from "@aws-sdk/client-sqs";
import pg from "pg";
import { describe, expect, it } from "vitest";
import {
  ContractIdentity, InMemoryInboxStore, Messaging, OutboxDispatcher, PostgresOutboxStore, PostgresOutboxWriter, PublishOutcomeUnknownError, SchemaValidator, TransportProvisioningMode,
  TransportResourceMissingError, TransportUnavailableError, classifyPublishOutcome, type InboundResult, type InboundTransportMessage, type MessageContext, type OutboundTransportMessage,
} from "../src/index.js";
import { RetrySchedule } from "../src/retry.js";
import { recordToMessage } from "../src/outbox.js";
import { AwsSnsSqsTransport, HEADERS_ATTRIBUTE, PARKED_REASON_ATTRIBUTE, parkingQueueFor, queueFor, topicFor, type AwsSnsSqsOptions } from "../src/aws-sns-sqs.js";

const ENDPOINT = process.env.POLYTRANSIT_AWS_ENDPOINT_URL;
const PG = process.env.POLYTRANSIT_POSTGRES_URL;
const PAUSE = process.env.POLYTRANSIT_AWS_PAUSE_CMD, UNPAUSE = process.env.POLYTRANSIT_AWS_UNPAUSE_CMD;
const localstack = ENDPOINT ? describe : describe.skip;
const localstackPg = ENDPOINT && PG ? describe : describe.skip;
const REAL = process.env.POLYTRANSIT_AWS_REAL;   // the real-AWS tests at the end of the file (PT-957; docs/live-cloud.md)
const realAws = REAL ? describe : describe.skip;
const realAwsPg = REAL && PG ? describe : describe.skip;
const itPause = PAUSE && UNPAUSE ? it : it.skip;

const SCHEMA = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", required: ["text"], properties: { text: { type: "string" } }, additionalProperties: false };
const CREDENTIALS = { accessKeyId: "test", secretAccessKey: "test" };
const unique = () => "conf." + [...randomUUID().replaceAll("-", "").slice(0, 10)].map((c) => String.fromCharCode(97 + Number.parseInt(c, 16))).join("");
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean | Promise<boolean>, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await wait(100);
  }
}
const options = (extra: Partial<AwsSnsSqsOptions> = {}): AwsSnsSqsOptions => ({
  region: "us-east-1", serviceUrl: ENDPOINT, provisioningMode: TransportProvisioningMode.CreateIfMissing, waitTimeSeconds: 1, visibilityTimeoutSeconds: 5, operationTimeoutMs: 10_000,
  maxRetries: 1, credentials: CREDENTIALS, ...extra,
});

function bus(app: string, topic: string, handler?: (ctx: MessageContext) => void | Promise<void>, o: { publish?: boolean; attempts?: number; inbox?: boolean; transport?: Partial<AwsSnsSqsOptions> } = {}): Messaging {
  const m = new Messaging({
    applicationName: app, transport: new AwsSnsSqsTransport(app, options(o.transport)), retryInitialDelayMs: 0, retryJitter: false, maxConsumerAttempts: o.attempts ?? 5, shutdownTimeoutMs: 5000,
    ...(o.inbox ? { inbox: new InMemoryInboxStore() } : {}),
  } as any);
  if (o.publish !== false) m.publishes(`${topic}:1.0`, { validate: false });
  if (handler) m.consumes(`${topic}:1.0`, handler, { validate: false });
  return m;
}

/** A transport-level handler: `decide(message, n)` returns what the pipeline would, so each outcome is driven directly. */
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
  const envelope = { messageId: id, messageType: topic, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "producer", payload: { text } };
  return {
    contract: ContractIdentity.parse(`${topic}:1.0`), body: Buffer.from(JSON.stringify(envelope)),
    headers: { "x-message-id": id, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "producer" },
  };
}

async function transports(topic: string, app: string, handler: Script, extra: Partial<AwsSnsSqsOptions> = {}) {
  const consumer = new AwsSnsSqsTransport(app, options(extra));
  const producer = new AwsSnsSqsTransport("producer", options());
  producer.declarePublisher(ContractIdentity.parse(`${topic}:1.0`));
  await consumer.start();
  await producer.start();
  await consumer.startConsuming([{ contract: ContractIdentity.parse(`${topic}:1.0`), handler, command: false }], { retry: new RetrySchedule(5, 0, 0, 1, false), shutdownTimeoutMs: 5000 });
  return { consumer, producer, close: async () => { await producer.stop(); await consumer.stop(); } };
}

class Raw {
  readonly sqs = new SQSClient({ region: "us-east-1", endpoint: ENDPOINT, credentials: CREDENTIALS });
  async url(queue: string): Promise<string> { return (await this.sqs.send(new GetQueueUrlCommand({ QueueName: queue }))).QueueUrl!; }
  async take(queue: string, waitSeconds = 5): Promise<Message[]> {
    const url = await this.url(queue);
    const out = (await this.sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 10, WaitTimeSeconds: waitSeconds, MessageAttributeNames: ["All"], VisibilityTimeout: 0 }))).Messages ?? [];
    for (const m of out) await this.sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: m.ReceiptHandle! }));
    return out;
  }
  close() { this.sqs.destroy(); }
}
async function withRaw<T>(work: (raw: Raw) => Promise<T>): Promise<T> {
  const raw = new Raw();
  try { return await work(raw); } finally { raw.close(); }
}

localstack("AWS SNS/SQS reliability and recovery", () => {
  it("keeps a long handler's message by extending visibility, so it is not redelivered", async () => {
    const topic = unique();
    const handler = new Script(async () => { await wait(13_000); return ack(); });   // 2.5 times the 5 second visibility timeout
    const { consumer, producer, close } = await transports(topic, "app-a", handler, { maxConcurrentCalls: 2 });
    try {
      await producer.publish(message(topic));
      await until(() => consumer.stats.settled["ack"] === 1, 40_000);
      await wait(6000);
    } finally {
      await close();
    }
    expect(handler.seen).toHaveLength(1);
    expect(consumer.stats.abandoned).toBe(0);
    expect(consumer.stats.visibilityExtended).toBeGreaterThanOrEqual(2);
  }, 90_000);

  it("redelivers a handler that outlives its visibility under the same id", async () => {
    const topic = unique();
    const handler = new Script(async (_m, n) => { if (n === 1) await wait(13_000); return ack(); });
    const { consumer, producer, close } = await transports(topic, "app-a", handler, { maxConcurrentCalls: 2, maxVisibilityExtensionSeconds: 0 });   // extension off
    const sent = message(topic);
    try {
      await producer.publish(sent);
      await until(() => handler.seen.length >= 2, 40_000);   // the message became visible again while the first handler still ran
      await until(() => (consumer.stats.settled["ack"] ?? 0) >= 1, 40_000);   // the second delivery acks; the first handler's late settlement may find its receipt handle stale and is not counted
    } finally {
      await close();
    }
    expect(new Set(handler.seen.map((m) => m.headers["x-message-id"]))).toEqual(new Set([sent.headers["x-message-id"]]));   // the same id arrives again: handlers must tolerate duplicates
    expect(consumer.stats.visibilityExtended).toBe(0);
  }, 90_000);

  it("parks a message that keeps failing on infrastructure at the redrive limit, not losing it", async () => {
    const topic = unique();
    const handler = new Script(() => { throw new Error("the handler's dependency is down"); });   // escapes the pipeline: abandoned, not settled by a disposition
    const { consumer, producer, close } = await transports(topic, "app-a", handler, { maxReceiveCount: 3 });
    const sent = message(topic);
    try {
      await producer.publish(sent);
      await until(() => consumer.stats.abandoned >= 3, 60_000);   // each abandon waits one second; after three receives SQS redrives it
      await wait(3000);
    } finally {
      await close();
    }
    expect(handler.seen).toHaveLength(3);
    expect(consumer.stats.abandoned).toBe(3);
    expect(consumer.stats.settled).toEqual({});
    await withRaw(async (raw) => {
      const [parked] = await raw.take(parkingQueueFor(queueFor("pt-", "app-a", topic)), 10);
      expect(parked, "the message is on the parking queue").toBeDefined();
      expect(JSON.parse(parked!.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!)["x-message-id"]).toBe(sent.headers["x-message-id"]);   // identity survives the redrive
      expect(JSON.parse(parked!.Body!).messageId).toBe(sent.headers["x-message-id"]);
    });
  }, 120_000);

  it("counts publishes and their failures", async () => {
    const topic = unique();
    const producer = bus("producer", topic);
    await producer.start();
    const absent = unique();
    const missing = bus("producer2", absent, undefined, { transport: { provisioningMode: TransportProvisioningMode.VerifyExisting, verifyTopics: false } });
    await missing.start();
    try {
      await producer.publish(topic, { text: "x" });
      await producer.publish(topic, { text: "y" });
      await expect(missing.publish(absent, { text: "x" })).rejects.toBeInstanceOf(TransportResourceMissingError);
      const m = missing.messageTransport as AwsSnsSqsTransport, p = producer.messageTransport as AwsSnsSqsTransport;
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
    const topic = unique();
    const runs: string[] = [];
    const consumer = bus("app-a", topic, (ctx) => void runs.push(ctx.messageId), { publish: false, inbox: true });
    const producer = bus("producer", topic);
    await consumer.start();
    await producer.start();
    let prepared: OutboundTransportMessage;
    try {
      prepared = producer.prepareEvent(topic, { text: "once" });   // what a retry after an unknown outcome publishes again: the same id
      await producer.messageTransport.publish(prepared);
      await producer.messageTransport.publish(prepared);
      await until(() => ((consumer.messageTransport as AwsSnsSqsTransport).stats.settled["ack"] ?? 0) >= 2, 30_000);   // both were delivered; both were acknowledged
    } finally {
      await producer.stop();
      await consumer.stop();
    }
    expect(runs).toEqual([prepared.headers["x-message-id"]]);   // at-least-once on the wire, exactly once for the handler
  }, 60_000);

  it("keeps identity when a parked message is replayed, and gives it a full set of attempts", async () => {
    const topic = unique();
    let healthy = false;
    const handled: [string, string][] = [];
    const consumer = bus("app-a", topic, (ctx) => {
      if (!healthy) throw new Error("bug");
      handled.push([ctx.messageId, `${ctx.headers["x-retry-count"] ?? "0"}/${ctx.headers["x-replay-count"] ?? "0"}`]);
    }, { publish: false, attempts: 2 });
    const other = bus("app-b", topic, () => {}, { publish: false });
    const producer = bus("producer", topic);
    for (const m of [consumer, other, producer]) await m.start();
    try {
      const originalId = await producer.publish(topic, { text: "replay me" });
      await until(() => (consumer.messageTransport as AwsSnsSqsTransport).stats.settled["fault"] === 1, 30_000);
      healthy = true;
      // The documented recipe (docs/aws-sns-sqs.md): the parked body and x-message-id, no retry or failure state, back onto the failing application's own queue.
      await withRaw(async (raw) => {
        const [parked] = await raw.take(parkingQueueFor(queueFor("pt-", "app-a", topic)), 10);
        expect(parked, "the message is on the parking queue").toBeDefined();
        const headers = JSON.parse(parked!.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!) as Record<string, string>;
        const keep = Object.fromEntries(Object.entries(headers).filter(([k]) => !/^x-(retry|error|invalid)-/.test(k)));
        keep["x-replay-count"] = "1";
        await raw.sqs.send(new SendMessageCommand({
          QueueUrl: await raw.url(queueFor("pt-", "app-a", topic)), MessageBody: parked!.Body!, MessageAttributes: { [HEADERS_ATTRIBUTE]: { DataType: "String", StringValue: JSON.stringify(keep) } },
        }));
      });
      await until(() => handled.length === 1, 30_000);
      await wait(2000);
      expect(handled).toEqual([[originalId, "0/1"]]);   // the canonical id, a full set of attempts (retry count 0), the audit count
      expect((other.messageTransport as AwsSnsSqsTransport).stats.settled).toEqual({ ack: 1 });   // the replay went to the failing application's queue only
    } finally {
      for (const m of [producer, other, consumer]) await m.stop();
    }
  }, 90_000);

  itPause("a paused broker makes a publish unknown, then not ready, and recovery follows", async () => {
    const topic = unique();
    const got: string[] = [];
    const consumer = bus("app-a", topic, (ctx) => void got.push(ctx.payload.text), { publish: false });
    const producer = bus("producer", topic, undefined, { transport: { operationTimeoutMs: 3000, maxRetries: 0 } });
    await consumer.start();
    await producer.start();
    const transport = producer.messageTransport as AwsSnsSqsTransport;
    try {
      execSync(PAUSE!);
      try {
        const error = await producer.publish(topic, { text: "during" }).catch((e) => e);
        expect(error).toBeInstanceOf(PublishOutcomeUnknownError);
        expect(classifyPublishOutcome(error)).toBe("unknown");
        expect(transport.isReady).toBe(false);
        expect(transport.stats.publishFailed["unknown"]).toBe(1);
      } finally {
        execSync(UNPAUSE!);
      }
      const deadline = Date.now() + 60_000;
      for (;;) {   // the SDK reconnects by itself; the health window ends and a publish succeeds
        try {
          await producer.publish(topic, { text: "after" });
          break;
        } catch (ex) {
          if (!(ex instanceof TransportUnavailableError) && !(ex instanceof PublishOutcomeUnknownError)) throw ex;
          if (Date.now() > deadline) throw new Error("the producer never recovered");
          await wait(1000);
        }
      }
      await until(() => got.includes("after"), 60_000);   // the consumer's poller recovered too
      expect(transport.stats.publishFailed["unknown"] ?? 0).toBeGreaterThanOrEqual(1);
      expect(transport.stats.published).toBeGreaterThanOrEqual(1);
    } finally {
      await producer.stop();
      await consumer.stop();
    }
  }, 150_000);
});

// -- the transactional outbox dispatching through the adapter --------------------------------------------------------------
localstackPg("AWS SNS/SQS with the PostgreSQL outbox", () => {
  const silent = { info() {}, warn() {}, error() {} };
  const scopes: string[] = [];

  async function withPool<T>(work: (pool: pg.Pool) => Promise<T>): Promise<T> {
    const pool = new pg.Pool({ connectionString: PG, max: 4 });
    try {
      await new PostgresOutboxStore("setup", pool, silent).createSchema();
      return await work(pool);
    } finally {
      for (const scope of scopes.splice(0)) await pool.query("DELETE FROM polytransit_outbox WHERE owner = $1", [scope]);   // what the test enqueued does not outlive it
      await pool.end();
    }
  }

  /** A validated producer Messaging (schema loaded directly), a scope's store and a dispatcher over a started AWS transport. */
  async function outbox(pool: pg.Pool, topic: string, transport: Partial<AwsSnsSqsOptions> = {}, dispatch: { maxAttempts?: number } = {}) {
    const m = new Messaging({ applicationName: "awsoutbox", transport: new AwsSnsSqsTransport("awsoutbox", options({ operationTimeoutMs: 5000, maxRetries: 0, ...transport })) } as any);
    m.publishes(`${topic}:1.0`);
    (m as any).store.add({ identity: ContractIdentity.parse(`${topic}:1.0`), hash: "sha256:x", validator: new SchemaValidator(SCHEMA) });
    const scope = "aws-" + randomUUID().slice(0, 10);
    scopes.push(scope);
    const store = new PostgresOutboxStore(scope, pool, silent);
    await m.messageTransport.start();
    await (m.messageTransport as AwsSnsSqsTransport).ensureEventRoute(ContractIdentity.parse(`${topic}:1.0`)).catch(() => {});   // the topic is known, so a paused broker is met by the publish itself: an unknown outcome
    const client = await pool.connect();
    let id: string;
    try {
      await client.query("BEGIN");
      id = await new PostgresOutboxWriter(scope, m).enqueueEvent(client, topic, { text: "from the outbox" });
      await client.query("COMMIT");
    } finally {
      client.release();
    }
    const dispatcher = new OutboxDispatcher(store, m.messageTransport, { retryInitialDelayMs: 0, retryMaxDelayMs: 0, pollIntervalMs: 50, leaseMs: 30_000, ...dispatch }, silent);
    return { m, store, dispatcher, id, scope };
  }

  it("delivers a row through SNS under the stored message id", async () => {
    const topic = unique();
    const got: string[] = [];
    const consumer = bus("app-a", topic, (ctx) => void got.push(ctx.messageId), { publish: false });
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
    const topic = unique();
    const got: string[] = [];
    const consumer = bus("app-a", topic, (ctx) => void got.push(ctx.messageId), { publish: false });
    await consumer.start();
    await withPool(async (pool) => {
      const { m, store, dispatcher, id, scope } = await outbox(pool, topic);
      try {
        execSync(PAUSE!);
        let result;
        try {
          result = await dispatcher.runOnce();   // the broker never answers: the outcome is unknown
        } finally {
          execSync(UNPAUSE!);
        }
        expect(result.sent).toBe(0);
        expect(result.retried).toBe(1);
        expect((await store.counts()).pending).toBe(1);
        expect((m.messageTransport as AwsSnsSqsTransport).stats.publishFailed).toEqual({ unknown: 1 });   // it was the publish that went unanswered
        const deadline = Date.now() + 90_000;
        while ((await store.counts()).sent === 0) {   // the SDK reconnects; the same row goes out again under the same id
          if (Date.now() > deadline) throw new Error("the dispatcher never recovered");
          await pool.query("UPDATE polytransit_outbox SET next_attempt_at = now() WHERE owner = $1", [scope]);
          await dispatcher.runOnce();
          await wait(1000);
        }
        await until(() => got.length >= 1, 30_000);
        expect(new Set(got)).toEqual(new Set([id]));   // possibly twice (the first send may have landed), always the one id
      } finally {
        await m.messageTransport.stop();
        await consumer.stop();
      }
    });
  }, 180_000);

  it("publishes a row again under the same id when a dispatcher dies after SNS accepted it", async () => {
    const topic = unique();
    const got: string[] = [];
    const consumer = bus("app-a", topic, (ctx) => void got.push(ctx.messageId), { publish: false, inbox: true });
    await consumer.start();
    await withPool(async (pool) => {
      const { m, store, dispatcher, id } = await outbox(pool, topic);
      try {
        const [record] = await store.claim(10, 1000, 10);   // a dispatcher claims the row ...
        await m.messageTransport.publish(recordToMessage(record!));   // ... SNS accepts it ...
        await wait(1500);                                   // ... and the dispatcher dies before recording "sent": the lease expires
        expect((await dispatcher.runOnce()).sent).toBe(1);  // another dispatcher publishes the row again
        await until(() => ((consumer.messageTransport as AwsSnsSqsTransport).stats.settled["ack"] ?? 0) >= 2, 30_000);
        expect(got).toEqual([id]);                          // twice on the wire with one id, once for the handler (the inbox); never lost
        expect(await store.counts()).toEqual({ pending: 0, sent: 1, failed: 0 });
      } finally {
        await m.messageTransport.stop();
        await consumer.stop();
      }
    });
  }, 90_000);

  it("charges a missing topic against the outbox attempts, unlike an unreachable broker", async () => {
    const topic = unique();
    await withPool(async (pool) => {
      const { m, store, dispatcher, scope } = await outbox(pool, topic, { provisioningMode: TransportProvisioningMode.VerifyExisting, verifyTopics: false }, { maxAttempts: 2 });
      try {
        await dispatcher.runOnce();
        await pool.query("UPDATE polytransit_outbox SET next_attempt_at = now() WHERE owner = $1", [scope]);
        await dispatcher.runOnce();
        expect(await store.counts()).toEqual({ pending: 0, sent: 0, failed: 1 });   // a configuration problem exhausts its attempts and parks the row
      } finally {
        await m.messageTransport.stop();
      }
    });
  }, 60_000);
});

// -- real AWS (gated by POLYTRANSIT_AWS_REAL=1; docs/live-cloud.md; PT-957) -------------------------------------------------
// Everything carries the prefix "ptsmoke-" and is deleted in `finally`. The paused-broker tests are not repeated here: a cloud cannot be paused. The real run has no ordering or timing
// control over SQS, so the checks use the same identity assertions as above with real visibility timeouts of a few seconds.
const RPREFIX = "ptsmoke-";
const RREGION = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-1";
const rnames = () => {
  const run = randomUUID().replaceAll("-", "").slice(0, 8);
  return { contract: `smoke.${[...run].map((c) => String.fromCharCode(97 + Number.parseInt(c, 16))).join("")}`, app: (n: string) => `smoke-${run}-${n}` };
};
const ropts = (extra: Partial<AwsSnsSqsOptions> = {}): AwsSnsSqsOptions =>
  ({ region: RREGION, namePrefix: RPREFIX, provisioningMode: TransportProvisioningMode.CreateIfMissing, waitTimeSeconds: 2, visibilityTimeoutSeconds: 10, ...extra });
function rbus(app: string, contract: string, handler?: (ctx: MessageContext) => void | Promise<void>, o: { publish?: boolean; attempts?: number; inbox?: boolean } = {}): Messaging {
  const m = new Messaging({
    applicationName: app, transport: new AwsSnsSqsTransport(app, ropts()), retryInitialDelayMs: 0, retryJitter: false, maxConsumerAttempts: o.attempts ?? 5, shutdownTimeoutMs: 5000,
    ...(o.inbox ? { inbox: new InMemoryInboxStore() } : {}),
  } as any);
  if (o.publish !== false) m.publishes(`${contract}:1.0`, { validate: false });
  if (handler) m.consumes(`${contract}:1.0`, handler, { validate: false });
  return m;
}
async function rcleanup(apps: string[], contract: string): Promise<void> {
  const sqs = new SQSClient({ region: RREGION }), sns = new SNSClient({ region: RREGION });
  try {
    for (const name of apps.flatMap((a) => [queueFor(RPREFIX, a, contract), parkingQueueFor(queueFor(RPREFIX, a, contract))])) {
      try { await sqs.send(new DeleteQueueCommand({ QueueUrl: (await sqs.send(new GetQueueUrlCommand({ QueueName: name }))).QueueUrl! })); } catch { /* not found */ }
    }
    try { await sns.send(new DeleteTopicCommand({ TopicArn: (await sns.send(new CreateTopicCommand({ Name: topicFor(RPREFIX, contract) }))).TopicArn! })); } catch { /* not found */ }
  } finally { sqs.destroy(); sns.destroy(); }
}
/** Takes what arrives on a queue within `timeoutMs`, deleting it. */
async function rtake(queue: string, count: number, timeoutMs: number): Promise<Message[]> {
  const sqs = new SQSClient({ region: RREGION });
  const got: Message[] = [];
  try {
    const url = (await sqs.send(new GetQueueUrlCommand({ QueueName: queue }))).QueueUrl!;
    const deadline = Date.now() + timeoutMs;
    while (got.length < count && Date.now() < deadline) {
      const out = (await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 10, WaitTimeSeconds: 5, MessageAttributeNames: ["All"] }))).Messages ?? [];
      for (const m of out) await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: m.ReceiptHandle! }));
      got.push(...out);
    }
    return got;
  } finally { sqs.destroy(); }
}

realAws("AWS SNS/SQS reliability against a real account", () => {
  it("retries a failing handler under the original message id, then succeeds once", async () => {
    const { contract, app } = rnames();
    const a = app("a"), seen: Array<[string, string]> = [], ok: string[] = [];
    const consumer = rbus(a, contract, (ctx) => {
      seen.push([ctx.messageId, String(ctx.headers["x-retry-count"] ?? "0")]);
      if (seen.length <= 2) throw new Error("not yet");
      ok.push(ctx.messageId);
    }, { publish: false, attempts: 5 });
    const producer = rbus(app("p"), contract);
    try {
      await consumer.start();
      await producer.start();
      await producer.publish(contract, { text: "retry" });
      await until(() => ok.length === 1, 120_000);
      await wait(5000);   // nothing runs after the success
      expect(ok).toHaveLength(1);
      expect(seen.map(([, c]) => c)).toEqual(["0", "1", "2"]);
      expect(new Set(seen.map(([id]) => id)).size).toBe(1);   // the retry copies keep the original message id
    } finally {
      for (const m of [producer, consumer]) await m.stop().catch(() => {});
      await rcleanup([a, app("p")], contract);
    }
  }, 180_000);

  it("parks a poison message after the configured attempts, under its original message id", async () => {
    const { contract, app } = rnames();
    const a = app("a"), ids: string[] = [];
    const consumer = rbus(a, contract, (ctx) => { ids.push(ctx.messageId); throw new Error("always"); }, { publish: false, attempts: 3 });
    const producer = rbus(app("p"), contract);
    try {
      await consumer.start();
      await producer.start();
      await producer.publish(contract, { text: "poison" });
      await until(() => ids.length >= 3, 120_000);
      const [parked] = await rtake(parkingQueueFor(queueFor(RPREFIX, a, contract)), 1, 90_000);
      expect(parked, "the message is on the parking queue").toBeDefined();
      expect(parked!.MessageAttributes![PARKED_REASON_ATTRIBUTE]!.StringValue).toBe("fault");
      expect(ids).toHaveLength(3);
      expect(new Set(ids).size).toBe(1);
      expect(JSON.parse(parked!.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!)["x-message-id"]).toBe(ids[0]);
    } finally {
      for (const m of [producer, consumer]) await m.stop().catch(() => {});
      await rcleanup([a, app("p")], contract);
    }
  }, 180_000);

  it("redrives a message that keeps failing on infrastructure to the parking queue at maxReceiveCount, keeping its id", async () => {
    const { contract, app } = rnames();
    const a = app("a"), handler = new Script(() => { throw new Error("the handler's dependency is down"); });
    const consumer = new AwsSnsSqsTransport(a, ropts({ maxReceiveCount: 3 }));
    const producer = new AwsSnsSqsTransport(app("p"), ropts());
    producer.declarePublisher(ContractIdentity.parse(`${contract}:1.0`));
    const sent = message(contract);
    try {
      await consumer.start();
      await producer.start();
      await consumer.startConsuming([{ contract: ContractIdentity.parse(`${contract}:1.0`), handler, command: false }], { retry: new RetrySchedule(5, 0, 0, 1, false), shutdownTimeoutMs: 5000 });
      await producer.publish(sent);
      await until(() => consumer.stats.abandoned >= 3, 120_000);
      const [parked] = await rtake(parkingQueueFor(queueFor(RPREFIX, a, contract)), 1, 90_000);
      expect(parked, "the message is on the parking queue").toBeDefined();
      expect(handler.seen).toHaveLength(3);
      expect(JSON.parse(parked!.MessageAttributes![HEADERS_ATTRIBUTE]!.StringValue!)["x-message-id"]).toBe(sent.headers["x-message-id"]);
    } finally {
      await producer.stop().catch(() => {});
      await consumer.stop().catch(() => {});
      await rcleanup([a, app("p")], contract);
    }
  }, 180_000);

  it("delivers a message published twice under one id twice and runs the handler once with the inbox", async () => {
    const { contract, app } = rnames();
    const a = app("a"), runs: string[] = [];
    const consumer = rbus(a, contract, (ctx) => void runs.push(ctx.messageId), { publish: false, inbox: true });
    const producer = rbus(app("p"), contract);
    try {
      await consumer.start();
      await producer.start();
      const prepared = producer.prepareEvent(contract, { text: "once" });
      await producer.messageTransport.publish(prepared);
      await producer.messageTransport.publish(prepared);
      await until(() => ((consumer.messageTransport as AwsSnsSqsTransport).stats.settled["ack"] ?? 0) >= 2, 120_000);
      expect(runs).toEqual([prepared.headers["x-message-id"]]);
    } finally {
      for (const m of [producer, consumer]) await m.stop().catch(() => {});
      await rcleanup([a, app("p")], contract);
    }
  }, 180_000);
});

realAwsPg("AWS SNS/SQS with the PostgreSQL outbox against a real account", () => {
  const silent = { info() {}, warn() {}, error() {} };

  it("publishes a row again under the same id when the dispatcher dies before recording sent, and the consumer receives it", async () => {
    const { contract, app } = rnames();
    const a = app("a"), got: string[] = [], scope = "awsreal-" + randomUUID().slice(0, 10);
    const consumer = rbus(a, contract, (ctx) => void got.push(ctx.messageId), { publish: false, inbox: true });
    const pool = new pg.Pool({ connectionString: PG, max: 4 });
    const m = new Messaging({ applicationName: app("o"), transport: new AwsSnsSqsTransport(app("o"), ropts()) } as any);
    try {
      await new PostgresOutboxStore("setup", pool, silent).createSchema();
      await consumer.start();
      m.publishes(`${contract}:1.0`);
      (m as any).store.add({ identity: ContractIdentity.parse(`${contract}:1.0`), hash: "sha256:x", validator: new SchemaValidator(SCHEMA) });
      await m.messageTransport.start();
      const store = new PostgresOutboxStore(scope, pool, silent);
      const client = await pool.connect();
      let id: string;
      try {
        await client.query("BEGIN");
        id = await new PostgresOutboxWriter(scope, m).enqueueEvent(client, contract, { text: "from the outbox" });
        await client.query("COMMIT");
      } finally { client.release(); }
      const dispatcher = new OutboxDispatcher(store, m.messageTransport, { retryInitialDelayMs: 0, retryMaxDelayMs: 0, pollIntervalMs: 50, leaseMs: 30_000 }, silent);
      const [record] = await store.claim(10, 1000, 10);              // a dispatcher claims the row ...
      await m.messageTransport.publish(recordToMessage(record!));    // ... SNS accepts it ...
      await wait(1500);                                              // ... and it dies before recording "sent": the lease expires
      expect((await dispatcher.runOnce()).sent).toBe(1);             // another dispatcher publishes the row again
      await until(() => ((consumer.messageTransport as AwsSnsSqsTransport).stats.settled["ack"] ?? 0) >= 2, 120_000);
      expect(got).toEqual([id]);                                     // twice on the wire under one id, once for the handler
      expect(await store.counts()).toEqual({ pending: 0, sent: 1, failed: 0 });
    } finally {
      await m.messageTransport.stop().catch(() => {});
      await consumer.stop().catch(() => {});
      await pool.query("DELETE FROM polytransit_outbox WHERE owner = $1", [scope]).catch(() => {});
      await pool.end();
      await rcleanup([a], contract);
    }
  }, 180_000);
});
