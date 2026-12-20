// PT-933: the Azure Service Bus event transport (docs/azure-service-bus-typescript.md).
// The first group needs no broker. The rest run against the Service Bus **emulator** (`docker compose -f docker-compose.servicebus.yml up -d --wait`,
// POLYTRANSIT_ASB_CONNECTION_STRING): its entities come from conformance/servicebus/emulator-config.json (topics conf.az00.., subscriptions azapp1..azapp4 with the target rule),
// so the adapter runs verify-existing without the management API, exactly how a production namespace managed by infrastructure code is used.
// The real-namespace test runs only with POLYTRANSIT_ASB_REAL_CONNECTION_STRING (a disposable Standard-tier namespace with Manage rights; docs/live-cloud.md).
import { randomUUID } from "node:crypto";
import { ServiceBusClient, ServiceBusAdministrationClient } from "@azure/service-bus";
import { describe, expect, it } from "vitest";
import {
  ContractIdentity, ContractValidationError, EndpointNotFoundError, InMemoryInboxStore, Messaging, PublishOutcomeUnknownError, PublishRejectedError, SchemaValidator, StartupError, TransportCapabilities,
  TransportProvisioningMode, TransportResourceMissingError, TransportUnavailableError, UnsupportedTransportCapabilityError, classifyPublishOutcome, type MessageContext,
  type OutboundTransportMessage, RequestFailure, RequestTimeoutError, requireCapability,
} from "../src/index.js";
import { AzureServiceBusTransport, commandQueueFor, replyQueueFor, replyTargetFor, subscriptionFor, targetFilter, topicFor, type AzureServiceBusOptions } from "../src/azure-servicebus.js";

const EMULATOR = process.env.POLYTRANSIT_ASB_CONNECTION_STRING;
const REAL = process.env.POLYTRANSIT_ASB_REAL_CONNECTION_STRING;
const emulator = EMULATOR ? describe : describe.skip;
const real = REAL ? describe : describe.skip;

const SCHEMA = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", required: ["text"], properties: { text: { type: "string" } }, additionalProperties: false };
const APPS = ["azapp1", "azapp2", "azapp3", "azapp4"];   // the subscriptions the emulator configuration creates on every topic
let topicCounter = 0;
const nextTopic = () => {
  const n = topicCounter++;
  if (n >= 40) throw new Error("the emulator configuration has 40 topics; add more to conformance/servicebus/emulator-config.json");
  return `conf.az${String(n).padStart(2, "0")}`;
};
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await wait(100);
  }
}

const options = (extra: Partial<AzureServiceBusOptions> = {}): AzureServiceBusOptions => ({ connectionString: EMULATOR!, useManagementApi: false, operationTimeoutMs: 10_000, maxRetries: 1, ...extra });

function bus(app: string, topic: string, handler?: (ctx: MessageContext) => void | Promise<void>, o: { validate?: boolean; publish?: boolean; attempts?: number; inbox?: boolean; transport?: Partial<AzureServiceBusOptions> } = {}): Messaging {
  const m = new Messaging({
    applicationName: app, transport: new AzureServiceBusTransport(app, options(o.transport)), retryInitialDelayMs: 0, retryJitter: false, maxConsumerAttempts: o.attempts ?? 5,
    shutdownTimeoutMs: 5000, logger: process.env.TS_DEBUG ? console : undefined, ...(o.inbox ? { inbox: new InMemoryInboxStore() } : {}),
  } as any);
  if (o.publish !== false) m.publishes(`${topic}:1.0`, { validate: o.validate ?? false });
  if (handler) m.consumes(`${topic}:1.0`, handler, { validate: o.validate ?? false });
  if (o.validate) (m as any).store.add({ identity: ContractIdentity.parse(`${topic}:1.0`), hash: "sha256:x", validator: new SchemaValidator(SCHEMA) });
  return m;
}

/** Everything on a dead-letter queue, taken off it. */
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

describe("the Azure Service Bus transport: no broker needed", () => {
  it("names entities like the .NET adapter", () => {
    expect(topicFor("orders.order-submitted")).toBe("orders.order-submitted");
    expect(subscriptionFor("billing")).toBe("billing");
    expect(targetFilter("billing")).toBe("[x-target-application] IS NULL OR [x-target-application] = 'billing'");
    expect(targetFilter("o'brien")).toBe("[x-target-application] IS NULL OR [x-target-application] = 'o''brien'");
  });

  it.each(["", "-a", "a-", "a b", "a".repeat(261), "a/"])("names the rule when a contract name cannot be a topic: %j", (name) => {
    expect(() => topicFor(name)).toThrow(/topic name/);
  });

  it.each(["", "a/b", "-a", "a".repeat(51), "a b"])("names the rule when an application name cannot be a subscription: %j", (name) => {
    expect(() => subscriptionFor(name)).toThrow(/subscription name/);
  });

  it.each<[Partial<AzureServiceBusOptions>, RegExp]>([
    [{}, /exactly one/],
    [{ connectionString: "x", fullyQualifiedNamespace: "y" }, /exactly one/],
    [{ fullyQualifiedNamespace: "ns.servicebus.windows.net" }, /needs a credential/],
    [{ connectionString: "x", credential: { getToken: async () => null } }, /only used with/],
    [{ connectionString: "x", provisioningMode: TransportProvisioningMode.CreateIfMissing, useManagementApi: false }, /needs the management API/],
    [{ connectionString: "x", maxConcurrentCalls: 0 }, /maxConcurrentCalls/],
    [{ connectionString: "x", lockDurationSeconds: 1 }, /lockDurationSeconds/],
    [{ connectionString: "x", maxDeliveryCount: 0 }, /maxDeliveryCount/],
    [{ connectionString: "x", operationTimeoutMs: 0 }, /operationTimeoutMs/],
    [{ connectionString: "x", maxRetries: -1 }, /maxRetries/],
  ])("refuses options that cannot work before any connection: %j", (o, message) => {
    expect(() => new AzureServiceBusTransport("app", o)).toThrow(message);
  });

  it("creates nothing by default and declares exactly what it supports", () => {
    const t = new AzureServiceBusTransport("app", { connectionString: "x" });
    expect(t.provider).toBe("azure-service-bus");
    for (const c of ["Events", "Consuming", "Commands", "RequestReply", "EventRouteProvisioning", "CreatesResources", "PreprovisionedResources"] as const) expect(t.capabilities & TransportCapabilities[c]).toBe(TransportCapabilities[c]);
    expect(t.capabilities & TransportCapabilities.Notifications).toBe(TransportCapabilities.Notifications);   // heard through a per-process subscription (docs/contract-notifications-cloud-design.md)
    for (const c of ["DelayedDelivery", "UnroutableDetection"] as const) expect(t.capabilities & TransportCapabilities[c]).toBe(0);
    expect(new AzureServiceBusTransport("app", { connectionString: "x", useManagementApi: false }).capabilities & TransportCapabilities.CreatesResources).toBe(0);
    const m = new Messaging({ applicationName: "app", transport: t });
    expect(() => m.sends("scratch.do:1.0", { validate: false })).not.toThrow();
    expect(() => m.requests("a.ask:1.0", "a.answer:1.0", { validate: false })).not.toThrow();   // so are requests (docs/request-response-cloud-design.md)
    expect(() => requireCapability(t, TransportCapabilities.DelayedDelivery)).toThrow(UnsupportedTransportCapabilityError);
  });

  it("names reply queues and sessions like the .NET adapter and refuses what cannot be one", () => {
    const sid = "0123456789abcdef0123456789abcdef";
    expect(replyQueueFor("azapp1")).toBe("azapp1._reply");
    expect(replyTargetFor(`azapp1._reply.${sid}`)).toEqual({ queue: "azapp1._reply", sessionId: sid });
    expect(replyTargetFor(`my.app-1._reply.${sid}`)).toEqual({ queue: "my.app-1._reply", sessionId: sid });
    for (const bad of ["", "azapp1._reply", `azapp1._reply.${sid.toUpperCase()}`, `azapp1.cmd.${sid}`, `amq.x._reply.${sid}`, `/${sid}`]) expect(() => replyTargetFor(bad)).toThrow(RangeError);
    const t = new AzureServiceBusTransport("x", { connectionString: "x" });
    for (const app of ["", "-a", "a b", "a".repeat(300)]) expect(() => t.validateReplyOwner(app)).toThrow(/reply queue/);
  });

  it("keys the inbox on <application>.<contract> and <application>.<contract>._command", () => {
    const t = new AzureServiceBusTransport("billing", { connectionString: "x" });
    expect(t.consumerName(ContractIdentity.parse("orders.order-submitted:1.0"), false)).toBe("billing.orders.order-submitted");
    expect(t.consumerName(ContractIdentity.parse("orders.cancel-order:1.0"), true)).toBe("billing.orders.cancel-order._command");
  });

  it("classifies a missing resource as not sent and a rejection as rejected", () => {
    expect(classifyPublishOutcome(new TransportResourceMissingError("t"))).toBe("not-sent");
    expect(classifyPublishOutcome(new PublishRejectedError("x"))).toBe("rejected");
    expect(classifyPublishOutcome(new PublishOutcomeUnknownError("x"))).toBe("unknown");
  });

  const message = (name: string, extra: Partial<OutboundTransportMessage> = {}): OutboundTransportMessage =>
    ({ contract: ContractIdentity.parse(`${name}:1.0`), body: Buffer.from("{}"), headers: { "x-message-id": randomUUID() }, ...extra });

  it("names the command queue like the .NET adapter and refuses a name that can never be one", () => {
    expect(commandQueueFor("billing", "orders.cancel-order")).toBe("billing/orders.cancel-order._command");
    expect(() => commandQueueFor("bil ling", "orders.cancel-order")).toThrow(/queue name/);
    expect(() => commandQueueFor("a", "b".repeat(300))).toThrow(/queue name/);
  });

  it("rejects a command whose queue name can never exist, not retried as a missing endpoint", async () => {
    const t = new AzureServiceBusTransport("app", { connectionString: "x" });
    (t as any).client = {};
    (t as any).started = true;
    await expect(t.publish(message("a.b", { endpoint: "bil ling" }))).rejects.toBeInstanceOf(PublishRejectedError);
  });

  it("rejects a name that can never be a topic, not retried as a missing resource", async () => {
    const t = new AzureServiceBusTransport("app", { connectionString: "x" });
    (t as any).client = {};
    (t as any).started = true;
    const error = await t.publish(message(`${"a.".repeat(130)}a`)).catch((e) => e);
    expect(error).toBeInstanceOf(PublishRejectedError);
    expect(error.message).toMatch(/topic name/);
    expect(classifyPublishOutcome(error)).toBe("rejected");
  });

  it("sends the time to live and counts a publish", async () => {
    const sent: any[] = [];
    const t = new AzureServiceBusTransport("app", { connectionString: "x" });
    (t as any).client = {};
    (t as any).started = true;
    (t as any).senders.set("t:a.b", { sendMessages: async (m: unknown) => void sent.push(m) });
    await t.publish(message("a.b", { ttlMs: 30_000 }));
    expect(sent[0].timeToLive).toBe(30_000);
    expect(sent[0].contentType).toBe("application/json");
    expect(t.stats.published).toBe(1);
  });

  it("maps a credential failure to not sent, not rejected", async () => {
    const t = new AzureServiceBusTransport("app", { connectionString: "x" });
    (t as any).client = {};
    (t as any).started = true;
    const failure = Object.assign(new Error("token endpoint unreachable"), { name: "AuthenticationError" });
    (t as any).senders.set("t:a.b", { sendMessages: async () => { throw failure; } });
    const error = await t.publish(message("a.b")).catch((e) => e);
    expect(error).toBeInstanceOf(TransportUnavailableError);
    expect(error).not.toBeInstanceOf(PublishOutcomeUnknownError);
    expect(classifyPublishOutcome(error)).toBe("not-sent");
  });

  it("is not sent before start", async () => {
    const t = new AzureServiceBusTransport("app", { connectionString: "x" });
    await expect(t.publish(message("a.b"))).rejects.toBeInstanceOf(TransportUnavailableError);
    expect(t.isReady).toBe(false);
  });

  it("fails a consumer's startup with a transient cause and a publish is unknown, when the namespace is unreachable", async () => {
    const cs = "Endpoint=sb://127.0.0.1:1;SharedAccessKeyName=k;SharedAccessKey=v;UseDevelopmentEmulator=true;";
    const t = new AzureServiceBusTransport("app", { connectionString: cs, useManagementApi: false, maxRetries: 0, operationTimeoutMs: 3000 });
    const m = new Messaging({ applicationName: "app", transport: t });
    m.consumes("a.b:1.0", () => {}, { validate: false });
    const error = await m.start().catch((e) => e);
    expect(error).toBeInstanceOf(StartupError);
    expect(error.transient).toBe(true);
    expect(t.isReady).toBe(false);
    const p = new Messaging({ applicationName: "app", transport: new AzureServiceBusTransport("app", { connectionString: cs, useManagementApi: false, maxRetries: 0, operationTimeoutMs: 3000 }) });
    p.publishes("a.b:1.0", { validate: false });
    await p.start();   // the SDK connects on first use: a publisher starts, and its first publish says what happened
    try {
      await expect(p.publish("a.b", { text: "x" })).rejects.toBeInstanceOf(PublishOutcomeUnknownError);
      expect(p.messageTransport.isReady).toBe(false);
    } finally {
      await p.stop();
    }
  }, 30_000);
});

emulator("the Azure Service Bus transport against the emulator", () => {
  it("gives every subscribed application one copy with the envelope intact", async () => {
    const topic = nextTopic();
    const got: Record<string, MessageContext[]> = { azapp1: [], azapp2: [], azapp3: [] };
    const consumers = Object.keys(got).map((app) => bus(app, topic, (ctx) => void got[app]!.push(ctx), { publish: false }));
    const producer = bus("azproducer", topic);
    for (const m of [...consumers, producer]) await m.start();
    try {
      await producer.publish(topic, { text: "hello" }, { correlationId: "corr-1" });
      await until(() => Object.values(got).every((v) => v.length === 1));
      await wait(2000);   // nobody gets a second copy
    } finally {
      for (const m of [producer, ...consumers]) await m.stop();
    }
    const contexts = Object.values(got).map((v) => v[0]!);
    expect(Object.values(got).every((v) => v.length === 1)).toBe(true);
    expect(new Set(contexts.map((c) => c.messageId)).size).toBe(1);   // one message, the same id everywhere
    for (const c of contexts) {
      expect(c.payload).toEqual({ text: "hello" });
      expect(c.correlationId).toBe("corr-1");
      expect(c.contract.toString()).toBe(`${topic}:1.0`);
      expect(c.source).toBe("azproducer");
    }
  }, 60_000);

  it("shares the work among the workers of one application", async () => {
    const topic = nextTopic();
    const got: [number, string][] = [];
    const worker = (n: number) => async (ctx: MessageContext) => { await wait(50); got.push([n, ctx.payload.text]); };
    const workers = [1, 2, 3].map((n) => bus("azapp1", topic, worker(n), { publish: false }));
    const producer = bus("azproducer", topic);
    for (const m of [...workers, producer]) await m.start();
    try {
      for (let i = 0; i < 30; i++) await producer.publish(topic, { text: String(i) });
      await until(() => got.length >= 30);
      await wait(2000);
    } finally {
      for (const m of [producer, ...workers]) await m.stop();
    }
    expect(got.map(([, t]) => t).sort()).toEqual(Array.from({ length: 30 }, (_, i) => String(i)).sort());   // every message once: no duplicates, none lost
    expect(new Set(got.map(([n]) => n)).size).toBeGreaterThan(1);                                           // and more than one worker took part
  }, 90_000);

  it("writes and reads the wire format of the .NET adapter", async () => {
    const topic = nextTopic();
    const got: MessageContext[] = [];
    const consumer = bus("azapp1", topic, (ctx) => void got.push(ctx), { publish: false });
    const producer = bus("azproducer", topic);
    await consumer.start();
    await producer.start();
    const client = new ServiceBusClient(EMULATOR!);
    try {
      await producer.publish(topic, { text: "from typescript" }, { correlationId: "c-9" });
      await until(() => got.length === 1);
      // What a raw receiver of another SDK sees on a second subscription: the broker id, content type, correlation id and every header as an application property.
      const receiver = client.createReceiver(topic, "azapp2", { skipParsingBodyAsJson: true });
      const [raw] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 10_000 });
      await receiver.completeMessage(raw!);
      await receiver.close();
      const props = raw!.applicationProperties as Record<string, string>;
      expect(raw!.messageId).toBe(props["x-message-id"]);
      expect(raw!.messageId).toBe(got[0]!.messageId);
      expect(raw!.contentType).toBe("application/json");
      expect(raw!.correlationId).toBe("c-9");
      expect(props["x-message-type"]).toBe(topic);
      expect(props["x-contract-version"]).toBe("1.0");
      expect(props["x-source"]).toBe("azproducer");
      expect(props["x-correlation-id"]).toBe("c-9");
      expect(JSON.parse(Buffer.from(raw!.body).toString()).payload).toEqual({ text: "from typescript" });

      // A message written the way the .NET transport writes one (broker id = x-message-id, every header an application property) is consumed unchanged.
      const netId = randomUUID();
      const envelope = { messageId: netId, messageType: topic, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "dotnet-app", correlationId: "net-corr", payload: { text: "from dotnet" } };
      const headers = { "x-message-id": netId, "x-message-type": topic, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app", "x-correlation-id": "net-corr" };
      const sender = client.createSender(topic);
      await sender.sendMessages({ body: Buffer.from(JSON.stringify(envelope)), contentType: "application/json", messageId: netId, correlationId: "net-corr", applicationProperties: headers });
      await sender.close();
      await until(() => got.length === 2);
      expect(got[1]!.messageId).toBe(netId);
      expect(got[1]!.payload).toEqual({ text: "from dotnet" });
      expect(got[1]!.source).toBe("dotnet-app");
      expect(got[1]!.correlationId).toBe("net-corr");
    } finally {
      await client.close();
      await producer.stop();
      await consumer.stop();
    }
  }, 60_000);

  it("refuses a payload that breaks the contract before anything is sent, and dead-letters a bad message", async () => {
    const topic = nextTopic();
    const got: MessageContext[] = [];
    const consumer = bus("azapp1", topic, (ctx) => void got.push(ctx), { publish: false, validate: true });
    const producer = bus("azproducer", topic, undefined, { validate: true });
    await consumer.start();
    await producer.start();
    try {
      await expect(producer.publish(topic, { unexpected: 1 })).rejects.toBeInstanceOf(ContractValidationError);
      // A producer that does not validate (or another SDK) sends a message that breaks the schema: the consumer parks it, it never reaches the handler.
      const lax = bus("azlax", topic);
      await lax.start();
      try { await lax.publish(topic, { unexpected: 1 }); } finally { await lax.stop(); }
      await wait(4000);
    } finally {
      await producer.stop();
      await consumer.stop();
    }
    expect(got).toEqual([]);
    const parked = await deadLetters(topic, "azapp1");
    expect(parked.map((m) => m.deadLetterReason)).toEqual(["invalid"]);
    expect(parked[0]!.deadLetterErrorDescription?.toLowerCase()).toContain("validation");
    expect((parked[0]!.applicationProperties as Record<string, string>)["x-invalid-consumer"]).toBe("azapp1");   // the diagnostics are properties, as in .NET
  }, 60_000);

  it("fails startup naming a missing subscription and creates nothing", async () => {
    const topic = nextTopic();
    const consumer = bus("no-such-app", topic, () => {}, { publish: false });
    const error = await consumer.start().catch((e) => e);
    expect(error).toBeInstanceOf(TransportResourceMissingError);
    expect(error.resource).toBe(`${topic}/no-such-app`);
    expect(error.message).toContain("'no-such-app'");
    expect(error.message).toContain("polytransit-target");
  }, 30_000);

  it("reports a missing topic as not sent and never creates it", async () => {
    const topic = "conf.nosuchtopic";
    const producer = bus("azproducer", topic);
    await producer.start();
    try {
      const error = await producer.publish(topic, { text: "x" }).catch((e) => e);
      expect(error).toBeInstanceOf(TransportResourceMissingError);
      expect(classifyPublishOutcome(error)).toBe("not-sent");
      expect(error.message).toContain(topic);
    } finally {
      await producer.stop();
    }
  }, 30_000);

  it("retries a failing handler with the attempt counted, then succeeds", async () => {
    const topic = nextTopic();
    const attempts: string[] = [];
    const consumer = bus("azapp1", topic, (ctx) => {
      attempts.push(ctx.headers["x-retry-count"] ?? "0");
      if (attempts.length < 3) throw new Error("boom");
    }, { publish: false });
    const producer = bus("azproducer", topic);
    await consumer.start();
    await producer.start();
    try {
      await producer.publish(topic, { text: "x" });
      await until(() => attempts.length === 3);
      await wait(2000);
    } finally {
      await producer.stop();
      await consumer.stop();
    }
    expect(attempts).toEqual(["0", "1", "2"]);
  }, 60_000);

  it("dead-letters a message that keeps failing, with the fault reason, only for that application", async () => {
    const topic = nextTopic();
    const seen = { azapp1: 0, azapp2: 0 };
    const failing = bus("azapp1", topic, () => { seen.azapp1++; throw new Error("always"); }, { publish: false, attempts: 2 });
    const healthy = bus("azapp2", topic, () => { seen.azapp2++; }, { publish: false });
    const producer = bus("azproducer", topic);
    for (const m of [failing, healthy, producer]) await m.start();
    try {
      await producer.publish(topic, { text: "x" });
      await until(() => seen.azapp1 === 2 && seen.azapp2 >= 1);
      await wait(2000);
    } finally {
      for (const m of [producer, healthy, failing]) await m.stop();
    }
    expect(seen).toEqual({ azapp1: 2, azapp2: 1 });   // the retry copy was addressed to the failing application only
    const parked = await deadLetters(topic, "azapp1");
    expect(parked.map((m) => m.deadLetterReason)).toEqual(["fault"]);
    expect((parked[0]!.applicationProperties as Record<string, string>)["x-error-consumer"]).toBe("azapp1");
    expect(await deadLetters(topic, "azapp2", 3000)).toEqual([]);
  }, 90_000);

  it("lets a running handler finish and settle during a graceful stop, so the message is not delivered again", async () => {
    const topic = nextTopic();
    let started = false;
    const handled: string[] = [];
    const consumer = bus("azapp1", topic, async (ctx) => { started = true; await wait(2000); handled.push(ctx.payload.text); }, { publish: false });
    const producer = bus("azproducer", topic);
    await consumer.start();
    await producer.start();
    try {
      await producer.publish(topic, { text: "finishes" });
      await until(() => started, 20_000);
      await consumer.stop();   // the shutdown timeout (5 s) outlasts the handler: it completes and settles
      expect(handled).toEqual(["finishes"]);
      expect((consumer.messageTransport as AzureServiceBusTransport).stats.settled).toEqual({ ack: 1 });
      expect((consumer.messageTransport as AzureServiceBusTransport).stats.abandoned).toBe(0);
    } finally {
      await producer.stop();
    }
  }, 60_000);

  it("gives a message back when a stop interrupts its handler, for another worker", async () => {
    const topic = nextTopic();
    let started = false;
    const finished: string[] = [];
    const first = bus("azapp1", topic, async () => { started = true; await wait(60_000); }, { publish: false });
    (first.messageTransport as any).shutdownTimeoutMs = 1000;
    const producer = bus("azproducer", topic);
    await first.start();
    await producer.start();
    try {
      await producer.publish(topic, { text: "survives" });
      await until(() => started, 20_000);
      await first.stop();   // the handler outlives the shutdown timeout: the message is abandoned, not lost
      const second = bus("azapp1", topic, (ctx) => void finished.push(ctx.payload.text), { publish: false });
      await second.start();
      try { await until(() => finished[0] === "survives", 30_000); } finally { await second.stop(); }
    } finally {
      await producer.stop();
    }
  }, 120_000);
});

let commandCounter = 0;
const nextCommand = () => {
  const n = commandCounter++;
  if (n >= 8) throw new Error("the emulator configuration has 8 command queues; add more to conformance/servicebus/emulator-config.json");
  return `conf.cmd${n}`;
};

function cmdBus(app: string, contract: string, handler?: (ctx: MessageContext) => void | Promise<void>, o: { sender?: boolean; attempts?: number; inbox?: boolean } = {}): Messaging {
  const m = new Messaging({
    applicationName: app, transport: new AzureServiceBusTransport(app, options()), retryInitialDelayMs: 0, retryJitter: false, maxConsumerAttempts: o.attempts ?? 5,
    shutdownTimeoutMs: 5000, logger: process.env.TS_DEBUG ? console : undefined, ...(o.inbox ? { inbox: new InMemoryInboxStore() } : {}),
  } as any);
  if (o.sender !== false) m.sends(`${contract}:1.0`, { validate: false });
  if (handler) m.handles(`${contract}:1.0`, handler, { validate: false });
  return m;
}

/** Everything on a queue (or its dead-letter queue), taken off it unless `keep`. */
async function rawQueue(queue: string, o: { deadLetter?: boolean; waitMs?: number; keep?: boolean } = {}) {
  const client = new ServiceBusClient(EMULATOR!);
  try {
    const receiver = client.createReceiver(queue, { ...(o.deadLetter ? { subQueueType: "deadLetter" as const } : {}), receiveMode: "peekLock", skipParsingBodyAsJson: true });
    const messages = await receiver.receiveMessages(10, { maxWaitTimeInMs: o.waitMs ?? 10_000 });
    for (const m of messages) await (o.keep ? receiver.abandonMessage(m) : receiver.completeMessage(m));
    await receiver.close();
    return messages;
  } finally {
    await client.close();
  }
}

emulator("the Azure Service Bus transport: commands against the emulator", () => {
  it("delivers a command to one worker of the endpoint, never fanned out as an event", async () => {
    const contract = nextCommand();
    const got: [number, string][] = [];
    const worker = (n: number) => async (ctx: MessageContext) => { await wait(50); got.push([n, ctx.payload.text]); };
    const workers = [1, 2, 3].map((n) => cmdBus("azapp1", contract, worker(n), { sender: false }));
    const sender = cmdBus("azproducer", contract);
    for (const m of [...workers, sender]) await m.start();
    try {
      for (let i = 0; i < 20; i++) await sender.send(contract, "azapp1", { text: String(i) }, { correlationId: "c-cmd" });
      await until(() => got.length >= 20);
      await wait(2000);
    } finally {
      for (const m of [sender, ...workers]) await m.stop();
    }
    expect(got.map(([, t]) => t).sort()).toEqual(Array.from({ length: 20 }, (_, i) => String(i)).sort());   // each command once: competing workers, no duplicates, none lost
    expect(new Set(got.map(([n]) => n)).size).toBeGreaterThan(1);
  }, 90_000);

  it("keeps identity and headers, is accepted before any worker runs, and handles a command written like the .NET adapter", async () => {
    const contract = nextCommand();
    const queue = `azapp1/${contract}._command`;
    const sender = cmdBus("azproducer", contract);
    await sender.start();
    let sentId: string;
    try {
      sentId = await sender.send(contract, "azapp1", { text: "wait for me" }, { correlationId: "c-7" });   // accepted: the broker holds it, nothing handles it yet
    } finally {
      await sender.stop();
    }
    const [raw] = await rawQueue(queue, { keep: true });
    const props = raw!.applicationProperties as Record<string, string>;
    expect(raw!.messageId).toBe(props["x-message-id"]);
    expect(raw!.messageId).toBe(sentId);
    expect(raw!.contentType).toBe("application/json");
    expect(raw!.correlationId).toBe("c-7");
    expect(props["x-message-kind"]).toBe("command");
    expect(props["x-endpoint"]).toBe("azapp1");
    expect(props["x-message-type"]).toBe(contract);
    expect(props["x-source"]).toBe("azproducer");

    const got: MessageContext[] = [];
    const worker = cmdBus("azapp1", contract, (ctx) => void got.push(ctx), { sender: false });
    await worker.start();
    const client = new ServiceBusClient(EMULATOR!);
    try {
      await until(() => got.length === 1);   // handled later, by a worker that started after the send
      const netId = randomUUID();
      const envelope = { ...JSON.parse((raw!.body as Buffer).toString("utf8")), messageId: netId, source: "dotnet-app", correlationId: "net-corr" };
      const headers = { ...props, "x-message-id": netId, "x-source": "dotnet-app", "x-correlation-id": "net-corr" };
      const raw2 = client.createSender(queue);
      await raw2.sendMessages({ body: Buffer.from(JSON.stringify(envelope)), contentType: "application/json", messageId: netId, correlationId: "net-corr", applicationProperties: headers });
      await raw2.close();
      await until(() => got.length === 2);
    } finally {
      await client.close();
      await worker.stop();
    }
    expect(got[0]!.messageId).toBe(sentId);
    expect(got[0]!.correlationId).toBe("c-7");
    expect(got[0]!.payload).toEqual({ text: "wait for me" });
    expect(got[1]!.source).toBe("dotnet-app");
    expect(got[1]!.correlationId).toBe("net-corr");
  }, 60_000);

  it("reports a command to a missing endpoint as unroutable, creates nothing, and never sends it as an event", async () => {
    const topic = nextTopic();   // an EVENT topic with this contract name exists, with a subscriber
    const seen: MessageContext[] = [];
    const listener = bus("azapp1", topic, (ctx) => void seen.push(ctx), { publish: false });
    const sender = cmdBus("azproducer", topic);
    await listener.start();
    await sender.start();
    try {
      const error = await sender.send(topic, "azapp1", { text: "x" }).catch((e) => e);   // but no command queue azapp1/<contract>._command
      expect(error).toBeInstanceOf(EndpointNotFoundError);
      expect(classifyPublishOutcome(error)).toBe("unroutable");
      expect(error.endpoint).toBe("azapp1");
      await expect(sender.send(topic, "typo-endpoint", { text: "x" })).rejects.toBeInstanceOf(EndpointNotFoundError);
      await wait(3000);
    } finally {
      await sender.stop();
      await listener.stop();
    }
    expect(seen).toEqual([]);   // the event subscribers never saw the command
  }, 60_000);

  it("fails the startup of a command handler whose queue is missing, naming the queue", async () => {
    const contract = "conf.nosuchcommand";
    const worker = cmdBus("azapp1", contract, () => {}, { sender: false });
    const error = await worker.start().then(() => undefined, (e) => e);
    expect(error).toBeInstanceOf(TransportResourceMissingError);
    expect(error.message).toContain(`azapp1/${contract}._command`);
    await worker.stop();
  }, 30_000);

  it("suppresses a duplicate command delivery with the inbox", async () => {
    const contract = nextCommand();
    const runs: string[] = [];
    const worker = cmdBus("azapp1", contract, (ctx) => void runs.push(ctx.payload.text), { sender: false, inbox: true });
    const sender = cmdBus("azproducer", contract);
    await worker.start();
    await sender.start();
    try {
      // The same message id arrives twice (a publisher retry after an unknown outcome, or a redelivery): the broker delivers both, the handler runs once.
      const prepared = sender.prepareCommand(contract, "azapp1", { text: "once" });
      await sender.messageTransport.publish(prepared);
      await sender.messageTransport.publish(prepared);
      await until(() => runs.length >= 1);
      await wait(3000);
    } finally {
      await sender.stop();
      await worker.stop();
    }
    expect(runs).toEqual(["once"]);
  }, 60_000);

  it("retries a failing command on its queue, then dead-letters it with the fault reason", async () => {
    const contract = nextCommand();
    const attempts: string[] = [];
    const worker = cmdBus("azapp1", contract, (ctx) => { attempts.push(ctx.headers["x-retry-count"] ?? "0"); throw new Error("always"); }, { sender: false, attempts: 3 });
    const sender = cmdBus("azproducer", contract);
    await worker.start();
    await sender.start();
    try {
      await sender.send(contract, "azapp1", { text: "x" });
      await until(() => attempts.length === 3);
      await wait(2000);
    } finally {
      await sender.stop();
      await worker.stop();
    }
    expect(attempts).toEqual(["0", "1", "2"]);
    const parked = await rawQueue(`azapp1/${contract}._command`, { deadLetter: true });
    expect(parked.map((m) => m.deadLetterReason)).toEqual(["fault"]);
    expect((parked[0]!.applicationProperties as Record<string, string>)["x-error-consumer"]).toBe("azapp1");
  }, 90_000);
});

// -- request / response (docs/request-response-cloud-design.md) -------------------------------------------------------
// azapp2 asks, azapp1 answers: the emulator has the session-enabled queues azapp1._reply and azapp2._reply, and the command queues azapp1/conf.cmd4..7._command left by the command tests.
function reqBus(app: string, contract: string, o: { ask?: boolean; answer?: (ctx: MessageContext) => unknown } = {}): Messaging {
  const m = new Messaging({
    applicationName: app, transport: new AzureServiceBusTransport(app, options()), retryInitialDelayMs: 0, retryJitter: false, maxConsumerAttempts: 1, shutdownTimeoutMs: 5000,
    logger: process.env.TS_DEBUG ? console : undefined,
  } as any);
  if (o.ask) m.requests(`${contract}:1.0`, `${contract}.answer:1.0`, { validate: false });
  if (o.answer) m.responds(`${contract}:1.0`, `${contract}.answer:1.0`, o.answer as any, { validate: false });
  return m;
}

const textHeaders = (p: Record<string, unknown>) => Object.fromEntries(Object.entries(p).map(([k, v]) => [k, String(v)]));

/** What the .NET transport writes for a request or a response: the envelope as the body and every header as an application property. */
function rawWire(messageId: string, kind: string, extra: Record<string, string>, payload: unknown, name: string) {
  const envelope = { messageId, messageType: name, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "dotnet-app", correlationId: "net-corr", payload, ...(extra["x-in-reply-to"] ? { causationId: extra["x-in-reply-to"] } : {}) };
  const headers = { "x-message-id": messageId, "x-message-type": name, "x-contract-version": "1.0", "x-messaging-protocol-version": "1", "x-source": "dotnet-app", "x-correlation-id": "net-corr", "x-message-kind": kind, ...extra };
  return { body: Buffer.from(JSON.stringify(envelope)), headers };
}

async function rawReplySession(sessionId: string, waitMs = 10_000) {
  const client = new ServiceBusClient(EMULATOR!);
  try {
    const receiver = await client.acceptSession("azapp2._reply", sessionId, { receiveMode: "peekLock", maxAutoLockRenewalDurationInMs: 0, skipParsingBodyAsJson: true } as any);
    const messages = await receiver.receiveMessages(10, { maxWaitTimeInMs: waitMs });
    for (const m of messages) await receiver.completeMessage(m);
    await receiver.close();
    return messages;
  } finally {
    await client.close();
  }
}

emulator("the Azure Service Bus transport: request/response against the emulator", () => {
  it("answers a request, rejects on purpose, keeps replies to the asking process, and a stopped caller is not an error", async () => {
    const contract = nextCommand();
    const seen: MessageContext[] = [];
    const answer = async (ctx: MessageContext) => {
      seen.push(ctx);
      if (ctx.payload.reject) throw new RequestFailure("not-allowed", "nope");
      return { doubled: ctx.payload.n * 2 };
    };
    let responder = reqBus("azapp1", contract, { answer });
    const asker = reqBus("azapp2", contract, { ask: true }), twin = reqBus("azapp2", contract, { ask: true });
    for (const m of [responder, asker, twin]) await m.start();
    try {
      expect(await asker.request(contract, "azapp1", { n: 21 }, { correlationId: "c-ask", timeoutMs: 15_000 })).toEqual({ doubled: 42 });
      const h = seen[0]!.headers;
      expect(h["x-message-kind"]).toBe("request");
      expect(h["x-endpoint"]).toBe("azapp1");
      expect(h["x-expires-at"]).toMatch(/Z$/);
      expect(seen[0]!.correlationId).toBe("c-ask");
      expect(h["x-reply-to"]).toMatch(/^azapp2\._reply\./);
      const addresses = [(asker as any).transport.replyAddress, (twin as any).transport.replyAddress];
      expect(h["x-reply-to"]).toBe(addresses[0]);
      expect(addresses[0]).not.toBe(addresses[1]);
      await expect(asker.request(contract, "azapp1", { n: 1, reject: true }, { timeoutMs: 15_000 })).rejects.toMatchObject({ code: "not-allowed" });
      expect(seen.length).toBe(2);   // a deliberate rejection is not retried
      const ns = [...Array(5).keys()].map((i) => i + 1);
      const both = await Promise.all([...ns.map((n) => asker.request(contract, "azapp1", { n }, { timeoutMs: 20_000 })), ...ns.map((n) => twin.request(contract, "azapp1", { n: n + 10 }, { timeoutMs: 20_000 }))]);
      expect(both).toEqual([...ns.map((n) => ({ doubled: n * 2 })), ...ns.map((n) => ({ doubled: (n + 10) * 2 }))]);
      // The caller stops while the responder is still working: the answer is left in a session nobody holds and expires; the responder is not harmed.
      let release!: () => void;
      const gate = new Promise<void>((r) => { release = r; });
      await responder.stop();
      responder = reqBus("azapp1", contract, { answer: async () => { await gate; return { doubled: 0 }; } });
      await responder.start();
      const goneSession = (twin as any).transport.replyAddress.split(".").pop() as string;
      const ac = new AbortController();
      const pending = twin.request(contract, "azapp1", { n: 1 }, { timeoutMs: 30_000, signal: ac.signal }).catch(() => undefined);
      await wait(1000);
      ac.abort();
      await pending;
      await twin.stop();
      release();
      await wait(2000);
      expect(responder.isReady).toBe(true);
      const orphan = await rawReplySession(goneSession, 3000);
      expect(orphan.length).toBe(1);
      expect(orphan[0]!.applicationProperties!["x-message-kind"]).toBe("response");
    } finally {
      for (const m of [responder, asker, twin]) await m.stop().catch(() => {});
    }
  }, 120_000);

  it("releases a request that times out, drops its late answer, reports a missing endpoint and stays usable", async () => {
    const contract = nextCommand();
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    let slow = true;
    const responder = reqBus("azapp1", contract, { answer: async () => { if (slow) await gate; return { doubled: 0 }; } });
    const asker = reqBus("azapp2", contract, { ask: true });
    await responder.start();
    await asker.start();
    try {
      await expect(asker.request(contract, "azapp1", { n: 1 }, { timeoutMs: 1000 })).rejects.toBeInstanceOf(RequestTimeoutError);
      expect((asker as any).pending.size).toBe(0);
      slow = false;
      release();
      await wait(2000);   // the late answer arrives and is dropped
      expect((asker as any).pending.size).toBe(0);
      await expect(asker.request(contract, "nobody", { n: 1 }, { timeoutMs: 5000 })).rejects.toBeInstanceOf(EndpointNotFoundError);
      expect(await asker.request(contract, "azapp1", { n: 1 }, { timeoutMs: 15_000 })).toEqual({ doubled: 0 });   // still usable
    } finally {
      release();
      for (const m of [asker, responder]) await m.stop().catch(() => {});
    }
  }, 90_000);

  it("works across SDKs: a .NET-style requester gets a TypeScript answer and a TypeScript requester gets a .NET-style answer", async () => {
    const contract = nextCommand();
    const queue = commandQueueFor("azapp1", contract);
    const client = new ServiceBusClient(EMULATOR!);
    try {
      // A request written the way the .NET requester writes one, answered by TypeScript.
      const responder = reqBus("azapp1", contract, { answer: (ctx) => ({ doubled: ctx.payload.n * 2 }) });
      await responder.start();
      const session = randomUUID().replaceAll("-", ""), requestId = randomUUID();
      try {
        const expires = new Date(Date.now() + 60_000).toISOString();
        const { body, headers } = rawWire(requestId, "request", { "x-endpoint": "azapp1", "x-reply-to": `azapp2._reply.${session}`, "x-expires-at": expires }, { n: 21 }, contract);
        const sender = client.createSender(queue);
        await sender.sendMessages({ body, contentType: "application/json", messageId: requestId, correlationId: "net-corr", applicationProperties: headers, timeToLive: 60_000 });
        await sender.close();
        const [reply] = await rawReplySession(session);
        const props = textHeaders(reply!.applicationProperties ?? {});
        expect(props["x-message-kind"]).toBe("response");
        expect(props["x-in-reply-to"]).toBe(requestId);
        expect(props["x-reply-status"]).toBe("ok");
        expect(props["x-message-type"]).toBe(`${contract}.answer`);
        expect(reply!.sessionId).toBe(session);
        expect(reply!.contentType).toBe("application/json");
        expect(reply!.messageId).toBe(props["x-message-id"]);
        const envelope = JSON.parse(Buffer.from(reply!.body as Buffer).toString());
        expect(envelope.payload).toEqual({ doubled: 42 });
        expect(envelope.causationId).toBe(requestId);
        expect(envelope.correlationId).toBe("net-corr");
      } finally {
        await responder.stop();
      }

      // A request written by TypeScript, answered the way the .NET responder answers: the reply is a message in the caller's session.
      const asker = reqBus("azapp2", contract, { ask: true });
      await asker.start();
      try {
        const task = asker.request(contract, "azapp1", { n: 4 }, { timeoutMs: 30_000 });
        const receiver = client.createReceiver(queue, { receiveMode: "peekLock", skipParsingBodyAsJson: true });
        const [raw] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 15_000 });
        await receiver.completeMessage(raw!);
        await receiver.close();
        const props = textHeaders(raw!.applicationProperties ?? {});
        expect(props["x-message-kind"]).toBe("request");
        expect(props["x-endpoint"]).toBe("azapp1");
        expect(props["x-reply-to"]).toMatch(/^azapp2\._reply\./);
        expect(props["x-expires-at"]).toMatch(/Z$/);
        expect(raw!.messageId).toBe(props["x-message-id"]);
        expect(raw!.timeToLive).toBeLessThanOrEqual(30_000);
        const replyId = randomUUID();
        const { body, headers } = rawWire(replyId, "response", { "x-in-reply-to": props["x-message-id"]!, "x-reply-status": "ok" }, { doubled: 8 }, `${contract}.answer`);
        const sender = client.createSender("azapp2._reply");
        await sender.sendMessages({ body, contentType: "application/json", messageId: replyId, sessionId: props["x-reply-to"]!.split(".").pop(), applicationProperties: headers, timeToLive: 60_000 });
        await sender.close();
        expect(await task).toEqual({ doubled: 8 });
      } finally {
        await asker.stop();
      }
    } finally {
      await client.close();
    }
  }, 90_000);
});

real("the Azure Service Bus transport against a real namespace (gated; docs/live-cloud.md)", () => {
  // Contract names start "smoke." and application names "smoke-" so the workflow's sweep removes anything a failed run leaves; each test also deletes its entities in `finally`.
  const names = () => {
    const run = randomUUID().replaceAll("-", "").slice(0, 8);
    return { run, contract: `smoke.${[...run].map((c) => String.fromCharCode(97 + Number.parseInt(c, 16))).join("")}`, app: (n: string) => `smoke-${run}-${n}` };
  };
  const opts = { connectionString: REAL!, provisioningMode: TransportProvisioningMode.CreateIfMissing, useManagementApi: true } as AzureServiceBusOptions;

  it("create-if-missing builds the topic and the subscription with the target rule, events flow, and a second start alters nothing", async () => {
    const { contract: topic, app: name } = names();
    const app = name("a");
    const got: string[] = [];
    const consumer = new Messaging({ applicationName: app, transport: new AzureServiceBusTransport(app, opts) });
    consumer.consumes(`${topic}:1.0`, (ctx) => void got.push(ctx.payload.text), { validate: false });
    const producer = new Messaging({ applicationName: name("p"), transport: new AzureServiceBusTransport(name("p"), opts) });
    producer.publishes(`${topic}:1.0`, { validate: false });
    const admin = new ServiceBusAdministrationClient(REAL!);
    try {
      await consumer.start();
      await producer.start();
      await producer.publish(topic, { text: "real" });
      await until(() => got[0] === "real", 60_000);
      const rules: string[] = [];
      for await (const r of admin.listRules(topic, app)) rules.push(r.name);
      expect(rules).toEqual(["polytransit-target"]);   // the default match-everything rule was replaced
      await producer.stop();
      await consumer.stop();
      await consumer.start();                          // a second start finds everything and alters nothing
    } finally {
      await producer.stop().catch(() => {});
      await consumer.stop().catch(() => {});
      await admin.deleteTopic(topic).catch(() => {});
    }
  }, 180_000);

  it("create-if-missing builds the command queue of the receiving endpoint; a sender never creates one", async () => {
    const { contract, app: name } = names();
    const app = name("w");
    const got: string[] = [];
    const worker = new Messaging({ applicationName: app, transport: new AzureServiceBusTransport(app, opts) });
    worker.handles(`${contract}:1.0`, (ctx) => void got.push(ctx.payload.text), { validate: false });
    const sender = new Messaging({ applicationName: name("s"), transport: new AzureServiceBusTransport(name("s"), opts) });
    sender.sends(`${contract}:1.0`, { validate: false });
    const admin = new ServiceBusAdministrationClient(REAL!);
    try {
      await sender.start();
      await expect(sender.send(contract, app, { text: "too early" })).rejects.toBeInstanceOf(EndpointNotFoundError);   // not created by the sender
      await worker.start();                                                                                            // the receiving application creates it
      const t0 = Date.now();
      for (;;) {   // a real namespace needs a moment before a just-created queue is found by a sender
        try { await sender.send(contract, app, { text: "real-command" }); break; } catch (ex) {
          if (!(ex instanceof EndpointNotFoundError) || Date.now() - t0 > 60_000) throw ex;
          await new Promise((r) => setTimeout(r, 1000));
        }
      }
      console.log(`command accepted ${((Date.now() - t0) / 1000).toFixed(1)}s after the receiver started`);
      await until(() => got[0] === "real-command", 60_000);
    } finally {
      await sender.stop().catch(() => {});
      await worker.stop().catch(() => {});
      await admin.deleteQueue(`${app}/${contract}._command`).catch(() => {});
    }
  }, 180_000);

  it("a command whose handler always faults is dead-lettered with its original message id", async () => {
    const { contract, app: name } = names();
    const app = name("w"), queue = `${app}/${contract}._command`, ids: string[] = [];
    const worker = new Messaging({ applicationName: app, transport: new AzureServiceBusTransport(app, opts), maxConsumerAttempts: 1, retryInitialDelayMs: 0, retryJitter: false } as any);
    worker.handles(`${contract}:1.0`, (ctx) => { ids.push(ctx.messageId); throw new Error("always"); }, { validate: false });
    const sender = new Messaging({ applicationName: name("s"), transport: new AzureServiceBusTransport(name("s"), opts) });
    sender.sends(`${contract}:1.0`, { validate: false });
    const admin = new ServiceBusAdministrationClient(REAL!);
    const client = new ServiceBusClient(REAL!);
    try {
      await worker.start();
      await sender.start();
      await sender.send(contract, app, { text: "poison" });
      await until(() => ids.length >= 1, 60_000);
      const receiver = client.createReceiver(queue, { subQueueType: "deadLetter", receiveMode: "peekLock", skipParsingBodyAsJson: true });
      try {
        const parked = await receiver.receiveMessages(1, { maxWaitTimeInMs: 60_000 });
        expect(parked).toHaveLength(1);
        expect(parked[0]!.deadLetterReason).toBe("fault");
        expect(parked[0]!.messageId).toBe(ids[0]);
        expect((parked[0]!.applicationProperties as Record<string, string>)["x-message-id"]).toBe(ids[0]);
        await receiver.completeMessage(parked[0]!);
      } finally { await receiver.close(); }
    } finally {
      await sender.stop().catch(() => {});
      await worker.stop().catch(() => {});
      await client.close().catch(() => {});
      await admin.deleteQueue(queue).catch(() => {});
    }
  }, 180_000);
});
