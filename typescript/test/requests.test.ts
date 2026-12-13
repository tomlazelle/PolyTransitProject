// PT-302: request/response (docs/request-response.md). Vectors need no broker; the live tests need the Compose stack.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import amqp from "amqplib";
import { describe, expect, it } from "vitest";
import {
  ContractValidationError, EndpointNotFoundError, Messaging, RequestFailedError, RequestFailure, RequestTimeoutError,
} from "../src/index.js";
import * as topology from "../src/topology.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const vectors: {
  reply_queue: { application: string; id: string; queue: string }[];
  accept: { name: string; address: string; accept: boolean }[];
} = JSON.parse(readFileSync(join(root, "conformance", "requests", "reply-address.json"), "utf8"));

describe("conformance: reply addresses", () => {
  it.each(vectors.reply_queue)("reply queue $application", (c) => expect(topology.replyQueueName(c.application, c.id)).toBe(c.queue));
  it.each(vectors.accept)("accept: $name", (c) => expect(topology.validReplyAddress(c.address)).toBe(c.accept));
  it("rejects a non-string", () => expect(topology.validReplyAddress(undefined)).toBe(false));
});

const failureText: { name: string; length: number; unit: string; valid: boolean }[] =
  JSON.parse(readFileSync(join(root, "conformance", "requests", "failure-message.json"), "utf8")).cases;

describe("conformance: failure message length (code points)", () => {
  it.each(failureText)("$name", (c) => {
    const make = () => new RequestFailure("some-code", c.unit.repeat(c.length));
    if (c.valid) expect(make).not.toThrow();
    else expect(make).toThrow();
  });
});

describe("failure codes", () => {
  it.each(["handler-failed", "invalid-request", "Bad", "1x", "", "a".repeat(65), "has space"])("'%s' is unusable", (code) => {
    expect(() => new RequestFailure(code)).toThrow();
  });
  it("keeps code and message", () => {
    const f = new RequestFailure("order-not-found", "no such order");
    expect([f.code, f.reason]).toEqual(["order-not-found", "no such order"]);
    expect(new RequestFailure("nope").reason).toBe("nope");
  });
});

describe("declaration", () => {
  const make = (name = "app") => new Messaging({ applicationName: name, registryUrl: "http://x", amqpUrl: "amqp://x" });

  it("a request and its response are different contracts", () => {
    expect(() => make().requests("a.b:1.0", "a.b:1.0")).toThrow(/different/);
    expect(() => make().responds("a.b:1.0", "a.b:1.0", () => ({}))).toThrow(/different/);
  });

  it("a request handler is a command handler, so not an event consumer", () => {
    const m = make();
    m.consumes("a.req:1.0", async () => {});
    expect(() => m.responds("a.req:1.0", "a.resp:1.0", () => ({}))).toThrow(/event/);
  });

  it("request validates before sending", async () => {
    const m = make();
    m.requests("a.req:1.0", "a.resp:1.0");
    await expect(m.request("a.req", "bad endpoint", {})).rejects.toThrow(/endpoint name/);
    await expect(m.request("a.req", "ok", {}, { timeoutMs: 0 })).rejects.toThrow(/timeoutMs/);
    await expect(m.request("other", "ok", {})).rejects.toThrow(/not declared/);
  });
});

const amqpUrl = process.env.POLYTRANSIT_AMQP_URL;
const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL;
const REQ_SCHEMA = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", additionalProperties: false, required: ["n"], properties: { n: { type: "integer" } } };
const RESP_SCHEMA = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", additionalProperties: false, required: ["doubled"], properties: { doubled: { type: "integer" } } };

describe.skipIf(!(amqpUrl && registryUrl))("live", () => {
  const register = async (prefix: string, schema: object) => {
    const name = `tests.${prefix}-` + randomUUID().replaceAll("-", "").slice(0, 10);
    const r = await fetch(`${registryUrl}/contracts`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ name, version: "1.0", schemaType: "json-schema", schemaVersion: "2020-12", schema }),
    });
    expect([200, 201]).toContain(r.status);
    return name;
  };
  const pair = async () => ({ req: await register("req", REQ_SCHEMA), resp: await register("resp", RESP_SCHEMA) });
  const app = (prefix: string) => `${prefix}-${randomUUID().slice(0, 8)}`;
  const messaging = (name: string, extra = {}) => new Messaging({ applicationName: name, registryUrl: registryUrl!, amqpUrl: amqpUrl!, ...extra });
  const pendingOf = (m: Messaging) => (m as unknown as { pending: Map<string, unknown> }).pending;
  const replyQueueOf = (m: Messaging) => (m.messageTransport as unknown as { replyAddress: string }).replyAddress;
  const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

  it("a request gets its typed response", async () => {
    const { req, resp } = await pair();
    const server = app("server"), s = messaging(server), caller = messaging(app("caller"));
    const seen: { headers?: Record<string, string>; correlation?: string | null } = {};
    s.responds(`${req}:1.0`, `${resp}:1.0`, (ctx) => {
      seen.headers = ctx.headers;
      seen.correlation = ctx.correlationId;
      return { doubled: ctx.payload.n * 2 };
    });
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    try {
      await s.start();
      await caller.start();
      expect(await caller.request(req, server, { n: 21 }, { correlationId: "order-42" })).toEqual({ doubled: 42 });
    } finally {
      await caller.stop();
      await s.stop();
    }
    const h = seen.headers!;
    expect(h["x-message-kind"]).toBe("request");
    expect(h["x-endpoint"]).toBe(server);
    expect(topology.validReplyAddress(h["x-reply-to"])).toBe(true);
    expect(h["x-expires-at"]).toMatch(/Z$/);
    expect(seen.correlation).toBe("order-42");
  });

  it("a deliberate rejection is a failed response and is not retried", async () => {
    const { req, resp } = await pair();
    const server = app("server"), s = messaging(server), caller = messaging(app("caller"));
    let calls = 0;
    s.responds(`${req}:1.0`, `${resp}:1.0`, () => { calls++; throw new RequestFailure("order-not-found", "no order 7"); });
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    try {
      await s.start();
      await caller.start();
      const err = await caller.request(req, server, { n: 7 }).catch((e) => e);
      expect(err).toBeInstanceOf(RequestFailedError);
      expect([err.code, err.reason]).toEqual(["order-not-found", "no order 7"]);
      await sleep(1000);
    } finally {
      await caller.stop();
      await s.stop();
    }
    expect(calls).toBe(1);
  });

  it("a handler that always fails ends in handler-failed without leaking the exception", async () => {
    const { req, resp } = await pair();
    const server = app("server"), s = messaging(server, { maxConsumerAttempts: 2, retryInitialDelayMs: 0 }), caller = messaging(app("caller"));
    s.responds(`${req}:1.0`, `${resp}:1.0`, () => { throw new Error("secret internal detail"); });
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    try {
      await s.start();
      await caller.start();
      const err = await caller.request(req, server, { n: 1 }, { timeoutMs: 20_000 }).catch((e) => e);
      expect(err).toBeInstanceOf(RequestFailedError);
      expect(err.code).toBe("handler-failed");
      expect(String(err.message)).not.toContain("secret");
    } finally {
      await caller.stop();
      await s.stop();
    }
  });

  it("a handler answering outside the response contract has failed", async () => {
    const { req, resp } = await pair();
    const server = app("server"), s = messaging(server, { maxConsumerAttempts: 1, retryInitialDelayMs: 0 }), caller = messaging(app("caller"));
    s.responds(`${req}:1.0`, `${resp}:1.0`, () => ({ doubled: "not a number" }));
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    try {
      await s.start();
      await caller.start();
      const err = await caller.request(req, server, { n: 1 }, { timeoutMs: 20_000 }).catch((e) => e);
      expect(err).toBeInstanceOf(RequestFailedError);
      expect(err.code).toBe("handler-failed");
    } finally {
      await caller.stop();
      await s.stop();
    }
  });

  it("an invalid request payload never leaves the caller", async () => {
    const { req, resp } = await pair();
    const caller = messaging(app("caller"));
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    try {
      await caller.start();
      await expect(caller.request(req, "anywhere", { n: "x" })).rejects.toBeInstanceOf(ContractValidationError);
      expect(pendingOf(caller).size).toBe(0);
    } finally {
      await caller.stop();
    }
  });

  it("a timeout releases the pending entry and a late response is dropped", async () => {
    const { req, resp } = await pair();
    const server = app("server"), s = messaging(server), caller = messaging(app("caller"));
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let done = 0;
    s.responds(`${req}:1.0`, `${resp}:1.0`, async () => { await gate; done++; return { doubled: 0 }; });
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    try {
      await s.start();
      await caller.start();
      await expect(caller.request(req, server, { n: 1 }, { timeoutMs: 1000 })).rejects.toBeInstanceOf(RequestTimeoutError);
      expect(pendingOf(caller).size).toBe(0);
      release();
      await sleep(1500); // the late response arrives and is dropped
      expect(done).toBe(1);
      expect(pendingOf(caller).size).toBe(0);
    } finally {
      release();
      await caller.stop();
      await s.stop();
    }
  });

  it("aborting a request releases the pending entry", async () => {
    const { req, resp } = await pair();
    const server = app("server"), s = messaging(server, { shutdownTimeoutMs: 500 }), caller = messaging(app("caller"));
    s.responds(`${req}:1.0`, `${resp}:1.0`, () => sleep(30_000).then(() => ({ doubled: 0 })));
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    try {
      await s.start();
      await caller.start();
      const ac = new AbortController();
      const p = caller.request(req, server, { n: 1 }, { timeoutMs: 60_000, signal: ac.signal }).catch((e) => e);
      await sleep(1000);
      expect(pendingOf(caller).size).toBe(1);
      ac.abort();
      expect(await p).toBeInstanceOf(DOMException);
      expect(pendingOf(caller).size).toBe(0);
    } finally {
      await caller.stop();
      await s.stop();
    }
  });

  it("a missing endpoint is endpoint-not-found and leaves nothing pending", async () => {
    const { req, resp } = await pair();
    const caller = messaging(app("caller"));
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    try {
      await caller.start();
      await expect(caller.request(req, app("nobody"), { n: 1 })).rejects.toBeInstanceOf(EndpointNotFoundError);
      expect(pendingOf(caller).size).toBe(0);
    } finally {
      await caller.stop();
    }
  });

  it("many outstanding requests each get their own answer", async () => {
    const { req, resp } = await pair();
    const server = app("server"), s1 = messaging(server), s2 = messaging(server), caller = messaging(app("caller"));
    for (const s of [s1, s2])
      s.responds(`${req}:1.0`, `${resp}:1.0`, async (ctx) => { await sleep(50 * (ctx.payload.n % 5)); return { doubled: ctx.payload.n * 2 }; });
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    try {
      for (const m of [s1, s2, caller]) await m.start();
      const results = await Promise.all(Array.from({ length: 40 }, (_, n) => caller.request(req, server, { n })));
      expect(pendingOf(caller).size).toBe(0);
      expect(results.map((r) => r.doubled)).toEqual(Array.from({ length: 40 }, (_, n) => n * 2));
    } finally {
      for (const m of [caller, s1, s2]) await m.stop();
    }
  });

  it("orphan and duplicate responses are dropped without effect", async () => {
    const { req, resp } = await pair();
    const caller = messaging(app("caller"));
    caller.requests(`${req}:1.0`, `${resp}:1.0`);
    const conn = await amqp.connect(amqpUrl!);
    try {
      await caller.start();
      const ch = await conn.createChannel();
      const body = Buffer.from(JSON.stringify({ messageId: randomUUID(), messageType: resp, payload: { doubled: 1 } }));
      for (const headers of [{ "x-in-reply-to": randomUUID(), "x-reply-status": "ok" }, { "x-reply-status": "ok" }, {}])
        ch.sendToQueue(replyQueueOf(caller), body, { headers, mandatory: true });
      await sleep(500);
      expect(pendingOf(caller).size).toBe(0);
      expect(caller.isReady).toBe(true);
    } finally {
      await conn.close();
      await caller.stop();
    }
  });

  it("a responder refuses to reply anywhere but a reply queue", async () => {
    const { req, resp } = await pair();
    const server = app("server"), s = messaging(server, { maxConsumerAttempts: 1, retryInitialDelayMs: 0 });
    let called = 0;
    s.responds(`${req}:1.0`, `${resp}:1.0`, () => { called++; return { doubled: 0 }; });
    const conn = await amqp.connect(amqpUrl!);
    try {
      await s.start();
      const ch = await conn.createChannel();
      const victim = (await ch.assertQueue(app("victim"), { durable: false, exclusive: true })).queue;
      const messageId = randomUUID();
      const env = { messageId, messageType: req, contractVersion: "1.0", timestamp: "2026-01-01T00:00:00.000Z", source: "x", payload: { n: 1 } };
      const headers = {
        "x-message-id": messageId, "x-message-type": req, "x-contract-version": "1.0", "x-messaging-protocol-version": "1",
        "x-source": "x", "x-message-kind": "request", "x-reply-to": victim,
      };
      ch.sendToQueue(topology.commandQueueName(server, req), Buffer.from(JSON.stringify(env)), { headers });
      await sleep(1500);
      expect(called).toBe(0);
      expect(await ch.get(victim, { noAck: true })).toBe(false);
    } finally {
      await conn.close();
      await s.stop();
    }
  });
});
