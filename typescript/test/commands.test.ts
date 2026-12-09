// PT-301: point-to-point commands to a named endpoint (docs/commands.md). Vectors need no broker; the live tests need the Compose stack.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import amqp from "amqplib";
import { describe, expect, it } from "vitest";
import { EndpointNotFoundError, Messaging, UnroutableMessageError } from "../src/index.js";
import * as topology from "../src/topology.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const cases: { name: string; endpoint: string; contract: string; valid: boolean; queue?: string }[] =
  JSON.parse(readFileSync(join(root, "conformance", "commands", "addressing.json"), "utf8")).cases;

describe("conformance: command addressing", () => {
  it.each(cases)("$name", (c) => {
    expect(topology.validEndpoint(c.endpoint)).toBe(c.valid);
    if (c.queue) expect(topology.commandQueueName(c.endpoint, c.contract)).toBe(c.queue);
  });
  it("rejects a non-string", () => expect(topology.validEndpoint(undefined)).toBe(false));
});

describe("declaration", () => {
  const make = (name = "app") => new Messaging({ applicationName: name, registryUrl: "http://x", amqpUrl: "amqp://x" });

  it("a contract is a command handler or an event consumer, not both", () => {
    const a = make();
    a.consumes("a.b:1.0", async () => {});
    expect(() => a.handles("a.b:1.0", async () => {})).toThrow(/event/);
    const b = make();
    b.handles("a.b:1.0", async () => {});
    expect(() => b.consumes("a.b:1.0", async () => {})).toThrow(/command/);
  });

  it("handling commands needs a valid application name", () => {
    expect(() => make("not valid").handles("a.b:1.0", async () => {})).toThrow(/endpoint name/);
  });

  it("send refuses a bad endpoint before anything else", async () => {
    await expect(make().send("a.b", "bad endpoint", {})).rejects.toThrow(/endpoint name/);
  });
});

const amqpUrl = process.env.POLYTRANSIT_AMQP_URL;
const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL;
const SCHEMA = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", additionalProperties: false, required: ["id"], properties: { id: { type: "string", format: "uuid" } } };

describe.skipIf(!(amqpUrl && registryUrl))("live", () => {
  const contract = async () => {
    const name = "tests.cmd-" + randomUUID().replaceAll("-", "").slice(0, 10);
    const r = await fetch(`${registryUrl}/contracts`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ name, version: "1.0", schemaType: "json-schema", schemaVersion: "2020-12", schema: SCHEMA }),
    });
    expect([200, 201]).toContain(r.status);
    return name;
  };
  const app = (prefix: string) => `${prefix}-${randomUUID().slice(0, 8)}`;
  const messaging = (name: string, extra = {}) => new Messaging({ applicationName: name, registryUrl: registryUrl!, amqpUrl: amqpUrl!, ...extra });
  const until = async (f: () => boolean, ms = 15_000) => {
    for (const end = Date.now() + ms; Date.now() < end; await new Promise((r) => setTimeout(r, 50))) if (f()) return true;
    return false;
  };

  it("a command goes to one worker and not to event subscribers", async () => {
    const name = await contract(), endpoint = app("billing");
    const got: Record<string, { id: string; correlation: string | null; source: string }[]> = { w1: [], w2: [] };
    const events: string[] = [];
    const worker = (key: "w1" | "w2") => async (ctx: { messageId: string; correlationId: string | null; source: string }) =>
      void got[key]!.push({ id: ctx.messageId, correlation: ctx.correlationId, source: ctx.source });
    const w1 = messaging(endpoint), w2 = messaging(endpoint); // two workers of one endpoint
    w1.handles(`${name}:1.0`, worker("w1"));
    w2.handles(`${name}:1.0`, worker("w2"));
    const watcher = messaging(app("watcher")); // subscribes to the same contract as an event
    watcher.consumes(`${name}:1.0`, async (ctx) => void events.push(ctx.messageId));
    const senderName = app("sender"), sender = messaging(senderName);
    sender.sends(`${name}:1.0`);
    const all = [w1, w2, watcher, sender];
    try {
      for (const m of all) await m.start();
      const ids: string[] = [];
      for (let i = 0; i < 10; i++) ids.push(await sender.send(name, endpoint, { id: randomUUID() }, { correlationId: "order-42" }));
      expect(await until(() => got.w1!.length + got.w2!.length >= 10)).toBe(true);
      await new Promise((r) => setTimeout(r, 500)); // nothing more arrives: no duplicates, nothing for the event subscriber
      const handled = [...got.w1!, ...got.w2!];
      expect(handled.map((h) => h.id).sort()).toEqual([...ids].sort()); // every command exactly once across the two workers
      expect(new Set(handled.map((h) => h.correlation))).toEqual(new Set(["order-42"]));
      expect(new Set(handled.map((h) => h.source))).toEqual(new Set([senderName]));
      expect(events).toEqual([]); // separate subscribers are independent
    } finally {
      for (const m of all) await m.stop();
    }
  });

  it("a command to a missing endpoint is always an error", async () => {
    const name = await contract();
    const sender = messaging(app("sender")); // failOnUnroutable is off, and still:
    sender.sends(`${name}:1.0`);
    await sender.start();
    try {
      const err = await sender.send(name, "nobody-" + randomUUID().slice(0, 8), { id: randomUUID() }).catch((e) => e);
      expect(err).toBeInstanceOf(EndpointNotFoundError);
      expect(err).toBeInstanceOf(UnroutableMessageError);
      expect(err.message).toContain("does not exist");
    } finally {
      await sender.stop();
    }
  });

  it("command headers and the wire envelope", async () => {
    const name = await contract(), other = app("raw");
    const conn = await amqp.connect(amqpUrl!);
    const ch = await conn.createChannel();
    await ch.assertQueue(`${other}.${name}._command`, { durable: true });
    const sender = messaging(app("sender"));
    sender.sends(`${name}:1.0`);
    try {
      await sender.start();
      const id = await sender.send(name, other, { id: randomUUID() });
      let m: amqp.GetMessage | false = false;
      for (let i = 0; i < 100 && !m; i++) { m = await ch.get(`${other}.${name}._command`, { noAck: true }); if (!m) await new Promise((r) => setTimeout(r, 100)); }
      expect(m).toBeTruthy();
      const msg = m as amqp.GetMessage;
      expect(msg.properties.headers).toMatchObject({ "x-message-kind": "command", "x-endpoint": other, "x-message-id": id });
      expect(msg.properties.deliveryMode).toBe(2);
      expect(JSON.parse(msg.content.toString())).toMatchObject({ messageType: name });
    } finally {
      await sender.stop();
      await conn.close();
    }
  });
});
