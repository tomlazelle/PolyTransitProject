// Contract-change notifications: the shared conformance vectors, plus a live check against the Compose stack.
import { readFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import { Messaging } from "../src/client.js";
import { NotificationDeduper, parseNotification } from "../src/notifications.js";

const dir = new URL("../../conformance/notifications/", import.meta.url);
const parse = JSON.parse(readFileSync(new URL("parse.json", dir), "utf8")).cases as any[];
const sequence = JSON.parse(readFileSync(new URL("sequence.json", dir), "utf8")).cases as any[];

describe("parse", () => {
  it.each(parse.map((c) => [c.name, c]))("%s", (_name, c) => {
    const body = c.bodyText !== undefined ? c.bodyText : JSON.stringify(c.body);
    const r = parseNotification(body);
    expect(r.result).toBe(c.expect.result);
    if (c.expect.event && r.result === "event") {
      const { eventId, name, version, hash } = r.event;
      expect({ eventId, name, version, hash }).toEqual(c.expect.event);
    }
    if (c.expect.reasonContains) expect(r.result === "invalid" ? r.error.toLowerCase() : "").toContain(c.expect.reasonContains.toLowerCase());
  });
});

describe("sequence", () => {
  it.each(sequence.map((c) => [c.name, c]))("%s", (_name, c) => {
    const deduper = new NotificationDeduper(c.capacity);
    const delivered = c.deliveries.map((d: any) => d.eventId).filter((id: string) => deduper.tryAdd(id));
    expect(delivered).toEqual(c.delivered);
  });
});

describe("messaging", () => {
  it("drops duplicates, malformed bodies and unknown types, and survives a failing handler", async () => {
    const seen: string[] = [];
    const m = new Messaging({ applicationName: "ts-notify", registryUrl: "http://registry", amqpUrl: "amqp://nowhere" });
    m.onContractPublished(async (e) => {
      seen.push(e.eventId);
      throw new Error("boom");
    });
    const body = JSON.stringify({ eventId: randomUUID(), type: "contract.published", name: "shop.order", version: "1.0", hash: `sha256:${"a".repeat(64)}`, publishedAt: "2026-12-10T10:00:00Z" });
    await m.processNotification("{nope");
    await m.processNotification(body);
    await m.processNotification(body);
    await m.processNotification('{"type":"contract.deprecated"}');
    expect(seen).toHaveLength(1);
  });
});

describe("handler failures that are not Errors", () => {
  it.each([[undefined], [null], ["text"]])("a handler rejecting with %s is logged, not thrown", async (thrown) => {
    const logged: string[] = [];
    const m = new Messaging({ applicationName: "ts-notify", registryUrl: "http://registry", amqpUrl: "amqp://nowhere",
      logger: { info() {}, warn() {}, error: (msg: string) => void logged.push(msg) } });
    m.onContractPublished(() => Promise.reject(thrown));
    const body = JSON.stringify({ eventId: randomUUID(), type: "contract.published", name: "shop.order", version: "1.0", hash: `sha256:${"a".repeat(64)}`, publishedAt: "2026-12-10T10:00:00Z" });
    await m.processNotification(body);
    expect(logged).toHaveLength(1);
  });
});

const live = process.env.POLYTRANSIT_AMQP_URL && process.env.POLYTRANSIT_REGISTRY_URL;
describe.skipIf(!live)("live registry", () => {
  it("every instance hears a publication from the real registry", async () => {
    const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL!;
    const name = `tstest.n${randomUUID().replaceAll("-", "").slice(0, 10)}`;
    const got: string[][] = [[], []];
    const instances = [0, 1].map((i) => {
      const m = new Messaging({ applicationName: "ts-notify-live", registryUrl, amqpUrl: process.env.POLYTRANSIT_AMQP_URL! });
      m.onContractPublished((e) => void got[i]!.push(`${e.name}:${e.version}:${e.hash}`));
      return m;
    });
    for (const m of instances) await m.start();
    try {
      const res = await fetch(`${registryUrl}/contracts`, {
        method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ name, version: "1.0", schemaType: "json-schema", schemaVersion: "2020-12", schema: { type: "object" } }),
      });
      expect(res.status).toBe(201);
      const { hash } = (await res.json()) as { hash: string };
      for (let i = 0; i < 100 && !got.every((g) => g.length); i++) await new Promise((r) => setTimeout(r, 100));
      for (const g of got) expect(g).toEqual([`${name}:1.0:${hash}`]);
    } finally {
      for (const m of instances) await m.stop();
    }
  });
});
