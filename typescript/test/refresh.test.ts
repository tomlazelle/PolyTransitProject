import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";
import { InMemoryTransport } from "../src/memory-transport.js";
import { ConsumerPipeline, ContractIdentity, ContractNotFound, ContractStore, Messaging, SchemaValidator, decide } from "../src/index.js";
import type { AcceptedVersions } from "../src/pipeline.js";
import { RegistryClient } from "../src/registry.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "conformance", "refresh");
const cases = JSON.parse(readFileSync(join(root, "decisions.json"), "utf8")).cases as any[];
const A = "sha256:" + "a".repeat(64), B = "sha256:" + "b".repeat(64);
const V10 = ContractIdentity.parse("shop.order:1.0"), V11 = ContractIdentity.parse("shop.order:1.1");
const SCHEMA = { type: "object", properties: { id: { type: "string" } }, required: ["id"] };
const body = (o: Record<string, unknown> = {}) =>
  ({ name: "shop.order", version: "1.1", schemaType: "json-schema", schemaVersion: "2020-12", hash: A, schema: SCHEMA, ...o }) as any;
const contract = (id: ContractIdentity, hash = A) => ({ identity: id, hash, validator: new SchemaValidator(SCHEMA) });

describe("refresh decisions (conformance/refresh)", () => {
  for (const c of cases)
    it(c.name, () => {
      const d = decide(ContractIdentity.parse(c.identity), c.loadedHash, c.body, c.expectedHash);
      expect(d.outcome).toBe(c.expect.outcome);
      expect(d.validator !== undefined).toBe(d.outcome === "loaded");
      if (c.expect.reasonContains) expect((d.reason ?? "").toLowerCase()).toContain(c.expect.reasonContains.toLowerCase());
    });
});

describe("ContractStore", () => {
  it("keeps the loaded set after a failed refresh and adds (never replaces) on a good one", async () => {
    const store = new ContractStore();
    store.add(contract(V10));
    const before = store.items;
    expect((await store.refresh(V11, async () => { throw new Error("registry down"); })).outcome).toBe("unavailable");
    expect((await store.refresh(V11, async () => { throw new ContractNotFound("nope"); })).outcome).toBe("notFound");
    expect((await store.refresh(V11, async () => body({ schema: { type: 42 } }))).outcome).toBe("invalidSchema");
    expect(store.items).toBe(before);
    expect((await store.refresh(V11, async () => body())).outcome).toBe("loaded");
    expect(store.has(V10) && store.has(V11)).toBe(true);
    expect(before.size).toBe(1); // a snapshot a reader already holds never changes
    expect((await store.refresh(V11, async () => body())).outcome).toBe("unchanged");
    expect(store.stats.loaded).toBe(1);
  });

  it("never modifies a loaded version", async () => {
    const store = new ContractStore();
    const c = contract(V11);
    store.add(c);
    const r = await store.refresh(V11, async () => body({ hash: B, schema: { type: "string" } }));
    expect(r.outcome).toBe("conflict");
    expect(store.get(V11)).toBe(c);
  });

  it("shares one fetch between concurrent refreshes of a contract", async () => {
    const store = new ContractStore();
    let calls = 0;
    let open!: () => void;
    const gate = new Promise<void>((r) => (open = r));
    const slow = async () => { calls++; await gate; return body(); };
    const all = Array.from({ length: 10 }, () => store.refresh(V11, slow));
    await new Promise((r) => setTimeout(r, 20));
    open();
    const results = await Promise.all(all);
    expect(calls).toBe(1);
    expect(results.every((r) => r.outcome === "loaded")).toBe(true);
    expect(store.isRefreshing(V11)).toBe(false);
  });
});

describe("shared fetches", () => {
  it("a joining caller keeps its own hash check", async () => {
    const store = new ContractStore();
    let open!: () => void;
    const gate = new Promise<void>((r) => (open = r));
    const slow = async () => { await gate; return body(); }; // the registry's hash is A
    const first = store.refresh(V11, slow);
    const second = store.refresh(V11, slow, B); // a notification that announced B
    open();
    expect((await first).outcome).toBe("loaded");
    const rejected = await second;
    expect(rejected.outcome).toBe("rejected");
    expect(rejected.reason).toContain("notification");
    expect(store.stats.rejected).toBe(1);
  });
});

describe("an unusable registry answer", () => {
  afterEach(() => vi.restoreAllMocks());
  const answers: [string, () => Response][] = [
    ["unsupported schema", () => Response.json({ ...body(), schemaVersion: "draft-07" })],
    ["malformed json", () => new Response("{nope", { status: 200 })],
    ["not an object", () => Response.json(null)],
  ];
  for (const [name, make] of answers)
    it(`is rejected, not unavailable: ${name}`, async () => {
      vi.spyOn(globalThis, "fetch").mockImplementation(async () => make());
      const registry = new RegistryClient("http://r");
      expect((await new ContractStore().refresh(V11, (i) => registry.get(i))).outcome).toBe("rejected");
    });
});

function message(version: string) {
  const id = crypto.randomUUID();
  const env = { messageId: id, messageType: "shop.order", contractVersion: version, timestamp: "2026-12-10T10:00:00Z", source: "t", payload: { id: "1" } };
  const headers = { "x-message-id": id, "x-message-type": "shop.order", "x-contract-version": version, "x-messaging-protocol-version": "1" };
  return [Buffer.from(JSON.stringify(env)), headers] as const;
}

describe("ConsumerPipeline with accepted versions", () => {
  it("accepts configured versions, retries pending ones and rejects unknown ones", async () => {
    const store = new ContractStore();
    const nudged: string[] = [];
    const calls: string[] = [];
    const accepted: AcceptedVersions = {
      lookup: (i) => (i.equals(V11) ? store.get(i) : undefined),
      isConfigured: (i) => i.equals(V11),
      nudge: (i) => void nudged.push(i.toString()),
    };
    const p = new ConsumerPipeline(contract(V10), async (c) => void calls.push(c.contract.toString()), 3, false, () => {}, undefined, "q", accepted);

    let r = await p.handle(...message("1.1"));
    expect(r.disposition).toBe("retry");
    expect(nudged).toEqual(["shop.order:1.1"]);
    const [b, h] = message("1.1");
    expect((await p.handle(b, { ...h, "x-retry-count": "2" })).disposition).toBe("fault");
    r = await p.handle(...message("1.2"));
    expect(r.disposition).toBe("invalid");
    expect(r.reason).toContain("Unknown contract");
    store.add(contract(V11, B));
    expect((await p.handle(...message("1.1"))).disposition).toBe("ack");
    expect(calls).toEqual(["shop.order:1.1"]);
  });
});

// Refresh does not depend on the broker: the same behaviour on a transport that is not RabbitMQ (the cloud adapters use the core
// unchanged). A real registry-shaped HTTP server, the in-memory transport, no external service.
describe("refresh on a non-RabbitMQ transport", () => {
  for (const periodic of [false, true])
    it(`a contract registered after startup is loaded by ${periodic ? "the periodic" : "a manual"} refresh`, async () => {
      const registered = new Set(["1.0"]);
      const server = createServer((req, res) => {
        const version = (req.url ?? "").replace(/\/$/, "").split("/").pop()!;
        if (!registered.has(version)) { res.statusCode = 404; res.end(); return; }
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify(body({ version, hash: version === "1.0" ? A : B })));
      });
      await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
      const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
      const transport = new InMemoryTransport("app");
      const handled: string[] = [];
      const m = new Messaging({ applicationName: "app", registryUrl: url, transport, contractRefreshIntervalMs: periodic ? 50 : 0 });
      m.consumes("shop.order:1.0", async (c) => void handled.push(c.contract.toString()), { acceptVersions: ["1.1"] });
      await m.start(); // starts although 1.1 is not registered
      try {
        const endpoint = (transport as any).endpoints[0].handler;
        const [b, h] = message("1.1");
        const inbound = { body: b, headers: h, messageId: h["x-message-id"] };
        expect((await endpoint.handle(inbound)).disposition).toBe("retry");
        registered.add("1.1");
        if (periodic) expect(await new Promise<boolean>((resolve) => { const t = setInterval(() => { if (m.refreshStats.loaded) { clearInterval(t); resolve(true); } }, 25); setTimeout(() => { clearInterval(t); resolve(false); }, 5000); })).toBe(true);
        else expect((await m.refreshContract("shop.order:1.1")).outcome).toBe("loaded");
        expect(m.refreshStats.loaded).toBe(1);
        expect((await endpoint.handle(inbound)).disposition).toBe("ack");
        expect(handled).toEqual(["shop.order:1.1"]);
      } finally {
        await m.stop();
        await new Promise((r) => server.close(r));
      }
    });
});

describe("Messaging configuration", () => {
  const m = () => new Messaging({ applicationName: "t", registryUrl: "http://r", amqpUrl: "amqp://x" });
  it("validates acceptVersions", () => {
    expect(() => m().consumes("shop.order:1.0", async () => {}, { acceptVersions: ["1.0"] })).toThrow();
    expect(() => m().consumes("shop.order:1.0", async () => {}, { acceptVersions: ["x"] })).toThrow();
  });
  it("refuses to refresh anything that is not configured", async () => {
    const x = m();
    x.consumes("shop.order:1.0", async () => {});
    await expect(x.refreshContract("shop.order:9.9")).rejects.toThrow(/not configured/);
  });
});

describe("an unreachable registry", () => {
  it("is an outcome, not an exception, and changes nothing", async () => {
    const m = new Messaging({ applicationName: "t", registryUrl: "http://127.0.0.1:1", amqpUrl: "amqp://x" });
    m.consumes("shop.order:1.0", async () => {}, { acceptVersions: ["1.1"] });
    expect((await m.refreshContract("shop.order:1.1")).outcome).toBe("unavailable");
    expect((await m.reconcileContracts()).map((r) => r.outcome)).toEqual(["unavailable", "unavailable"]);
    expect(m.refreshStats).toEqual({ unavailable: 3 });
  });
});

const amqpUrl = process.env.POLYTRANSIT_AMQP_URL;
const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL;
const LIVE_SCHEMA = { type: "object", required: ["id"], properties: { id: { type: "string" } }, additionalProperties: false };

async function register(name: string, version: string): Promise<string> {
  const res = await fetch(`${registryUrl}/contracts`, {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ name, version, schemaType: "json-schema", schemaVersion: "2020-12", schema: LIVE_SCHEMA }),
  });
  expect(res.status).toBe(201);
  return ((await res.json()) as { hash: string }).hash;
}

async function until(predicate: () => boolean, ms = 10_000): Promise<boolean> {
  for (let i = 0; i < ms / 50; i++) {
    if (predicate()) return true;
    await new Promise((r) => setTimeout(r, 50));
  }
  return false;
}

describe.skipIf(!(amqpUrl && registryUrl))("live registry", () => {
  const fresh = () => `tstest.n${randomUUID().replaceAll("-", "").slice(0, 10)}`;

  it("a version published after startup is loaded from the notification and then consumed", async () => {
    const name = fresh();
    const received: [string, unknown][] = [];
    await register(name, "1.0");
    const consumer = new Messaging({ applicationName: "ts-refresh-live", registryUrl: registryUrl!, amqpUrl: amqpUrl!, refreshOnNotification: true });
    consumer.consumes(`${name}:1.0`, async (ctx) => void received.push([ctx.contract.toString(), ctx.payload]), { acceptVersions: ["1.1"] });
    await consumer.start();
    const publisher = new Messaging({ applicationName: "ts-refresh-pub", registryUrl: registryUrl!, amqpUrl: amqpUrl! });
    try {
      expect(consumer.refreshStats.notFound).toBe(1); // 1.1 is configured but the registry has none yet
      await register(name, "1.1");
      expect(await until(() => consumer.refreshStats.loaded === 1)).toBe(true); // picked up from the notification
      publisher.publishes(`${name}:1.1`);
      await publisher.start();
      await publisher.publish(name, { id: "42" });
      expect(await until(() => received.length > 0)).toBe(true);
      expect(received).toEqual([[`${name}:1.1`, { id: "42" }]]);
    } finally {
      await publisher.stop();
      await consumer.stop();
    }
  });

  it("a forced refresh loads a missed version, and a hint the registry does not confirm is rejected", async () => {
    const name = fresh();
    await register(name, "1.0");
    const m = new Messaging({ applicationName: "ts-refresh-force", registryUrl: registryUrl!, amqpUrl: amqpUrl! }); // missed the news
    m.consumes(`${name}:1.0`, async () => {}, { acceptVersions: ["1.1"] });
    await m.start();
    try {
      expect((await m.refreshContract(`${name}:1.1`)).outcome).toBe("notFound");
      const hash = await register(name, "1.1");
      const r = await m.refreshContract(`${name}:1.1`);
      expect([r.outcome, r.hash]).toEqual(["loaded", hash]);
      expect((await m.reconcileContracts()).map((x) => x.outcome)).toEqual(["unchanged", "unchanged"]);
      expect((await m.refreshContract(`${name}:1.1`, { expectedHash: "sha256:" + "0".repeat(64) })).outcome).toBe("rejected");
    } finally {
      await m.stop();
    }
  });
});
