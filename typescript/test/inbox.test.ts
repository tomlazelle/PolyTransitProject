import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { connect } from "amqplib";
import { describe, expect, it } from "vitest";
import { ConsumerPipeline, ContractIdentity, InboxGuard, InMemoryInboxStore, Messaging, PostgresInboxStore, SchemaValidator, INBOX_SCHEMA } from "../src/index.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const PG = process.env["POLYTRANSIT_POSTGRES_URL"];
const AMQP = process.env["POLYTRANSIT_AMQP_URL"];
const REGISTRY = process.env["POLYTRANSIT_REGISTRY_URL"];
const pg = PG ? describe : describe.skip;

const ID = ContractIdentity.parse("orders.order-submitted:1.0");
const schemaPath = join(root, "contracts", "orders", "order-submitted", "1.0.json");
const contract = () => ({ identity: ID, hash: "sha256:x", validator: new SchemaValidator(JSON.parse(readFileSync(schemaPath, "utf8"))) });
const HEADERS = { "x-messaging-protocol-version": "1" };
const body = (id: string) => Buffer.from(JSON.stringify({
  messageId: id, messageType: "orders.order-submitted", contractVersion: "1.0", timestamp: "2026-10-02T20:30:00Z", correlationId: null,
  causationId: null, source: "s", payload: { orderId: randomUUID(), total: 12.5, submittedAt: "2026-10-02T20:30:00Z" },
}));
const MID = randomUUID();
const LEASE = 300_000;

function pipeline(store: InMemoryInboxStore | PostgresInboxStore, key = "app.orders.order-submitted", opts: { fail?: { on: boolean }; now?: () => number; retentionMs?: number } = {}) {
  const calls: unknown[] = [];
  const guard = new InboxGuard(store, { retentionMs: opts.retentionMs, purgeIntervalMs: 60_000 }, opts.now);
  const p = new ConsumerPipeline(contract(), async (ctx) => {
    calls.push(ctx);
    if (opts.fail?.on) throw new Error("boom");
  }, 5, false, () => {}, guard, key);
  return { p, calls };
}

describe("inbox: pipeline", () => {
  it("acks a successful duplicate without running the handler", async () => {
    const { p, calls } = pipeline(new InMemoryInboxStore());
    expect((await p.handle(body(MID), HEADERS)).disposition).toBe("ack");
    expect((await p.handle(body(MID), HEADERS)).disposition).toBe("ack");
    expect(calls).toHaveLength(1);
  });

  it("a failed handler releases the claim so the retry runs again", async () => {
    const fail = { on: true };
    const { p, calls } = pipeline(new InMemoryInboxStore(), "c", { fail });
    expect((await p.handle(body(MID), HEADERS)).disposition).toBe("retry");
    fail.on = false;
    expect((await p.handle(body(MID), HEADERS)).disposition).toBe("ack");
    expect(calls).toHaveLength(2);
  });

  it("distinct consumers each process the message once", async () => {
    const store = new InMemoryInboxStore();
    const a = pipeline(store, "app-a.q");
    const b = pipeline(store, "app-b.q");
    for (const p of [a.p, b.p, a.p, b.p]) await p.handle(body(MID), HEADERS);
    expect(a.calls).toHaveLength(1);
    expect(b.calls).toHaveLength(1);
  });

  it("concurrent duplicates run the handler once", async () => {
    const store = new InMemoryInboxStore();
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    let calls = 0;
    const p = new ConsumerPipeline(contract(), async () => { calls++; await gate; }, 5, false, () => {}, new InboxGuard(store), "c");
    const all = Array.from({ length: 10 }, () => p.handle(body(MID), HEADERS));
    await new Promise((r) => setTimeout(r, 50));
    release();
    const results = await Promise.all(all);
    expect(calls).toBe(1);
    expect(results.filter((r) => r.disposition === "ack")).toHaveLength(1);
    expect(results.filter((r) => r.disposition === "defer")).toHaveLength(9);
  });

  it("takes over an expired lease", async () => {
    let t = 1_000_000;
    const store = new InMemoryInboxStore(() => t);
    expect((await store.tryBegin("c", "m", LEASE)).result).toBe("started");
    expect((await store.tryBegin("c", "m", LEASE)).result).toBe("in-progress");
    t += LEASE + 1;
    expect((await store.tryBegin("c", "m", LEASE)).result).toBe("started");
  });

  it("purges old records and the duplicate then runs again", async () => {
    let t = 1_000_000;
    const store = new InMemoryInboxStore(() => t);
    const { p, calls } = pipeline(store, "c", { now: () => t, retentionMs: 86_400_000 });
    await p.handle(body(MID), HEADERS);
    t += 12 * 3_600_000;
    await p.handle(body(MID), HEADERS);
    expect(calls).toHaveLength(1);
    t += 2 * 86_400_000;
    await p.handle(body(MID), HEADERS);
    expect(calls).toHaveLength(2);
  });

  it("embedded schema matches the shared schema file", () => {
    const norm = (s: string) => s.split("\n").map((l) => l.trim()).filter((l) => l && !l.startsWith("--")).join("\n");
    expect(norm(readFileSync(join(root, "docs", "inbox-postgres.sql"), "utf8"))).toBe(norm(INBOX_SCHEMA));
  });
});

const consumer = () => `app-${randomUUID().slice(0, 8)}.orders.order-submitted`;

pg("inbox: PostgreSQL", () => {
  it("begin, complete, duplicate, independent consumers", async () => {
    const s = new PostgresInboxStore(PG!);
    const c = consumer();
    expect((await s.tryBegin(c, "m", LEASE)).result).toBe("started");
    expect((await s.tryBegin(c, "m", LEASE)).result).toBe("in-progress");
    await s.complete(c, "m");
    expect((await s.tryBegin(c, "m", LEASE)).result).toBe("duplicate");
    expect((await s.tryBegin(consumer(), "m", LEASE)).result).toBe("started");
    await s.close();
  });

  it("fifty concurrent callers produce one winner", async () => {
    const s = new PostgresInboxStore(PG!);
    const c = consumer();
    const results = await Promise.all(Array.from({ length: 50 }, () => s.tryBegin(c, "m", LEASE)));
    expect(results.filter((r) => r.result === "started")).toHaveLength(1);
    await s.close();
  });

  it("failure, restart, lease expiry and retention", async () => {
    const c = consumer();
    const s1 = new PostgresInboxStore(PG!);
    const claim = await s1.tryBegin(c, "fail", LEASE);
    await s1.abandon(c, "fail", claim.token!);
    expect((await s1.tryBegin(c, "fail", LEASE)).result).toBe("started");
    await s1.tryBegin(c, "done", LEASE);
    await s1.complete(c, "done");
    await s1.close();
    const s2 = new PostgresInboxStore(PG!);   // "restart"
    expect((await s2.tryBegin(c, "done", LEASE)).result).toBe("duplicate");
    expect((await s2.tryBegin(c, "lease", 200)).result).toBe("started");
    await new Promise((r) => setTimeout(r, 500));
    expect((await s2.tryBegin(c, "lease", LEASE)).result).toBe("started");
    expect(await s2.purge(100, [c])).toBeGreaterThanOrEqual(1);
    expect((await s2.tryBegin(c, "done", LEASE)).result).toBe("started");
    await s2.close();
  });

  it("complete inside the business transaction commits or rolls back with it", async () => {
    const s = new PostgresInboxStore(PG!);
    await s.tryBegin("x", "warm", LEASE);
    const pool = s.queryable as unknown as { connect(): Promise<{ query(t: string, v?: unknown[]): Promise<unknown>; release(): void }> };
    const c = consumer();
    await s.tryBegin(c, "rolled-back", 200);
    const a = await pool.connect();
    await a.query("BEGIN");
    await s.complete(c, "rolled-back", a as never);
    await a.query("ROLLBACK");
    a.release();
    await new Promise((r) => setTimeout(r, 500));
    expect((await s.tryBegin(c, "rolled-back", LEASE)).result).toBe("started");
    await s.tryBegin(c, "committed", LEASE);
    const b = await pool.connect();
    await b.query("BEGIN");
    await s.complete(c, "committed", b as never);
    await b.query("COMMIT");
    b.release();
    expect((await s.tryBegin(c, "committed", LEASE)).result).toBe("duplicate");
    await s.close();
  });
});

(PG && AMQP && REGISTRY ? describe : describe.skip)("inbox: end to end", () => {
  it("a message published twice runs the consumer once", async () => {
    const store = new PostgresInboxStore(PG!);
    const m = new Messaging({ applicationName: "vitest-" + randomUUID().slice(0, 8), registryUrl: REGISTRY!, amqpUrl: AMQP!, inbox: store });
    let calls = 0;
    m.consumes("orders.order-submitted:1.0", () => { calls++; });
    await m.start();
    try {
      const conn = await connect(AMQP!);
      const ch = await conn.createChannel();
      const b = body(randomUUID());
      for (let i = 0; i < 2; i++)
        ch.publish("message.orders.order-submitted", "", b, { contentType: "application/json", headers: { "x-messaging-protocol-version": "1" } });
      await ch.close();
      await conn.close();
      for (let i = 0; i < 100 && calls === 0; i++) await new Promise((r) => setTimeout(r, 100));
      await new Promise((r) => setTimeout(r, 1500));
    } finally {
      await m.stop();
      await store.close();
    }
    expect(calls).toBe(1);
  });
});

describe("inbox: ownership, deferral, scoping", () => {
  it("an in-progress duplicate is deferred without spending an attempt", async () => {
    const store = new InMemoryInboxStore();
    await store.tryBegin("app.orders.order-submitted", MID, LEASE);
    const { p, calls } = pipeline(store);
    expect((await p.handle(body(MID), HEADERS)).disposition).toBe("defer");
    expect(calls).toHaveLength(0);
  });

  it("a late abandon by a replaced worker keeps the new worker's claim", async () => {
    let t = 1_000_000;
    const store = new InMemoryInboxStore(() => t);
    const a = await store.tryBegin("c", "m", 60_000);
    t += 120_000;
    const b = await store.tryBegin("c", "m", 60_000);
    await store.abandon("c", "m", a.token!);
    expect((await store.tryBegin("c", "m", 60_000)).result).toBe("in-progress");
    await store.abandon("c", "m", b.token!);
    expect((await store.tryBegin("c", "m", 60_000)).result).toBe("started");
  });

  it("message ids differing only in case are the same message", async () => {
    const { p, calls } = pipeline(new InMemoryInboxStore());
    await p.handle(body(MID), HEADERS);
    await p.handle(body(MID.toUpperCase()), HEADERS);
    expect(calls).toHaveLength(1);
  });

  it("purge only touches the given consumers", async () => {
    let t = 1_000_000;
    const store = new InMemoryInboxStore(() => t);
    for (const c of ["mine", "other"]) { await store.tryBegin(c, "m", LEASE); await store.complete(c, "m"); }
    t += 1_000_000;
    await store.purge(10_000, ["mine"]);
    expect((await store.tryBegin("mine", "m", LEASE)).result).toBe("started");
    expect((await store.tryBegin("other", "m", LEASE)).result).toBe("duplicate");
  });

  it("a failed schema init does not poison the store", async () => {
    let failing = true;
    const flaky = new PostgresInboxStore({ query: async () => {
      if (failing) throw new Error("db down");
      return { rows: [{ state: "done" }], rowCount: 0 };
    } });
    await expect(flaky.tryBegin("c", "m", LEASE)).rejects.toThrow("db down");
    failing = false;
    await expect(flaky.tryBegin("c", "m", LEASE)).resolves.toBeDefined();
  });
});

pg("inbox: PostgreSQL ownership and scoping", () => {
  it("a late abandon keeps the new worker's claim; purge is scoped", async () => {
    const s = new PostgresInboxStore(PG!);
    const c = consumer();
    const a = await s.tryBegin(c, "m", 200);
    await new Promise((r) => setTimeout(r, 500));
    expect((await s.tryBegin(c, "m", LEASE)).result).toBe("started");
    await s.abandon(c, "m", a.token!);
    expect((await s.tryBegin(c, "m", LEASE)).result).toBe("in-progress");
    const other = consumer();
    for (const x of [c, other]) { await s.tryBegin(x, "d", LEASE); await s.complete(x, "d"); }
    await new Promise((r) => setTimeout(r, 300));
    await s.purge(100, [c]);
    expect((await s.tryBegin(c, "d", LEASE)).result).toBe("started");
    expect((await s.tryBegin(other, "d", LEASE)).result).toBe("duplicate");
    await s.close();
  });
});
