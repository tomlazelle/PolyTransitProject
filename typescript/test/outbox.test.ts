// PT-921: the TypeScript transactional PostgreSQL outbox (docs/outbox-typescript.md).
// Unit tests need nothing. The PostgreSQL tests need POLYTRANSIT_POSTGRES_URL; the end-to-end tests also need RabbitMQ and the registry
// (the outbox accepts only registry-validated contracts, so the others load their schema directly). The Compose stack provides all three.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  ContractIdentity, EndpointNotFoundError, Messaging, OutboxContractNotValidatedError, OutboxDispatcher, OutboxMessageConflictError, OutboxSchemaError,
  OutboxTransactionRequiredError, PostgresOutboxStore, PostgresOutboxWriter, PublishOutcomeUnknownError, PublishRejectedError, RabbitMqTransport,
  SchemaValidator, TransportCapabilities, TransportUnavailableError, resolveOutboxOptions,
  type OutboundTransportMessage, type MessageTransport, type OutboxOptions,
} from "../src/index.js";
import { FUNCTIONS, SCHEMA } from "../src/outbox-sql.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const PG = process.env["POLYTRANSIT_POSTGRES_URL"];
const AMQP = process.env["POLYTRANSIT_AMQP_URL"];
const REGISTRY = process.env["POLYTRANSIT_REGISTRY_URL"];
const needsPg = PG ? describe : describe.skip;
const needsAll = PG && AMQP && REGISTRY ? describe : describe.skip;

const CONTRACT = "tests.outbox-order";
const IDENTITY = ContractIdentity.parse(`${CONTRACT}:1.0`);
const SCHEMA_JSON = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", additionalProperties: false, required: ["id"], properties: { id: { type: "string", format: "uuid" } } };
const payload = () => ({ id: randomUUID() });
const scope = () => "ts-" + randomUUID().slice(0, 8);
const silent = { info() {}, warn() {}, error() {} };
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A Messaging whose contracts are declared WITH validation; the schema is loaded directly, so no registry is needed. */
async function messaging(name = "orders"): Promise<Messaging> {
  const m = new Messaging({ applicationName: name, registryUrl: "http://unused", amqpUrl: "amqp://unused" });
  m.publishes(`${CONTRACT}:1.0`);
  m.sends(`${CONTRACT}-cmd:1.0`);
  (m as any).store.add({ identity: IDENTITY, hash: "sha256:x", validator: new SchemaValidator(SCHEMA_JSON) });
  (m as any).store.add({ identity: ContractIdentity.parse(`${CONTRACT}-cmd:1.0`), hash: "sha256:x", validator: new SchemaValidator(SCHEMA_JSON) });
  return m;
}

/** Records what is published; `fail` entries are thrown instead (one per publish) to script outcomes. */
class CaptureTransport implements MessageTransport {
  readonly provider = "capture";
  isReady = true;
  published: OutboundTransportMessage[] = [];
  fail: unknown[] = [];
  block?: Promise<void>;
  entered = false;
  constructor(readonly capabilities: number = TransportCapabilities.Events | TransportCapabilities.Commands) {}
  declarePublisher(): void {}
  async start(): Promise<void> { this.isReady = true; }
  async stop(): Promise<void> {}
  async publish(message: OutboundTransportMessage): Promise<void> {
    this.entered = true;
    if (this.block) await this.block;
    if (this.fail.length) throw this.fail.shift();
    this.published.push(message);
  }
}

// -- unit ------------------------------------------------------------------------------------------------------------------
describe("outbox: schema, options, declarations (no services)", () => {
  it("the embedded SQL is the docs SQL: one shared table and one set of functions", () => {
    expect(SCHEMA).toBe(readFileSync(join(root, "docs", "outbox-postgres.sql"), "utf8"));
    expect(FUNCTIONS).toBe(readFileSync(join(root, "docs", "outbox-postgres-functions.sql"), "utf8"));
  });

  it("the embedded SQL is the Python SDK's SQL", () => {
    const path = join(root, "python", "src", "polytransit", "outbox.py");
    const functions = /FUNCTIONS = r"""(.*?)"""/s.exec(readFileSync(path, "utf8"))?.[1];
    expect(functions).toBe(FUNCTIONS);
  });

  it("requires a non-empty scope", () => {
    for (const bad of ["", "  ", undefined as unknown as string]) {
      expect(() => new PostgresOutboxWriter(bad)).toThrow(/scope is required/);
      expect(() => new PostgresOutboxStore(bad, "postgres://x")).toThrow(/scope is required/);
    }
    expect(() => new PostgresOutboxWriter("x".repeat(201))).toThrow(/longer than 200/);
  });

  it("validates options", () => {
    expect(resolveOutboxOptions().maxAttempts).toBe(10);
    const bad: OutboxOptions[] = [{ batchSize: 0 }, { maxAttempts: 0 }, { leaseMs: 0 }, { retryInitialDelayMs: 10, retryMaxDelayMs: 5 }, { retryBackoffFactor: 0.5 }, { pollIntervalMs: -1 }, { purgeIntervalMs: 0 }];
    for (const o of bad) expect(() => resolveOutboxOptions(o), JSON.stringify(o)).toThrow();
  });

  it("prepares exactly what publish would send, without a broker", async () => {
    const m = await messaging();
    const id = payload();
    const e = m.prepareEvent(CONTRACT, id, { correlationId: "c1" });
    expect(e.endpoint).toBeUndefined();
    expect(e.headers["x-message-type"]).toBe(CONTRACT);
    expect(e.headers["x-contract-version"]).toBe("1.0");
    expect(e.headers["x-correlation-id"]).toBe("c1");
    expect(JSON.parse(e.body.toString()).payload).toEqual(id);
    const c = m.prepareCommand(`${CONTRACT}-cmd`, "billing", id);
    expect(c.endpoint).toBe("billing");
    expect(c.headers["x-message-kind"]).toBe("command");
    expect(() => m.prepareEvent(CONTRACT, { id: "not-a-uuid" })).toThrow(/validation/i);
    expect(() => m.prepareEvent("nope", id)).toThrow(/not declared/);
    expect(() => m.prepareCommand(`${CONTRACT}-cmd`, "bad endpoint", id)).toThrow(/endpoint name/);
  });

  it("refuses to prepare before the contracts are loaded", () => {
    const m = new Messaging({ applicationName: "orders", registryUrl: "http://unused", amqpUrl: "amqp://unused" });
    m.publishes(`${CONTRACT}:1.0`);
    expect(() => m.prepareEvent(CONTRACT, payload())).toThrow(/loadContracts/);
  });

  it("only registry-validated contracts can be enqueued; the connection is never touched", async () => {
    const m = new Messaging({ applicationName: "orders", registryUrl: "http://unused", amqpUrl: "amqp://unused" });
    m.publishes(`${CONTRACT}:1.0`, { validate: false });
    const queries: string[] = [];
    const client = { query: async (t: string) => { queries.push(t); return { rows: [] }; } };
    const writer = new PostgresOutboxWriter("s", m);
    await expect(writer.enqueueEvent(client, CONTRACT, payload())).rejects.toBeInstanceOf(OutboxContractNotValidatedError);
    await expect(writer.enqueueEvent(client, "undeclared", payload())).rejects.toBeInstanceOf(OutboxContractNotValidatedError);
    await expect(new PostgresOutboxWriter("s").enqueueEvent(client, CONTRACT, payload())).rejects.toThrow(/need new PostgresOutboxWriter/);
    expect(queries).toEqual([]);
  });

  it("refuses a pool, a message that expires or is transient, and a non-UUID id; nothing is queried", async () => {
    const m = await messaging();
    const writer = new PostgresOutboxWriter("s", m);
    const queries: string[] = [];
    const client = { query: async (t: string) => { queries.push(t); return { rows: [] }; } };
    const pool = { ...client, idleCount: 0 };
    const message = m.prepareEvent(CONTRACT, payload());
    await expect(writer.enqueue(pool, message)).rejects.toThrow(TypeError);
    await expect(writer.enqueue(client, { ...message, ttlMs: 1000 })).rejects.toThrow(/ttlMs/);
    await expect(writer.enqueue(client, { ...message, persistent: false })).rejects.toThrow(/persistent/);
    await expect(writer.enqueue(client, { ...message, headers: { ...message.headers, "x-message-id": "42" } })).rejects.toThrow(/not a UUID/);
    await expect(writer.enqueue(client, { ...message, headers: { ...message.headers, bad: "a\u0000b" } })).rejects.toThrow(/NUL/);
    expect(queries).toEqual([]);
  });
});

// -- PostgreSQL ------------------------------------------------------------------------------------------------------------
needsPg("outbox: PostgreSQL", () => {
  let pool: pg.Pool;
  beforeAll(async () => {
    pool = new pg.Pool({ connectionString: PG, max: 8 });
    await new PostgresOutboxStore("setup", pool).createSchema();
  });
  afterAll(async () => { await pool.end(); });

  const store = (s: string) => new PostgresOutboxStore(s, pool, silent);
  const dispatcher = (st: PostgresOutboxStore, t: MessageTransport, o: OutboxOptions = {}) =>
    new OutboxDispatcher(st, t, { retryInitialDelayMs: 0, pollIntervalMs: 20, ...o }, silent);

  /** The caller's unit of work: run `work` in a transaction on one connection, committing or rolling back. */
  async function inTransaction<T>(work: (c: pg.PoolClient) => Promise<T>, rollback = false): Promise<T> {
    const c = await pool.connect();
    try {
      await c.query("BEGIN");
      const r = await work(c);
      await c.query(rollback ? "ROLLBACK" : "COMMIT");
      return r;
    } catch (ex) {
      await c.query("ROLLBACK").catch(() => undefined);
      throw ex;
    } finally {
      c.release();
    }
  }

  const rowsOf = async (s: string) => (await pool.query("SELECT * FROM polytransit_outbox WHERE owner = $1 ORDER BY seq", [s])).rows;

  it("create_schema is idempotent and safe to race", async () => {
    await Promise.all(Array.from({ length: 6 }, () => store("race").createSchema()));
    const again = store("race");
    await again.createSchema();
    expect(await again.counts()).toEqual({ pending: 0, sent: 0, failed: 0 });
  });

  it("concurrent createSchema calls on an empty schema all succeed (the .NET advisory lock serializes them)", async () => {
    await pool.query("DROP SCHEMA IF EXISTS ts_race CASCADE");
    await pool.query("CREATE SCHEMA ts_race");
    const isolated = new pg.Pool({ connectionString: PG, max: 8, options: "-c search_path=ts_race" });
    try {
      await Promise.all(Array.from({ length: 8 }, () => new PostgresOutboxStore("race", isolated, silent).createSchema()));
      expect(await new PostgresOutboxStore("race", isolated, silent).counts()).toEqual({ pending: 0, sent: 0, failed: 0 });
    } finally {
      await isolated.end();
      await pool.query("DROP SCHEMA ts_race CASCADE");
    }
  });

  it("an enqueue commits with the business row, and rolls back with it", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m);
    await pool.query("CREATE TABLE IF NOT EXISTS ts_orders (id uuid PRIMARY KEY)");
    const kept = randomUUID(), dropped = randomUUID();
    const keptMessage = await inTransaction(async (c) => {
      await c.query("INSERT INTO ts_orders VALUES ($1)", [kept]);
      return w.enqueueEvent(c, CONTRACT, { id: kept });
    });
    await inTransaction(async (c) => {
      await c.query("INSERT INTO ts_orders VALUES ($1)", [dropped]);
      await w.enqueueEvent(c, CONTRACT, { id: dropped });
      await w.enqueueCommand(c, `${CONTRACT}-cmd`, "billing", { id: dropped });
    }, true);
    const rows = await rowsOf(s);
    expect(rows.map((r) => r.message_id)).toEqual([keptMessage]);
    expect((await pool.query("SELECT 1 FROM ts_orders WHERE id = $1", [dropped])).rowCount).toBe(0);
    expect(rows[0].contract).toBe(CONTRACT);   // the name only; the version travels in x-contract-version
    expect(rows[0].headers["x-contract-version"]).toBe("1.0");
    expect(rows[0].ordering_key).toBeNull();
  });

  it("a failing business statement rolls the outbox row back too", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m);
    await expect(inTransaction(async (c) => {
      await w.enqueueEvent(c, CONTRACT, payload());
      await c.query("INSERT INTO ts_orders VALUES ('not-a-uuid')");
    })).rejects.toThrow();
    expect(await rowsOf(s)).toEqual([]);
  });

  it("refuses to write outside a transaction, and writes nothing", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m);
    const c = await pool.connect();
    try {
      await expect(w.enqueueEvent(c, CONTRACT, payload())).rejects.toBeInstanceOf(OutboxTransactionRequiredError);
    } finally { c.release(); }
    await expect(w.enqueueEvent(pool as any, CONTRACT, payload())).rejects.toThrow(TypeError);
    expect(await rowsOf(s)).toEqual([]);
  });

  it("an identical retry is a no-op; a different message with the same id, or another scope's id, conflicts", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m);
    const message = m.prepareEvent(CONTRACT, payload());
    expect(await inTransaction((c) => w.enqueue(c, message))).toBe(true);
    expect(await inTransaction((c) => w.enqueue(c, message))).toBe(false);
    const changed = { ...message, body: Buffer.from(message.body.toString().replace("orders", "ordexs")) };
    await expect(inTransaction((c) => w.enqueue(c, changed))).rejects.toBeInstanceOf(OutboxMessageConflictError);
    await expect(inTransaction((c) => new PostgresOutboxWriter(scope(), m).enqueue(c, message))).rejects.toBeInstanceOf(OutboxMessageConflictError);
    expect(await rowsOf(s)).toHaveLength(1);
  });

  it("a transaction survives an enqueue that failed on a missing schema, and says what to do", async () => {
    await pool.query("CREATE SCHEMA IF NOT EXISTS ts_empty");
    const m = await messaging(), w = new PostgresOutboxWriter(scope(), m);
    const c = await pool.connect();
    try {
      await c.query("BEGIN");
      await c.query("SET LOCAL search_path TO ts_empty");
      const err = await w.enqueueEvent(c, CONTRACT, payload()).catch((e) => e);
      expect(err).toBeInstanceOf(OutboxSchemaError);
      expect(err.message).toMatch(/createSchema|outbox-postgres/);
      expect((await c.query("SELECT 1 AS ok")).rows[0].ok).toBe(1);   // the caller's transaction is still usable
      await c.query("ROLLBACK");
    } finally { c.release(); }
  });

  it("dispatches the stored bytes under the stored message id, then marks the row sent", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    const event = await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload(), { correlationId: "c9" }));
    const command = await inTransaction((c) => w.enqueueCommand(c, `${CONTRACT}-cmd`, "billing", payload()));
    const result = await dispatcher(st, t).runOnce();
    expect(result).toMatchObject({ claimed: 2, sent: 2, retried: 0, poisoned: 0 });
    expect(t.published.map((p) => p.headers["x-message-id"])).toEqual([event, command]);
    expect(t.published[0]!.headers["x-correlation-id"]).toBe("c9");
    expect(t.published[0]!.endpoint).toBeUndefined();
    expect(t.published[1]!.endpoint).toBe("billing");
    const stored = await rowsOf(s);
    expect(t.published[0]!.body.toString()).toBe(stored[0].body);
    expect(await st.counts()).toEqual({ pending: 0, sent: 2, failed: 0 });
    expect((await dispatcher(st, t).runOnce()).claimed).toBe(0);
  });

  it("a rejected publish is retried with the same message id until it succeeds", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    const id = await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload()));
    t.fail.push(new PublishRejectedError("nack"), new PublishOutcomeUnknownError("timeout"));
    const d = dispatcher(st, t);
    expect(await d.runOnce()).toMatchObject({ retried: 1, sent: 0 });
    expect(await d.runOnce()).toMatchObject({ retried: 1, sent: 0 });
    expect(await d.runOnce()).toMatchObject({ sent: 1 });
    expect(t.published.map((p) => p.headers["x-message-id"])).toEqual([id]);
    const row = (await rowsOf(s))[0];
    expect(row.state).toBe("sent");
    expect(row.attempts).toBe(3);
    expect(row.last_error).toBeNull();
  });

  it("a row is poison after max attempts: kept, reported, never retried, requeueable", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    const id = await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload()));
    t.fail.push(new PublishRejectedError("nack 1"), new PublishRejectedError("nack 2"));
    const d = dispatcher(st, t, { maxAttempts: 2 });
    await d.runOnce();
    expect(await d.runOnce()).toMatchObject({ poisoned: 1 });
    expect(d.stats.poisoned).toBe(1);
    expect((await d.runOnce()).claimed).toBe(0);
    const failed = await st.listFailed();
    expect(failed.filter((f) => f.messageId === id)).toEqual([{ messageId: id, contract: CONTRACT, endpoint: null, attempts: 2, lastError: expect.stringContaining("rejected") }]);
    expect(await st.requeueFailed(id)).toBe(true);
    expect(await st.requeueFailed(id)).toBe(false);
    expect(await d.runOnce()).toMatchObject({ sent: 1 });
    expect(await st.discardFailed(id)).toBe(false);
  });

  it("a broker outage is not charged against max attempts, and waits at least a second", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload()));
    const d = dispatcher(st, t, { maxAttempts: 1 });
    t.fail.push(new TransportUnavailableError("down"));
    expect(await d.runOnce()).toMatchObject({ retried: 1, poisoned: 0 });
    const row = (await rowsOf(s))[0];
    expect(row.state).toBe("pending");
    expect(row.attempts).toBe(0);   // not charged
    expect(row.last_error).toMatch(/^not-sent:/);
    expect(new Date(row.next_attempt_at).getTime() - Date.now()).toBeGreaterThan(300);   // retryInitialDelay 0 still waits (a broker outage is never a tight loop)
  });

  it("a command on an events-only transport is poisoned at once, explicitly, never sent as something else", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport(TransportCapabilities.Events);
    const id = await inTransaction((c) => w.enqueueCommand(c, `${CONTRACT}-cmd`, "billing", payload()));
    expect(await dispatcher(st, t).runOnce()).toMatchObject({ poisoned: 1, sent: 0 });
    expect(t.published).toEqual([]);
    expect((await st.listFailed()).find((f) => f.messageId === id)?.lastError).toMatch(/^unsupported:/);
  });

  it("an unroutable command is retried, then poison with the neutral outcome in last_error", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    const id = await inTransaction((c) => w.enqueueCommand(c, `${CONTRACT}-cmd`, "nobody", payload()));
    t.fail.push(new EndpointNotFoundError("nobody", "no such endpoint"));
    expect(await dispatcher(st, t, { maxAttempts: 1 }).runOnce()).toMatchObject({ poisoned: 1 });
    expect((await st.listFailed()).find((f) => f.messageId === id)?.lastError).toMatch(/^unroutable:/);
  });

  it("crash recovery: rows claimed by a dead dispatcher are published after the lease, once, with the same id", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    const ids = [await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload())), await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload()))];
    const dead = await st.claim(10, 300, 10);   // a dispatcher claims and then crashes: no result is ever recorded
    expect(dead).toHaveLength(2);
    expect((await dispatcher(st, t).runOnce()).claimed).toBe(0);   // still leased
    await wait(450);
    expect(await dispatcher(st, t).runOnce()).toMatchObject({ claimed: 2, sent: 2 });
    expect(t.published.map((p) => p.headers["x-message-id"])).toEqual(ids);
    expect(await st.complete(dead[0]!)).toBe(false);   // the dead holder's token is fenced out
    expect(await st.fail(dead[0]!, "late", resolveOutboxOptions())).toBe("lost");
  });

  it("a crash loop ends as poison: every attempt used without a result", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    const id = await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload()));
    for (let i = 0; i < 2; i++) {
      expect(await st.claim(1, 150, 2)).toHaveLength(1);
      await wait(250);
    }
    const r = await dispatcher(st, t, { maxAttempts: 2 }).runOnce();
    expect(r).toMatchObject({ claimed: 0, poisoned: 1 });
    expect(st.abandoned).toBe(1);   // the crash loop's signal
    expect((await st.listFailed()).find((f) => f.messageId === id)?.lastError).toMatch(/Abandoned/);
    expect(t.published).toEqual([]);
  });

  it("a result recorded after the lease expired is lost, and the row is published again (at-least-once)", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload()));
    let release!: () => void;
    t.block = new Promise<void>((r) => (release = r));
    const slow = dispatcher(st, t, { leaseMs: 300 }).runOnce();
    while (!t.entered) await wait(10);
    await wait(400);   // the lease expires while the publish is in flight
    t.block = undefined;
    expect(await dispatcher(st, t).runOnce()).toMatchObject({ sent: 1 });   // another dispatcher takes over and publishes it
    release();
    expect(await slow).toMatchObject({ sent: 0, lost: 1 });
    expect(t.published).toHaveLength(2);   // published twice under one message id
    expect(new Set(t.published.map((p) => p.headers["x-message-id"])).size).toBe(1);
  });

  it("several dispatchers share a scope without ever holding one row at once", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), t = new CaptureTransport();
    const ids: string[] = [];
    for (let i = 0; i < 30; i++) ids.push(await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload())));
    const ds = Array.from({ length: 4 }, () => dispatcher(store(s), t, { batchSize: 3 }));
    for (let round = 0; round < 6; round++) await Promise.all(ds.map((d) => d.runOnce()));
    expect(t.published.map((p) => p.headers["x-message-id"]).sort()).toEqual([...ids].sort());   // each exactly once
  });

  it("a row of an ordering key waits behind an earlier row of that key (the .NET rule), and a poison row blocks it", async () => {
    const s = scope(), st = store(s), t = new CaptureTransport();
    const m = await messaging();
    const make = async (key: string) => {
      const message = m.prepareEvent(CONTRACT, payload());
      await pool.query("SELECT polytransit_outbox_enqueue_v1($1, $2::uuid, $3, NULL, $4, $5::jsonb, $6)",
        [s, message.headers["x-message-id"], CONTRACT, key, JSON.stringify(message.headers), message.body.toString()]);   // as a .NET writer does
      return message.headers["x-message-id"]!;
    };
    const first = await make("k1"), second = await make("k1"), other = await make("k2");
    t.fail.push(new PublishRejectedError("nack"));
    const d = dispatcher(st, t, { maxAttempts: 1, batchSize: 10 });
    expect(await d.runOnce()).toMatchObject({ claimed: 2, poisoned: 1, sent: 1 });   // first poisoned; other key sent; second waits
    expect(t.published.map((p) => p.headers["x-message-id"])).toEqual([other]);
    expect((await d.runOnce()).claimed).toBe(0);   // a poison row blocks its key
    expect(await st.discardFailed(first)).toBe(true);
    expect(await d.runOnce()).toMatchObject({ sent: 1 });
    expect(t.published.map((p) => p.headers["x-message-id"])).toEqual([other, second]);
  });

  it("purges sent rows after the retention, nothing else", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload()));
    await dispatcher(st, t).runOnce();
    await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload()));   // pending: must survive
    expect(await st.purgeSent(60_000)).toBe(0);
    await wait(30);
    expect(await st.purgeSent(0)).toBe(1);
    expect(await st.counts()).toEqual({ pending: 1, sent: 0, failed: 0 });
  });

  it("another scope's rows are invisible to this one", async () => {
    const [a, b] = [scope(), scope()], m = await messaging(), t = new CaptureTransport();
    await inTransaction((c) => new PostgresOutboxWriter(a, m).enqueueEvent(c, CONTRACT, payload()));
    expect((await dispatcher(store(b), t).runOnce()).claimed).toBe(0);
    expect((await dispatcher(store(a), t).runOnce()).claimed).toBe(1);
  });

  it("start() runs the loop in the background and stop() lets the round finish and releases the transport it started", async () => {
    const s = scope(), m = await messaging(), w = new PostgresOutboxWriter(s, m), st = store(s), t = new CaptureTransport();
    t.isReady = false;
    let stopped = 0;
    t.stop = async () => { stopped++; };
    const d = dispatcher(st, t);
    await d.start();
    await d.start();   // a second start is a no-op
    const id = await inTransaction((c) => w.enqueueEvent(c, CONTRACT, payload()));
    for (let i = 0; i < 100 && !t.published.length; i++) await wait(50);
    await d.stop();
    expect(t.published.map((p) => p.headers["x-message-id"])).toEqual([id]);
    expect(stopped).toBe(1);
    await d.stop();   // idempotent
    expect(stopped).toBe(1);
  });

  it("a database outage inside the loop is counted and survived", async () => {
    const dead = new PostgresOutboxStore(scope(), { query: async () => { throw new Error("connection refused"); }, connect: async () => { throw new Error("connection refused"); } }, silent);
    const d = dispatcher(dead, new CaptureTransport());
    await d.start();
    for (let i = 0; i < 40 && d.stats.roundErrors < 2; i++) await wait(50);
    await d.stop();
    expect(d.stats.roundErrors).toBeGreaterThanOrEqual(2);
    expect(d.stats.lastError).toMatch(/connection refused/);
  });
});

// -- end to end ------------------------------------------------------------------------------------------------------------
needsAll("outbox: end to end with the registry and RabbitMQ", () => {
  const SCHEMA_DOC = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", additionalProperties: false, required: ["id"], properties: { id: { type: "string", format: "uuid" } } };
  const register = async () => {
    const name = "tests.outbox-" + randomUUID().replaceAll("-", "").slice(0, 10);
    const r = await fetch(`${REGISTRY}/contracts`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ name, version: "1.0", schemaType: "json-schema", schemaVersion: "2020-12", schema: SCHEMA_DOC }),
    });
    expect([200, 201]).toContain(r.status);
    return name;
  };
  const until = async (f: () => boolean, ms = 15_000) => {
    for (const end = Date.now() + ms; Date.now() < end; await wait(50)) if (f()) return true;
    return false;
  };

  it("a committed event and command reach their consumers through the dispatcher; a rolled-back one never does", async () => {
    const name = await register(), s = scope(), endpoint = "billing-" + randomUUID().slice(0, 8);
    const writerApp = new Messaging({ applicationName: "orders-" + randomUUID().slice(0, 6), registryUrl: REGISTRY!, amqpUrl: AMQP! });
    writerApp.publishes(`${name}:1.0`);
    writerApp.sends(`${name}:1.0`);
    await writerApp.loadContracts();   // validates against the registry; no broker connection, nothing started
    expect(writerApp.isReady).toBe(false);

    const events: string[] = [], commands: string[] = [];
    const subscriber = new Messaging({ applicationName: "sub-" + randomUUID().slice(0, 6), registryUrl: REGISTRY!, amqpUrl: AMQP! });
    subscriber.consumes(`${name}:1.0`, async (ctx) => void events.push(ctx.messageId));
    const worker = new Messaging({ applicationName: endpoint, registryUrl: REGISTRY!, amqpUrl: AMQP! });
    worker.handles(`${name}:1.0`, async (ctx) => void commands.push(ctx.messageId));
    await subscriber.start();
    await worker.start();

    const pool = new pg.Pool({ connectionString: PG });
    const st = new PostgresOutboxStore(s, pool, silent);
    await st.createSchema();
    const writer = new PostgresOutboxWriter(s, writerApp);
    const send = async (rollback: boolean) => {
      const c = await pool.connect();
      try {
        await c.query("BEGIN");
        const ids = [await writer.enqueueEvent(c, name, { id: randomUUID() }), await writer.enqueueCommand(c, name, endpoint, { id: randomUUID() })];
        await c.query(rollback ? "ROLLBACK" : "COMMIT");
        return ids;
      } finally { c.release(); }
    };
    const dispatcher = new OutboxDispatcher(st, new RabbitMqTransport({ applicationName: "outbox-worker", amqpUrl: AMQP! }), { pollIntervalMs: 20 }, silent);
    try {
      await send(true);
      const [eventId, commandId] = await send(false);
      await dispatcher.start();
      expect(await until(() => events.length >= 1 && commands.length >= 1)).toBe(true);
      expect(events).toEqual([eventId]);
      expect(commands).toEqual([commandId]);
      expect(await until(() => dispatcher.stats.sent >= 2)).toBe(true);
      expect(await st.counts()).toEqual({ pending: 0, sent: 2, failed: 0 });
    } finally {
      await dispatcher.stop();
      await subscriber.stop();
      await worker.stop();
      await pool.end();
    }
  });

  it("a command to a missing endpoint is retried then poisoned, and a broker that is down leaves the row pending without charging attempts", async () => {
    const name = await register(), s = scope();
    const app = new Messaging({ applicationName: "orders-" + randomUUID().slice(0, 6), registryUrl: REGISTRY!, amqpUrl: AMQP! });
    app.sends(`${name}:1.0`);
    await app.loadContracts();
    const pool = new pg.Pool({ connectionString: PG });
    const st = new PostgresOutboxStore(s, pool, silent);
    await st.createSchema();
    const c = await pool.connect();
    let id: string;
    try {
      await c.query("BEGIN");
      id = await new PostgresOutboxWriter(s, app).enqueueCommand(c, name, "nobody-" + randomUUID().slice(0, 6), { id: randomUUID() });
      await c.query("COMMIT");
    } finally { c.release(); }

    // The broker is unreachable: nothing was sent, so the attempt is not charged.
    const down = new RabbitMqTransport({ applicationName: "outbox-down", amqpUrl: "amqp://guest:guest@127.0.0.1:1/" });
    const downDispatcher = new OutboxDispatcher(st, down, { retryInitialDelayMs: 0, maxAttempts: 1, startupRetryTimeoutMs: 0 }, silent);
    await expect(downDispatcher.start()).rejects.toThrow();
    expect((await st.counts()).pending).toBe(1);

    const live = new RabbitMqTransport({ applicationName: "outbox-live", amqpUrl: AMQP! });
    const d = new OutboxDispatcher(st, live, { retryInitialDelayMs: 0, maxAttempts: 1, startupRetryTimeoutMs: 0 }, silent);
    await live.start();
    try {
      expect(await d.runOnce()).toMatchObject({ claimed: 1, poisoned: 1 });
      expect((await st.listFailed()).find((f) => f.messageId === id)?.lastError).toMatch(/^unroutable:/);
    } finally {
      await live.stop();
      await pool.end();
    }
  });

  it("the dispatcher declares the event exchange on demand, so it needs no knowledge of the contracts", async () => {
    const name = await register(), s = scope();
    const app = new Messaging({ applicationName: "orders-" + randomUUID().slice(0, 6), registryUrl: REGISTRY!, amqpUrl: AMQP! });
    app.publishes(`${name}:1.0`);
    await app.loadContracts();
    const pool = new pg.Pool({ connectionString: PG });
    const st = new PostgresOutboxStore(s, pool, silent);
    await st.createSchema();
    const c = await pool.connect();
    try {
      await c.query("BEGIN");
      await new PostgresOutboxWriter(s, app).enqueueEvent(c, name, { id: randomUUID() });
      await c.query("COMMIT");
    } finally { c.release(); }
    // No subscriber and no publisher declared the exchange: publishing without declaring it would close the channel (404).
    const live = new RabbitMqTransport({ applicationName: "outbox-lazy", amqpUrl: AMQP! });
    await live.start();
    try {
      expect(await new OutboxDispatcher(st, live, { retryInitialDelayMs: 0 }, silent).runOnce()).toMatchObject({ claimed: 1, sent: 1, retried: 0 });
    } finally {
      await live.stop();
      await pool.end();
    }
  });
});
