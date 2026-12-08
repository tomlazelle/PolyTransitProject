import { randomUUID } from "node:crypto";
import { connect } from "amqplib";
import { describe as suite, expect, it } from "vitest";
import { AdminError, describe, inspect, kindOf, replay, replayHeaders, targetQueue } from "../src/admin.js";

const AMQP = process.env["POLYTRANSIT_AMQP_URL"];
const broker = AMQP ? suite : suite.skip;

suite("admin: pure helpers", () => {
  it("derives kind and target", () => {
    expect(kindOf("a.q._error")).toBe("error");
    expect(targetQueue("a.q._invalid", {})).toBe("a.q");
    expect(targetQueue("a.q._error", { "x-original-queue": "other" })).toBe("other");
    expect(() => kindOf("a.q")).toThrow(AdminError);
  });

  it("replay headers drop failure and retry metadata but keep identity", () => {
    const h = replayHeaders("a.q._error", {
      "x-message-id": "m1", "x-source": "svc", "x-retry-count": "4", "x-retry-reason": "x", "x-error-reason": "x", "x-replay-count": "1", "x-death": [],
    });
    expect(h["x-message-id"]).toBe("m1");
    expect(h["x-source"]).toBe("svc");
    expect(h["x-replay-count"]).toBe("2");
    expect(h["x-replayed-from"]).toBe("a.q._error");
    expect(Object.keys(h).filter((k) => /^x-(error-|retry-|death)/.test(k))).toEqual([]);
  });

  it("hides the payload unless asked", () => {
    const m = { content: Buffer.from('{"secret":1}'), properties: { messageId: "m1", headers: { "x-retry-count": "2" } } };
    expect(describe("a.q._error", m).payload).toBeUndefined();
    expect(describe("a.q._error", m, true).payload).toBe('{"secret":1}');
    expect(describe("a.q._error", m).retryCount).toBe(2);
  });
});

async function seed(base: string, kind: "error" | "invalid", n = 3, original = base): Promise<string[]> {
  const conn = await connect(AMQP!);
  const ch = await conn.createChannel();
  await ch.assertQueue(base, { durable: true });
  await ch.assertQueue(`${base}._${kind}`, { durable: true });
  const ids: string[] = [];
  for (let i = 0; i < n; i++) {
    const id = randomUUID();
    ids.push(id);
    ch.sendToQueue(`${base}._${kind}`, Buffer.from(`{"n":${i}}`), {
      messageId: id, contentType: "application/json",
      headers: { "x-message-id": id, "x-message-type": "orders.order-submitted", "x-error-reason": "boom", "x-retry-count": "4", "x-original-queue": original },
    });
  }
  await ch.close();
  await conn.close();
  return ids;
}

async function drain(queue: string) {
  const conn = await connect(AMQP!);
  const ch = await conn.createChannel();
  const out = [];
  for (let m = await ch.get(queue, { noAck: true }); m; m = await ch.get(queue, { noAck: true })) out.push(m);
  await conn.close();
  return out;
}
const base = () => "pt-admin-" + randomUUID().slice(0, 8);

broker("admin: against a broker", () => {
  it("inspect does not consume", async () => {
    const b = base();
    const ids = await seed(b, "error");
    const first = await inspect(AMQP!, `${b}._error`);
    expect(first.map((i) => i.messageId).sort()).toEqual([...ids].sort());
    expect(first.every((i) => i.payload === undefined)).toBe(true);
    expect(await inspect(AMQP!, `${b}._error`)).toHaveLength(3);
  });

  it("dry run changes nothing", async () => {
    const b = base();
    await seed(b, "error");
    const r = await replay(AMQP!, `${b}._error`, { dryRun: true });
    expect(r.replayed).toHaveLength(3);
    expect(await drain(b)).toHaveLength(0);
    expect(await inspect(AMQP!, `${b}._error`)).toHaveLength(3);
  });

  it("replays a selected message keeping its id and resetting counters", async () => {
    const b = base();
    const ids = await seed(b, "error");
    const r = await replay(AMQP!, `${b}._error`, { ids: [ids[1]!] });
    expect(r.replayed.map((x) => x.messageId)).toEqual([ids[1]]);
    const back = await drain(b);
    expect(back).toHaveLength(1);
    expect(back[0]!.properties.messageId).toBe(ids[1]);
    const h = back[0]!.properties.headers!;
    expect(h["x-replay-count"]).toBe("1");
    expect(h["x-retry-count"]).toBeUndefined();
    expect(await drain(`${b}._error`)).toHaveLength(2);
  });

  it("a second replay of the same id finds nothing and delivers once", async () => {
    const b = base();
    const ids = await seed(b, "error", 1);
    await replay(AMQP!, `${b}._error`, { ids });
    const again = await replay(AMQP!, `${b}._error`, { ids });
    expect(again.replayed).toEqual([]);
    expect(again.notFound).toEqual(ids);
    expect(await drain(b)).toHaveLength(1);
  });

  it("is bounded by the limit", async () => {
    const b = base();
    await seed(b, "error", 5);
    expect((await replay(AMQP!, `${b}._error`, { limit: 2 })).replayed).toHaveLength(2);
    expect(await drain(b)).toHaveLength(2);
    expect(await drain(`${b}._error`)).toHaveLength(3);
  });

  it("a publish failure keeps the original", async () => {
    const b = base();
    const [id] = await seed(b, "error", 1, `${b}.missing`);
    const r = await replay(AMQP!, `${b}._error`);
    expect(r.failed?.messageId).toBe(id);
    expect(r.replayed).toEqual([]);
    expect(await drain(`${b}._error`)).toHaveLength(1);
  });

  it("cancellation leaves everything in place", async () => {
    const b = base();
    await seed(b, "error", 3);
    const ac = new AbortController();
    ac.abort();
    const r = await replay(AMQP!, `${b}._error`, { signal: ac.signal });
    expect(r.cancelled).toBe(true);
    expect(await drain(`${b}._error`)).toHaveLength(3);
  });

  it("invalid messages replay to their consumer queue; non-failure queues are refused", async () => {
    const b = base();
    await seed(b, "invalid", 1);
    expect((await replay(AMQP!, `${b}._invalid`)).replayed).toHaveLength(1);
    expect(await drain(b)).toHaveLength(1);
    await expect(replay(AMQP!, "some.regular.queue")).rejects.toThrow(AdminError);
  });
});

suite("admin: diagnostics", () => {
  it("hides validation text unless the payload is requested", () => {
    const m = { content: Buffer.from("{}"), properties: { messageId: "m", headers: { "x-invalid-errors": '[{"path":"$.card","message":"4111 is bad"}]' } } };
    expect(describe("a.q._invalid", m).errors).toEqual([{ path: "$.card" }]);
    expect((describe("a.q._invalid", m, true).errors as { message: string }[])[0]!.message).toContain("4111");
  });
});

broker("admin: bounce back", () => {
  it("an id bounced back is replayed only once per run", async () => {
    const b = base();
    const ids = await seed(b, "error", 1);
    const conn = await connect(AMQP!);
    const ch = await conn.createChannel();
    ch.sendToQueue(`${b}._error`, Buffer.from("{}"), { messageId: ids[0]!, headers: { "x-original-queue": b } });
    await ch.close();
    await conn.close();
    const r = await replay(AMQP!, `${b}._error`, { ids, limit: 10 });
    expect(r.replayed).toHaveLength(1);
    expect(await drain(`${b}._error`)).toHaveLength(1);
  });
});
