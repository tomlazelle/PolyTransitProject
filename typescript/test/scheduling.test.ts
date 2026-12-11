// Scheduling abstraction (PT-630): provider substitution, input validation, lifecycle, capability checks, fake semantics, wire-contract parity.
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  CANCEL_OUTCOMES, CREATE_OUTCOMES, ContractValidationError, FakeScheduleProvider, RESCHEDULE_OUTCOMES, SCHEDULE_KINDS, SCHEDULE_STATUSES, ScheduleConflictError,
  Scheduler, SchedulerCapabilityError, SchedulerClosedError, SchedulerNotStartedError, SchedulerUnavailableError, StartupError, createProvider, formatInstant,
  isValidScheduleId, newScheduleId, parseInstant, registerProvider, scheduleId,
  type ScheduleProvider, type ScheduleRequest, type SchedulerCapabilities,
} from "../src/index.js";

const NAME = "orders.order-cancelled";
const SCHEMA = { type: "object", required: ["orderId"], properties: { orderId: { type: "string" } }, additionalProperties: false };
const DUE = new Date("2031-05-06T07:08:09.123Z");
const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const openapi = JSON.parse(readFileSync(join(root, "dotnet", "src", "PolyTransit.SchedulingGateway", "openapi.v1.json"), "utf8")).components.schemas;

async function started(provider: ScheduleProvider = new FakeScheduleProvider()) {
  const scheduler = new Scheduler({ provider, schemas: { [`${NAME}:1.0`]: SCHEMA } });
  scheduler.events(`${NAME}:1.0`);
  scheduler.commands(`${NAME}:1.0`);
  await scheduler.start();
  return { scheduler, fake: provider as FakeScheduleProvider };
}

describe("wire parity with the gateway OpenAPI", () => {
  it("enum values", () => {
    expect([...SCHEDULE_STATUSES]).toEqual(openapi.Status.enum);
    expect([...SCHEDULE_KINDS]).toEqual(openapi.Schedule.properties.kind.enum);
    expect([...CREATE_OUTCOMES]).toEqual(openapi.CreateResult.properties.outcome.enum);
    for (const o of openapi.CancelResult.properties.outcome.enum) expect(CANCEL_OUTCOMES).toContain(o);
    expect(CANCEL_OUTCOMES).toEqual(expect.arrayContaining(["tooLate", "notFound"]));
    for (const o of openapi.RescheduleResult.properties.outcome.enum) expect(RESCHEDULE_OUTCOMES).toContain(o);
  });

  it("instants", () => {
    expect(new RegExp(openapi.Instant.pattern).test(formatInstant(DUE))).toBe(true);
    expect(formatInstant(DUE)).toBe("2031-05-06T07:08:09.123Z");
    expect(parseInstant("2031-05-06T07:08:09.123Z").getTime()).toBe(DUE.getTime());
    expect(parseInstant("2031-05-06T07:08:09+00:00").getTime()).toBe(DUE.getTime() - 123);
    expect(parseInstant("2031-05-06T07:08:09.1231Z").getTime()).toBe(DUE.getTime() + 1); // rounds up, never early
    for (const bad of ["2031-05-06T07:08:09", "2031-05-06T07:08:09+02:00", "2031-05-06", "soon", "", "٢٠٣٠-01-01T00:00:00Z"]) expect(() => parseInstant(bad)).toThrow(TypeError);
  });

  it("schedule ids", () => {
    expect(newScheduleId()).toMatch(/^sch_[0-9a-f]{32}$/);
    expect(scheduleId("a.b_c:d-1")).toBe("a.b_c:d-1");
    expect(isValidScheduleId("x".repeat(128))).toBe(true);
    for (const bad of ["", "has space", "slash/inside", "ünï", "x".repeat(129), "a\nb", 5]) expect(isValidScheduleId(bad)).toBe(false);
    expect(() => scheduleId("bad id")).toThrow(TypeError);
  });
});

describe("creating", () => {
  it("event reaches the provider as validated JSON", async () => {
    const { scheduler, fake } = await started();
    const r = await scheduler.scheduleEvent(NAME, { orderId: "o-1" }, DUE, { correlationId: "c-1", causationId: "m-1" });
    expect(r).toMatchObject({ outcome: "created", status: "scheduled" });
    expect(r.dueAtUtc.getTime()).toBe(DUE.getTime());
    expect(fake.requests[0]).toMatchObject({ kind: "event", contract: NAME, contractVersion: "1.0", payload: { orderId: "o-1" }, correlationId: "c-1", causationId: "m-1" });
    expect(fake.requests[0]!.endpoint).toBeUndefined();
  });

  it("command carries the endpoint", async () => {
    const { scheduler, fake } = await started();
    await scheduler.scheduleCommand(NAME, "billing", { orderId: "o" }, DUE);
    expect(fake.requests[0]).toMatchObject({ kind: "command", endpoint: "billing" });
  });

  it("invalid payload is rejected before the provider is called", async () => {
    const { scheduler, fake } = await started();
    await expect(scheduler.scheduleEvent(NAME, { orderId: 5 }, DUE)).rejects.toBeInstanceOf(ContractValidationError);
    for (const bad of [{ orderId: Number.NaN }, { orderId: 1n }, undefined, () => 1])
      await expect(scheduler.scheduleEvent(NAME, bad, DUE)).rejects.toBeInstanceOf(TypeError);
    expect(fake.requests).toEqual([]);
  });

  it("the due time must be a valid Date", async () => {
    const { scheduler, fake } = await started();
    for (const bad of ["2031-01-01T00:00:00Z", 1893456000000, new Date("nope"), null])
      await expect(scheduler.scheduleEvent(NAME, { orderId: "o" }, bad as never)).rejects.toBeInstanceOf(TypeError);
    expect(fake.requests).toEqual([]);
  });

  it("endpoint, idempotency key and ids are validated", async () => {
    const { scheduler, fake } = await started();
    for (const e of ["", "has space", "-leading", "a/b", undefined]) await expect(scheduler.scheduleCommand(NAME, e as never, { orderId: "o" }, DUE)).rejects.toBeInstanceOf(TypeError);
    for (const k of ["", "x".repeat(201), "bad\nkey", 5]) await expect(scheduler.scheduleEvent(NAME, { orderId: "o" }, DUE, { idempotencyKey: k as never })).rejects.toBeInstanceOf(TypeError);
    await expect(scheduler.scheduleEvent(NAME, { orderId: "o" }, DUE, { correlationId: "" })).rejects.toBeInstanceOf(TypeError);
    expect(fake.requests).toEqual([]);
  });

  it("an undeclared contract is refused; declaring after start is refused; versions cannot be mixed", async () => {
    const { scheduler } = await started();
    await expect(scheduler.scheduleEvent("orders.other", {}, DUE)).rejects.toThrow(/not declared/);
    expect(() => scheduler.events("orders.other:1.0")).toThrow(/before start/);
    const s = new Scheduler({ provider: new FakeScheduleProvider() });
    s.events(`${NAME}:1.0`);
    expect(() => s.events(`${NAME}:2.0`)).toThrow();
    expect(() => s.commands(`${NAME}:1.0`, { validate: false })).toThrow(/with and without/);
  });

  it("sub-millisecond precision cannot exist in a Date, so a due time is never rounded early", () => {
    expect(formatInstant(new Date(DUE.getTime() + 1))).toBe("2031-05-06T07:08:09.124Z");
  });
});

describe("idempotency", () => {
  it("same key and content returns the existing schedule; different content conflicts", async () => {
    const { scheduler, fake } = await started();
    const first = await scheduler.scheduleEvent(NAME, { orderId: "o-1" }, DUE, { idempotencyKey: "k" });
    const again = await scheduler.scheduleEvent(NAME, { orderId: "o-1" }, DUE, { idempotencyKey: "k" });
    expect(again).toMatchObject({ outcome: "alreadyExists", id: first.id, messageId: first.messageId });
    expect(fake.requests).toHaveLength(1);
    await expect(scheduler.scheduleEvent(NAME, { orderId: "o-2" }, DUE, { idempotencyKey: "k" })).rejects.toBeInstanceOf(ScheduleConflictError);
    await expect(scheduler.scheduleEvent(NAME, { orderId: "o-1" }, new Date(DUE.getTime() + 1000), { idempotencyKey: "k" })).rejects.toBeInstanceOf(ScheduleConflictError);
  });

  it("payload key order does not matter", async () => {
    const provider = new FakeScheduleProvider();
    const s = new Scheduler({ provider });
    s.events(`${NAME}:1.0`, { validate: false });
    await s.start();
    await s.scheduleEvent(NAME, { a: 1, b: 2 }, DUE, { idempotencyKey: "k" });
    expect((await s.scheduleEvent(NAME, { b: 2, a: 1 }, DUE, { idempotencyKey: "k" })).outcome).toBe("alreadyExists");
  });
});

describe("status, cancel, reschedule", () => {
  it("status never contains the payload; unknown is undefined", async () => {
    const { scheduler } = await started();
    const r = await scheduler.scheduleEvent(NAME, { orderId: "secret" }, DUE);
    const info = await scheduler.getStatus(r.id);
    expect(info).toMatchObject({ status: "scheduled", messageId: r.messageId });
    expect(JSON.stringify(info)).not.toContain("secret");
    expect(await scheduler.getStatus("sch_" + "0".repeat(32))).toBeUndefined();
    await expect(scheduler.getStatus("bad id")).rejects.toBeInstanceOf(TypeError);
  });

  it("cancel outcomes", async () => {
    const { scheduler, fake } = await started();
    const a = await scheduler.scheduleEvent(NAME, { orderId: "a" }, DUE);
    expect(await scheduler.cancel(a.id)).toBe("cancelled");
    expect(await scheduler.cancel(a.id)).toBe("alreadyCancelled");
    const b = await scheduler.scheduleEvent(NAME, { orderId: "b" }, DUE);
    fake.beginDispatch(b.id);
    expect(await scheduler.cancel(b.id)).toBe("tooLate");
    fake.completeDispatch(b.id);
    expect(await scheduler.cancel(b.id)).toBe("tooLate");
    expect(await scheduler.cancel("missing")).toBe("notFound");
  });

  it("reschedule outcomes", async () => {
    const { scheduler, fake } = await started();
    const a = await scheduler.scheduleEvent(NAME, { orderId: "a" }, DUE);
    const later = new Date(DUE.getTime() + 3_600_000);
    expect(await scheduler.reschedule(a.id, later)).toMatchObject({ outcome: "rescheduled", dueAtUtc: later });
    expect((await scheduler.getStatus(a.id))!.dueAtUtc).toEqual(later);
    await expect(scheduler.reschedule(a.id, "2031-01-01" as never)).rejects.toBeInstanceOf(TypeError);
    fake.beginDispatch(a.id);
    expect((await scheduler.reschedule(a.id, later)).outcome).toBe("tooLate");
    const c = await scheduler.scheduleEvent(NAME, { orderId: "c" }, DUE);
    await scheduler.cancel(c.id);
    expect((await scheduler.reschedule(c.id, later)).outcome).toBe("cancelled");
    expect((await scheduler.reschedule("missing", later)).outcome).toBe("notFound");
  });

  it("status tracks dispatch and failure", async () => {
    const { scheduler, fake } = await started();
    const r = await scheduler.scheduleEvent(NAME, { orderId: "a" }, DUE);
    fake.beginDispatch(r.id);
    fake.failDispatch(r.id, "broker nacked");
    expect(await scheduler.getStatus(r.id)).toMatchObject({ status: "scheduled", attempts: 1, lastError: "broker nacked" });
    fake.beginDispatch(r.id);
    fake.completeDispatch(r.id);
    expect((await scheduler.getStatus(r.id))!.status).toBe("dispatched");
    const r2 = await scheduler.scheduleEvent(NAME, { orderId: "b" }, DUE);
    fake.beginDispatch(r2.id);
    fake.failDispatch(r2.id, "gave up", { final: true });
    expect((await scheduler.getStatus(r2.id))!.status).toBe("failed");
  });
});

describe("capabilities", () => {
  const cases: [Partial<SchedulerCapabilities>, (s: Scheduler) => Promise<unknown>, string][] = [
    [{ events: false }, (s) => s.scheduleEvent(NAME, { orderId: "o" }, DUE), "events"],
    [{ commands: false }, (s) => s.scheduleCommand(NAME, "billing", { orderId: "o" }, DUE), "commands"],
    [{ cancel: false }, (s) => s.cancel("sch_x"), "cancel"],
    [{ reschedule: false }, (s) => s.reschedule("sch_x", DUE), "reschedule"],
    [{ idempotentCreate: false }, (s) => s.scheduleEvent(NAME, { orderId: "o" }, DUE, { idempotencyKey: "k" }), "idempotent"],
  ];
  it.each(cases)("unsupported operations fail clearly and change nothing (%o)", async (caps, call, capability) => {
    const fake = new FakeScheduleProvider({ capabilities: { provider: "limited", ...caps } });
    const { scheduler } = await started(fake);
    const err = (await call(scheduler).catch((e) => e)) as SchedulerCapabilityError;
    expect(err).toBeInstanceOf(SchedulerCapabilityError);
    expect(err.provider).toBe("limited");
    expect(err.capability).toContain(capability);
    expect(fake.requests).toEqual([]);
  });

  it("are exposed", async () => {
    const { scheduler } = await started();
    expect(scheduler.capabilities).toMatchObject({ provider: "fake", durable: false });
  });
});

describe("lifecycle", () => {
  it("use before start and after close fails; close is idempotent", async () => {
    const fake = new FakeScheduleProvider();
    const scheduler = new Scheduler({ provider: fake });
    await expect(scheduler.cancel("sch_x")).rejects.toBeInstanceOf(SchedulerNotStartedError);
    await scheduler.start();
    await scheduler.close();
    await scheduler.close();
    expect(fake.closed).toBe(true);
    await expect(scheduler.cancel("sch_x")).rejects.toBeInstanceOf(SchedulerClosedError);
    await expect(scheduler.start()).rejects.toBeInstanceOf(SchedulerClosedError);
  });

  it("close waits for in-flight calls, concurrent closes both wait, new calls are refused", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    class Slow extends FakeScheduleProvider {
      override async cancel() {
        await gate;
        return "cancelled" as const;
      }
    }
    const slow = new Slow();
    const { scheduler } = await started(slow);
    const call = scheduler.cancel("sch_x");
    await Promise.resolve();
    const a = scheduler.close();
    const b = scheduler.close();
    let done = false;
    void Promise.all([a, b]).then(() => (done = true));
    await new Promise((r) => setTimeout(r, 20));
    expect(done).toBe(false);
    expect(slow.closed).toBe(false);
    await expect(scheduler.cancel("sch_y")).rejects.toBeInstanceOf(SchedulerClosedError);
    release();
    expect(await call).toBe("cancelled");
    await Promise.all([a, b]);
    expect(slow.closed).toBe(true);
  });

  it("start without a registry or schema names the missing contract; a failed start closes the provider", async () => {
    const fake = new FakeScheduleProvider();
    const s = new Scheduler({ provider: fake });
    s.events(`${NAME}:1.0`);
    const err = await s.start().catch((e) => e);
    expect(err).toBeInstanceOf(StartupError);
    expect(err.message).toContain(NAME);
    expect(err.message).toContain("validate: false");
    expect(fake.closed).toBe(true);
    await expect(s.start()).rejects.toBeInstanceOf(SchedulerClosedError);
  });

  it("validate: false needs no registry", async () => {
    const s = new Scheduler({ provider: new FakeScheduleProvider() });
    s.events(`${NAME}:1.0`, { validate: false });
    await s.start();
    expect((await s.scheduleEvent(NAME, { anything: true }, DUE)).outcome).toBe("created");
  });

  it("a provider outage surfaces as unavailable and recovers", async () => {
    const { scheduler, fake } = await started();
    fake.failNext = new SchedulerUnavailableError("backend down");
    await expect(scheduler.scheduleEvent(NAME, { orderId: "o" }, DUE)).rejects.toBeInstanceOf(SchedulerUnavailableError);
    expect(fake.requests).toEqual([]);
    await scheduler.scheduleEvent(NAME, { orderId: "o" }, DUE);
  });

  it("an aborted signal stops the call before the provider is touched", async () => {
    const { scheduler, fake } = await started();
    const ac = new AbortController();
    ac.abort();
    await expect(scheduler.scheduleEvent(NAME, { orderId: "o" }, DUE, { signal: ac.signal })).rejects.toMatchObject({ name: "AbortError" });
    await expect(scheduler.cancel("sch_x", { signal: ac.signal })).rejects.toMatchObject({ name: "AbortError" });
    expect(fake.requests).toEqual([]);
  });

  it("supports await using / asyncDispose", async () => {
    const fake = new FakeScheduleProvider();
    const s = new Scheduler({ provider: fake });
    await s.start();
    await s[Symbol.asyncDispose]();
    expect(fake.closed).toBe(true);
  });
});

describe("provider substitution", () => {
  it("a custom provider is usable through the registry, and capabilities gate what is called", async () => {
    const calls: ScheduleRequest[] = [];
    class Recording implements ScheduleProvider {
      readonly capabilities: SchedulerCapabilities = { provider: "recording", events: true, commands: true, cancel: false, reschedule: false, idempotentCreate: true, durable: true, ownerChecks: false };
      async create(request: ScheduleRequest) {
        calls.push(request);
        return new FakeScheduleProvider().create(request);
      }
      async get() { return undefined; }
      async cancel(): Promise<never> { throw new Error("never called: capability says no"); }
      async reschedule(): Promise<never> { throw new Error("never called: capability says no"); }
    }
    registerProvider("recording-test", () => new Recording(), { replace: true });
    const { scheduler } = await started(createProvider("recording-test"));
    await scheduler.scheduleEvent(NAME, { orderId: "o" }, DUE);
    expect(calls).toHaveLength(1);
    await expect(scheduler.cancel("sch_x")).rejects.toBeInstanceOf(SchedulerCapabilityError);
  });

  it("the registry rejects duplicates and unknown names; the scheduler needs a provider", () => {
    expect(() => registerProvider("fake", () => new FakeScheduleProvider())).toThrow(/already registered/);
    expect(() => createProvider("nope")).toThrow(/No scheduling provider/);
    expect(createProvider("fake")).toBeInstanceOf(FakeScheduleProvider);
    expect(() => new Scheduler({ provider: {} as never })).toThrow(TypeError);
  });
});

describe("review fixes", () => {
  it("parseInstant rejects impossible calendar dates", () => {
    for (const bad of ["2030-02-31T00:00:00Z", "2030-13-01T00:00:00Z", "2030-01-01T25:00:00Z", "2030-04-31T00:00:00.000Z"]) expect(() => parseInstant(bad)).toThrow(TypeError);
    expect(parseInstant("2032-02-29T00:00:00Z").toISOString()).toBe("2032-02-29T00:00:00.000Z");
  });

  it("closing while starting wins: the scheduler stays closed and concurrent starts share one open", async () => {
    let opens = 0;
    let release!: () => void;
    class SlowOpen extends FakeScheduleProvider {
      async open() {
        opens++;
        await new Promise<void>((r) => (release = r));
      }
    }
    const fake = new SlowOpen();
    const s = new Scheduler({ provider: fake });
    const a = s.start();
    const b = s.start();
    await new Promise((r) => setTimeout(r, 5));
    const closing = s.close();
    release();
    await expect(a).rejects.toBeInstanceOf(SchedulerClosedError);
    await expect(b).rejects.toBeInstanceOf(SchedulerClosedError);
    await closing;
    expect(opens).toBe(1);
    expect(fake.closed).toBe(true);
    await expect(s.cancel("sch_x")).rejects.toBeInstanceOf(SchedulerClosedError);
  });

  it("a provider whose close fails does not hide the startup error", async () => {
    class Broken extends FakeScheduleProvider {
      async open(): Promise<void> {
        throw new SchedulerUnavailableError("gateway down");
      }
      override async close(): Promise<void> {
        throw new Error("close failed");
      }
    }
    await expect(new Scheduler({ provider: new Broken() }).start()).rejects.toMatchObject({ message: "gateway down" });
  });

  it("start can be aborted while the provider is still opening", async () => {
    class Hangs extends FakeScheduleProvider {
      open() {
        return new Promise<void>(() => {});
      }
    }
    const ac = new AbortController();
    const s = new Scheduler({ provider: new Hangs() });
    const p = s.start({ signal: ac.signal });
    ac.abort();
    await expect(p).rejects.toMatchObject({ name: "AbortError" });
  });

  it("the fake keeps its own copy of dates, and an original create can still be retried after a reschedule", async () => {
    const { scheduler } = await started();
    const due = new Date(DUE.getTime());
    const r = await scheduler.scheduleEvent(NAME, { orderId: "o" }, due, { idempotencyKey: "k" });
    due.setFullYear(2099);
    expect((await scheduler.getStatus(r.id))!.dueAtUtc.getTime()).toBe(DUE.getTime());
    await scheduler.reschedule(r.id, new Date(DUE.getTime() + 60_000));
    expect((await scheduler.scheduleEvent(NAME, { orderId: "o" }, new Date(DUE.getTime()), { idempotencyKey: "k" })).outcome).toBe("alreadyExists");
  });
});
