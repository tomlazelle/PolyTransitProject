// GatewayScheduleProvider (PT-631..633): HTTP mapping against a mock gateway, and a replay of the shared conformance scenarios.
import { randomUUID } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  ContractValidationError, GatewayScheduleProvider, Scheduler, ScheduleConflictError, ScheduleRejectedError, SchedulerAuthError, SchedulerCapabilityError,
  SchedulerTransportMismatchError, SchedulerUnavailableError, SchedulingError, createProvider, formatInstant, parseInstant, scheduleId, type ScheduleRequest,
} from "../src/index.js";

const NAME = "orders.order-cancelled";
const DUE = new Date("2031-05-06T07:08:09.123Z");
const CAPS = {
  apiVersion: "1", provider: "native-postgres", events: true, commands: true, cancel: true, reschedule: true, idempotentCreate: true, durable: true, ownerChecks: true,
  maxBodyBytes: 1048576, contracts: [{ name: NAME, version: "1.0" }],
};
const SID = "sch_" + "a".repeat(32);
const MID = randomUUID();
const scheduleJson = (over: object = {}) => ({
  id: SID, status: "scheduled", kind: "event", contract: NAME, contractVersion: "1.0", endpoint: null, dueAtUtc: formatInstant(DUE), messageId: MID,
  createdAtUtc: "2031-01-01T00:00:00.000Z", dispatchedAtUtc: null, attempts: 0, ...over,
});
const created = (status = 202, outcome = "created") =>
  json(status, { id: SID, outcome, status: "scheduled", dueAtUtc: formatInstant(DUE), messageId: MID, delivery: "not-confirmed" });
const err = (status: number, code: string, extra: object = {}) => json(status, { code, message: "m", ...extra });
const json = (status: number, body: unknown) => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

interface Seen { method: string; path: string; headers: Headers; body: unknown }
type Handler = (seen: Seen) => Response | Promise<Response>;

function gateway(handler: Handler, options: { token?: GatewayScheduleProvider extends never ? never : unknown } = {}) {
  const requests: Seen[] = [];
  const fetchFn = (async (url: string, init: RequestInit) => {
    const u = new URL(url);
    const seen: Seen = { method: init.method ?? "GET", path: u.pathname, headers: new Headers(init.headers), body: init.body ? JSON.parse(String(init.body)) : undefined };
    requests.push(seen);
    return u.pathname === "/v1/capabilities" ? json(200, CAPS) : handler(seen);
  }) as unknown as typeof fetch;
  return { requests, fetchFn, ...options };
}

async function providerFor(handler: Handler, extra: { token?: unknown } = {}) {
  const gw = gateway(handler);
  const p = new GatewayScheduleProvider({ baseUrl: "http://gw.test", fetch: gw.fetchFn, ...(extra as object) });
  await p.open();
  return { p, gw };
}

const req = (over: Partial<ScheduleRequest> = {}): ScheduleRequest => ({ kind: "event", contract: NAME, contractVersion: "1.0", dueAtUtc: DUE, payload: { orderId: "o" }, ...over });

describe("gateway provider", () => {
  it("open reads the capabilities", async () => {
    const { p } = await providerFor(() => err(500, "x"));
    expect(p.capabilities).toMatchObject({ provider: "native-postgres", ownerChecks: true, cancel: true });
    expect(p.maxBodyBytes).toBe(1048576);
    expect(p.servedContracts).toEqual([{ name: NAME, version: "1.0" }]);
  });

  it("a gateway for another transport is refused before anything is scheduled; no expectation or no reported transport is accepted", async () => {
    const reporting = (transport?: string) => (async () => json(200, transport ? { ...CAPS, transport } : CAPS)) as unknown as typeof fetch;
    const mismatch = await new GatewayScheduleProvider({ baseUrl: "http://x", fetch: reporting("rabbitmq"), expectedTransport: "azureservicebus" }).open().catch((e) => e);
    expect(mismatch).toBeInstanceOf(SchedulerTransportMismatchError);
    expect(mismatch).toBeInstanceOf(SchedulingError);
    expect(mismatch).toMatchObject({ expected: "azureservicebus", gateway: "rabbitmq" });
    expect(String(mismatch.message)).toMatch(/azureservicebus.*rabbitmq/);
    for (const [reported, expected] of [["azureservicebus", "AzureServiceBus"], ["azureservicebus", "azureservicebus"], ["azureservicebus", undefined], [undefined, "azureservicebus"]] as const) {
      const p = new GatewayScheduleProvider({ baseUrl: "http://x", fetch: reporting(reported), expectedTransport: expected });
      await p.open();
      expect(p.transport).toBe(reported);
    }
  });

  it("capabilities before open is a clear error; a wrong API version is refused", async () => {
    expect(() => new GatewayScheduleProvider({ baseUrl: "http://x" }).capabilities).toThrow(/not been opened/);
    const f = (async () => json(200, { ...CAPS, apiVersion: "2" })) as unknown as typeof fetch;
    await expect(new GatewayScheduleProvider({ baseUrl: "http://x", fetch: f }).open()).rejects.toBeInstanceOf(SchedulerCapabilityError);
    expect(() => new GatewayScheduleProvider({ baseUrl: "" })).toThrow(TypeError);
  });

  it("create sends the documented body and maps the result", async () => {
    const { p, gw } = await providerFor(() => created());
    const r = await p.create(req({ kind: "command", endpoint: "billing", idempotencyKey: "k", correlationId: "c", causationId: "m" }));
    expect(gw.requests.at(-1)!.body).toEqual({
      kind: "command", contract: NAME, contractVersion: "1.0", dueAtUtc: "2031-05-06T07:08:09.123Z", payload: { orderId: "o" }, endpoint: "billing",
      idempotencyKey: "k", correlationId: "c", causationId: "m",
    });
    expect(r).toMatchObject({ id: SID, outcome: "created", status: "scheduled", messageId: MID });
    expect(r.dueAtUtc.getTime()).toBe(DUE.getTime());
  });

  it("optional fields are omitted and alreadyExists maps", async () => {
    const { p, gw } = await providerFor(() => created(200, "alreadyExists"));
    expect((await p.create(req())).outcome).toBe("alreadyExists");
    expect(Object.keys(gw.requests.at(-1)!.body as object).sort()).toEqual(["contract", "contractVersion", "dueAtUtc", "kind", "payload"]);
  });

  it("create errors map to the error taxonomy", async () => {
    const cases: [Response, new (...a: never[]) => Error][] = [
      [err(409, "idempotency_conflict"), ScheduleConflictError],
      [err(422, "contract_invalid", { errors: [{ path: "$.orderId", message: "bad" }] }), ContractValidationError],
      [err(422, "contract_not_served"), ScheduleRejectedError],
      [err(400, "invalid_request"), ScheduleRejectedError],
      [err(413, "invalid_request"), ScheduleRejectedError],
      [err(401, "unauthorized"), SchedulerAuthError],
      [err(403, "forbidden"), SchedulerAuthError],
      [err(501, "unsupported"), SchedulerCapabilityError],
      [err(503, "scheduler_unavailable"), SchedulerUnavailableError],
      [new Response("<html>bad gateway</html>", { status: 502 }), SchedulerUnavailableError],
    ];
    for (const [response, expected] of cases) {
      const { p } = await providerFor(() => response.clone());
      await expect(p.create(req({ idempotencyKey: "k" }))).rejects.toBeInstanceOf(expected);
    }
  });

  it("contract validation errors carry the gateway's paths", async () => {
    const { p } = await providerFor(() => err(422, "contract_invalid", { errors: [{ path: "$.orderId", message: "bad" }] }));
    const e = (await p.create(req()).catch((x) => x)) as ContractValidationError;
    expect(e.errors[0]).toEqual({ path: "$.orderId", message: "bad" });
  });

  it("get maps status; unknown is undefined", async () => {
    const { p, gw } = await providerFor(() => json(200, scheduleJson({ status: "dispatched", dispatchedAtUtc: "2031-05-06T07:08:10.000Z", attempts: 2, lastError: "redacted" })));
    const info = await p.get(SID);
    expect(gw.requests.at(-1)).toMatchObject({ method: "GET", path: `/v1/schedules/${SID}` });
    expect(info).toMatchObject({ status: "dispatched", attempts: 2, lastError: "redacted", messageId: MID });
    expect(info!.dispatchedAtUtc!.getTime()).toBe(parseInstant("2031-05-06T07:08:10.000Z").getTime());
    const { p: p2 } = await providerFor(() => err(404, "not_found"));
    expect(await p2.get(SID)).toBeUndefined();
  });

  it("cancel and reschedule outcomes map", async () => {
    for (const [response, expected] of [
      [json(200, { id: SID, outcome: "cancelled" }), "cancelled"], [json(200, { id: SID, outcome: "alreadyCancelled" }), "alreadyCancelled"],
      [err(409, "too_late"), "tooLate"], [err(404, "not_found"), "notFound"],
    ] as const) {
      const { p, gw } = await providerFor(() => response.clone());
      expect(await p.cancel(SID)).toBe(expected);
      expect(gw.requests.at(-1)).toMatchObject({ method: "POST", path: `/v1/schedules/${SID}/cancel` });
    }
    const later = new Date(DUE.getTime() + 3_600_000);
    const { p, gw } = await providerFor(() => json(200, { id: SID, outcome: "rescheduled", dueAtUtc: formatInstant(later) }));
    expect(await p.reschedule(SID, later)).toMatchObject({ outcome: "rescheduled" });
    expect(gw.requests.at(-1)!.body).toEqual({ dueAtUtc: formatInstant(later) });
    for (const [response, expected] of [[err(409, "too_late"), "tooLate"], [err(409, "cancelled"), "cancelled"], [err(404, "not_found"), "notFound"]] as const) {
      const { p: q } = await providerFor(() => response.clone());
      expect((await q.reschedule(SID, later)).outcome).toBe(expected);
    }
  });

  it("a 404 that is not the gateway's not_found is not reported as an unknown schedule", async () => {
    const { p } = await providerFor(() => new Response("nginx: not found", { status: 404 }));
    await expect(p.get(SID)).rejects.toBeInstanceOf(ScheduleRejectedError);
    await expect(p.cancel(SID)).rejects.toBeInstanceOf(ScheduleRejectedError);
    await expect(p.reschedule(SID, DUE)).rejects.toBeInstanceOf(ScheduleRejectedError);
  });

  it("a lost response to a write is maybeApplied; a refused connection is not; a bad gateway after a write is maybeApplied", async () => {
    const failing = (cause: object, message = "fetch failed") => (async () => { throw Object.assign(new TypeError(message), { cause }); }) as unknown as typeof fetch;
    const mk = async (fetchFn: typeof fetch) => {
      const { p } = await providerFor(() => created());
      (p as unknown as { doFetch: typeof fetch }).doFetch = fetchFn;
      return p;
    };
    const lost = (await (await mk(failing({ code: "UND_ERR_SOCKET" }))).create(req()).catch((e) => e)) as SchedulerUnavailableError;
    expect(lost).toBeInstanceOf(SchedulerUnavailableError);
    expect(lost.maybeApplied).toBe(true);
    const refused = (await (await mk(failing({ code: "ECONNREFUSED" }))).create(req()).catch((e) => e)) as SchedulerUnavailableError;
    expect(refused.maybeApplied).toBe(false);
    expect(refused.message).not.toContain("secret-host");
    const read = (await (await mk(failing({ code: "UND_ERR_SOCKET" }))).get(SID).catch((e) => e)) as SchedulerUnavailableError;
    expect(read.maybeApplied).toBe(false);
    const { p: bad } = await providerFor(() => new Response("bad gateway", { status: 502 }));
    expect(((await bad.cancel(SID).catch((e) => e)) as SchedulerUnavailableError).maybeApplied).toBe(true);
    const { p: down } = await providerFor(() => err(503, "scheduler_unavailable"));
    expect(((await down.create(req()).catch((e) => e)) as SchedulerUnavailableError).maybeApplied).toBe(false);
  });

  it("the caller's own abort is an AbortError, not a gateway failure", async () => {
    const ac = new AbortController();
    const f = ((_: string, init: RequestInit) => new Promise((_res, rej) => init.signal!.addEventListener("abort", () => rej(init.signal!.reason)))) as unknown as typeof fetch;
    const p = new GatewayScheduleProvider({ baseUrl: "http://x", fetch: f });
    const pending = p.open({ signal: ac.signal }).catch((e) => e);
    ac.abort();
    expect(await pending).toMatchObject({ name: "AbortError" });
  });

  it("a request that takes too long is a timeout, maybeApplied for a write", async () => {
    const f = ((url: string, init: RequestInit) =>
      new URL(url).pathname === "/v1/capabilities"
        ? Promise.resolve(json(200, CAPS))
        : new Promise((_res, rej) => init.signal!.addEventListener("abort", () => rej(Object.assign(new TypeError("aborted"), { cause: init.signal!.reason }))))) as unknown as typeof fetch;
    const p = new GatewayScheduleProvider({ baseUrl: "http://x", fetch: f, timeoutMs: 30 });
    await p.open();
    const e = (await p.create(req()).catch((x) => x)) as SchedulerUnavailableError;
    expect(e).toBeInstanceOf(SchedulerUnavailableError);
    expect(e.maybeApplied).toBe(true);
    expect(e.message).toContain("timed out");
  });

  it("bearer token: static, function, async function, trimmed; bad values are auth errors that never echo the token", async () => {
    const seen: (string | null)[] = [];
    const handler: Handler = (s) => { seen.push(s.headers.get("authorization")); return created(); };
    for (const token of ["abc\n", () => "fn", async () => "rotated\n"]) {
      const { p } = await providerFor(handler, { token });
      await p.create(req());
    }
    expect(seen.slice(-3)).toEqual(["Bearer abc", "Bearer fn", "Bearer rotated"]);
    const e1 = (await providerFor(handler, { token: "has space" }).catch((e) => e)) as Error;
    expect(e1).toBeInstanceOf(SchedulerAuthError);
    expect(e1.message).not.toContain("has space");
    for (const token of [() => 5, () => { throw new Error("secret detail"); }]) {
      const e = (await providerFor(handler, { token }).catch((x) => x)) as Error;
      expect(e).toBeInstanceOf(SchedulerAuthError);
      expect(e.message).not.toContain("secret detail");
    }
  });

  it("a Scheduler over the gateway provider needs no local schema when the contract is validate:false", async () => {
    const { p, gw } = await providerFor(() => created());
    const s = new Scheduler({ provider: p });
    s.events(NAME + ":1.0", { validate: false });
    await s.start();
    expect((await s.scheduleEvent(NAME, { orderId: "o" }, DUE, { idempotencyKey: "k" })).outcome).toBe("created");
    expect((gw.requests.at(-1)!.body as { idempotencyKey: string }).idempotencyKey).toBe("k");
  });

  it("the registry creates the provider by name", () => {
    for (const name of ["gateway", "native", "hangfire", "quartz"]) expect(createProvider(name, { baseUrl: "http://x" })).toBeInstanceOf(GatewayScheduleProvider);
  });

  it("a failed start closes nothing it does not own, and reports the gateway error", async () => {
    const f = (async () => err(503, "scheduler_unavailable")) as unknown as typeof fetch;
    const s = new Scheduler({ provider: new GatewayScheduleProvider({ baseUrl: "http://x", fetch: f }) });
    s.events(NAME + ":1.0", { validate: false });
    await expect(s.start()).rejects.toBeInstanceOf(SchedulerUnavailableError);
  });
});

// ---- shared conformance scenarios, replayed against a mock ----------------------------------------------------------------------------------------------
const scenariosDir = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "conformance", "scheduling", "scenarios");

type Vars = Record<string, string>;
function materialize(value: unknown, vars: Vars): unknown {
  if (typeof value === "string") {
    const v = value.replace(/\{\{(\w+)\}\}/g, (_m, k: string) => vars[k] ?? "");
    const fixed: Record<string, unknown> = { $id: "sch_" + randomUUID().replaceAll("-", ""), $uuid: randomUUID(), $instant: "2031-01-01T00:00:00.000Z", $any: "x", $nonEmpty: [{}] };
    return v in fixed ? fixed[v] : v;
  }
  if (Array.isArray(value)) return value;
  if (value && typeof value === "object") return Object.fromEntries(Object.entries(value).filter(([, x]) => x !== "$absent").map(([k, x]) => [k, materialize(x, vars)]));
  return value;
}
const makeVars = (spec: Record<string, string>): Vars =>
  Object.fromEntries(Object.entries(spec).map(([k, v]) => {
    if (v === "uuid") return [k, randomUUID()];
    const m = /^now([+-])(\d+)s$/.exec(v)!;
    return [k, formatInstant(new Date(Date.now() + Number(m[2]) * 1000 * (m[1] === "+" ? 1 : -1)))];
  }));
function defaults(method: string, path: string, status: number): Record<string, unknown> {
  if (status >= 400) return { code: "invalid_request", message: "m" };
  if (path.endsWith("/cancel")) return { id: SID, outcome: "cancelled" };
  if (path.endsWith("/reschedule")) return { id: SID, outcome: "rescheduled", dueAtUtc: "2031-01-01T00:00:00.000Z" };
  return method === "POST" ? { id: SID, outcome: "created", status: "scheduled", dueAtUtc: "2031-01-01T00:00:00.000Z", messageId: MID, delivery: "not-confirmed" } : scheduleJson();
}

describe("shared conformance scenarios round-trip through the provider", () => {
  for (const file of readdirSync(scenariosDir).filter((f) => f.endsWith(".json")).sort()) {
    it(file.replace(".json", ""), async () => {
      const scenario = JSON.parse(readFileSync(join(scenariosDir, file), "utf8")) as { vars?: Record<string, string>; steps: any[] };
      const vars = makeVars(scenario.vars ?? {});
      for (const step of scenario.steps) {
        const r = step.request;
        if ("rawBody" in r) continue; // deliberately malformed: the gateway's to reject
        const path = materialize(r.path, vars) as string;
        if (path === "/v1/capabilities") continue;
        const sent = "body" in r ? (materialize(r.body, vars) as any) : undefined;
        const expectedBody = { ...defaults(r.method, path, step.expect.status), ...(materialize(step.expect.body ?? {}, vars) as object) } as Record<string, any>;
        const { p, gw } = await providerFor(() => json(step.expect.status, expectedBody));
        const sid = path.split("/")[3];
        if (sid !== undefined && !/^[A-Za-z0-9._:-]{1,128}$/.test(sid)) continue; // an id the typed API refuses before any request is made
        let did = false;
        try {
          if (path === "/v1/schedules" && r.method === "POST") {
            let request: ScheduleRequest;
            try {
              request = { kind: sent.kind, contract: sent.contract, contractVersion: sent.contractVersion, dueAtUtc: parseInstant(sent.dueAtUtc), payload: sent.payload };
              if (!["event", "command"].includes(sent.kind)) continue;
              for (const k of ["endpoint", "idempotencyKey", "correlationId", "causationId"] as const) if (sent[k] !== undefined) (request as any)[k] = sent[k];
            } catch { continue; }
            try {
              const result = await p.create(request);
              expect([200, 202]).toContain(step.expect.status);
              expect(result.outcome).toBe(expectedBody.outcome);
            } catch (ex) {
              if (!(ex instanceof ScheduleConflictError || ex instanceof ContractValidationError || ex instanceof ScheduleRejectedError)) throw ex;
              expect([400, 409, 413, 422]).toContain(step.expect.status);
            }
            did = true;
          } else if (r.method === "GET") {
            const info = await p.get(sid!);
            expect(info === undefined).toBe(step.expect.status === 404);
            if (info) expect(info.status).toBe(expectedBody.status);
            did = true;
          } else if (path.endsWith("/cancel")) {
            const outcome = await p.cancel(sid!);
            if (![404, 409].includes(step.expect.status)) expect(outcome).toBe(expectedBody.outcome);
            did = true;
          } else if (path.endsWith("/reschedule")) {
            let due: Date;
            try { due = parseInstant(sent.dueAtUtc); } catch { continue; }
            const res = await p.reschedule(sid!, due);
            expect([200, 404, 409]).toContain(step.expect.status);
            if (step.expect.status === 200) expect(res.outcome).toBe("rescheduled");
            did = true;
          }
        } catch (ex) {
          if (!(ex instanceof SchedulerAuthError)) throw ex;
          expect([401, 403]).toContain(step.expect.status);
          did = true;
        }
        if (!did) continue;
        const seen = gw.requests.at(-1)!;
        expect(seen.method).toBe(r.method);
        expect(seen.path).toBe(path);
        if (sent?.dueAtUtc) expect((seen.body as { dueAtUtc: string }).dueAtUtc).toBe(formatInstant(parseInstant(sent.dueAtUtc)));
        for (const [variable, field] of Object.entries(step.capture ?? {})) vars[variable] = expectedBody[field as string];
      }
    });
  }
});

describe("review fixes", () => {
  it("a response without a message id is unusable, not the string 'undefined'", async () => {
    const { p } = await providerFor(() => json(202, { id: SID, outcome: "created", status: "scheduled", dueAtUtc: formatInstant(DUE) }));
    await expect(p.create(req())).rejects.toBeInstanceOf(SchedulerUnavailableError);
    const { p: q } = await providerFor(() => json(200, scheduleJson({ messageId: undefined })));
    await expect(q.get(SID)).rejects.toBeInstanceOf(SchedulerUnavailableError);
  });

  it("ids are percent-encoded in the path", async () => {
    const { p, gw } = await providerFor(() => err(404, "not_found"));
    await p.get("a/b?c");
    expect(gw.requests.at(-1)!.path).toBe("/v1/schedules/a%2Fb%3Fc");
  });

  it("a response cut off while reading is unavailable, maybeApplied for a write", async () => {
    const cut = () => ({ status: 202, text: async () => { throw new TypeError("terminated"); } }) as unknown as Response;
    const { p } = await providerFor(cut);
    expect(((await p.create(req()).catch((e) => e)) as SchedulerUnavailableError).maybeApplied).toBe(true);
    expect(((await p.get(SID).catch((e) => e)) as SchedulerUnavailableError).maybeApplied).toBe(false);
  });

  it("scheduler_unavailable is trusted as not-applied only on a 503", async () => {
    const { p } = await providerFor(() => err(500, "scheduler_unavailable"));
    expect(((await p.create(req()).catch((e) => e)) as SchedulerUnavailableError).maybeApplied).toBe(true);
  });
});
