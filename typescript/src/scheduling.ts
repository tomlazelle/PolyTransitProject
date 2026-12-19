// Scheduling the future first delivery of an event or a command (ADR 008, wiki: Scheduling).
//
// This is the portable abstraction only: `Scheduler` (what application code calls), `ScheduleProvider` (what a scheduling backend implements), the value types
// and the error taxonomy, and an in-memory `FakeScheduleProvider` for tests. It stores and times nothing itself. Concrete providers (the HTTP scheduling
// gateway fronting the native, Hangfire or Quartz engines) plug in through the same interface, so application code does not change when the backend does.
//
// Guarantees (the same as the .NET and Python SDKs): the payload is validated against its contract before anything is accepted; due times are UTC instants;
// an accepted schedule is durable in the provider but NOT delivered (`dispatched` means the broker confirmed the publish); delivery is at-least-once with the
// same message id; an unsupported operation throws instead of being approximated; there is no fallback to an immediate publish.
import { createHash, randomUUID } from "node:crypto";
import { ContractIdentity, SchemaValidator, type Contract } from "./contracts.js";
import { ContractValidationError, PolyTransitError, StartupError } from "./errors.js";
import { RegistryClient, type RegistryToken } from "./registry.js";
import { validEndpoint } from "./topology.js";

// ---- identifiers, wire values, results -------------------------------------------------------------------------------------------------------------------

const SCHEDULE_ID = /^[A-Za-z0-9._:-]{1,128}$/;
const INSTANT = /^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-]00:00)$/;

/** Portable, opaque identifier of a schedule: 1-128 characters of `A-Za-z0-9._:-`. Every provider and every language SDK means the same thing by it. */
export type ScheduleId = string & { readonly __scheduleId: unique symbol };

export const isValidScheduleId = (value: unknown): value is ScheduleId => typeof value === "string" && SCHEDULE_ID.test(value);

/** Validates and brands a string. Throws `TypeError` for anything that is not a portable schedule id. */
export function scheduleId(value: string): ScheduleId {
  if (!isValidScheduleId(value)) throw new TypeError("A schedule id is 1-128 characters of A-Z a-z 0-9 . _ : -");
  return value;
}

/** `sch_` followed by 32 hex digits, like the .NET SDK mints. */
export const newScheduleId = (): ScheduleId => scheduleId("sch_" + randomUUID().replaceAll("-", ""));

export type ScheduleKind = "event" | "command";
/** scheduled -> dispatching -> dispatched; scheduled -> cancelled; a failed attempt returns to scheduled (retry) or ends failed. `dispatched` = the broker confirmed the publish. */
export type ScheduleStatus = "scheduled" | "dispatching" | "dispatched" | "cancelled" | "failed";
export type CreateOutcome = "created" | "alreadyExists";
/** `tooLate`: dispatch has begun or finished; nothing was changed and the message may be (or have been) delivered. */
export type CancelOutcome = "cancelled" | "alreadyCancelled" | "tooLate" | "notFound";
export type RescheduleOutcome = "rescheduled" | "tooLate" | "cancelled" | "notFound";

export const SCHEDULE_KINDS: readonly ScheduleKind[] = ["event", "command"];
export const SCHEDULE_STATUSES: readonly ScheduleStatus[] = ["scheduled", "dispatching", "dispatched", "cancelled", "failed"];
export const CREATE_OUTCOMES: readonly CreateOutcome[] = ["created", "alreadyExists"];
export const CANCEL_OUTCOMES: readonly CancelOutcome[] = ["cancelled", "alreadyCancelled", "tooLate", "notFound"];
export const RESCHEDULE_OUTCOMES: readonly RescheduleOutcome[] = ["rescheduled", "tooLate", "cancelled", "notFound"];

/** What a provider can do. An operation it cannot do throws `SchedulerCapabilityError`; it is never approximated or replaced by an immediate publish. */
export interface SchedulerCapabilities {
  provider: string;
  events: boolean;
  commands: boolean;
  cancel: boolean;
  reschedule: boolean;
  idempotentCreate: boolean;
  durable: boolean;
  ownerChecks: boolean;
}

/** A validated request handed to a provider: the payload has already been checked against its contract and is plain JSON data. */
export interface ScheduleRequest {
  kind: ScheduleKind;
  contract: string;
  contractVersion: string;
  /** An instant. Providers send it as `formatInstant(dueAtUtc)`. */
  dueAtUtc: Date;
  payload: unknown;
  endpoint?: string;
  idempotencyKey?: string;
  correlationId?: string;
  causationId?: string;
}

export interface ScheduleResult {
  id: ScheduleId;
  outcome: CreateOutcome;
  status: ScheduleStatus;
  dueAtUtc: Date;
  messageId: string;
}

export interface RescheduleResult {
  outcome: RescheduleOutcome;
  dueAtUtc?: Date;
}

/** A schedule as a provider reports it. Never contains the payload (it may be sensitive and the caller already has it). */
export interface ScheduleInfo {
  id: ScheduleId;
  status: ScheduleStatus;
  kind: ScheduleKind;
  contract: string;
  contractVersion: string;
  endpoint?: string;
  dueAtUtc: Date;
  messageId: string;
  createdAtUtc: Date;
  dispatchedAtUtc?: Date;
  attempts: number;
  lastError?: string;
}

/** Options every call accepts. Aborting before the request is sent means nothing happened; aborting a write after it was sent leaves the outcome unknown. */
export interface CallOptions {
  signal?: AbortSignal;
}

export interface ScheduleOptions extends CallOptions {
  /** 1-200 characters, no control characters. Same key and content: the existing schedule; same key, different content: `ScheduleConflictError`. */
  idempotencyKey?: string;
  correlationId?: string;
  causationId?: string;
}

/** The one wire format for an instant: UTC, millisecond precision, trailing `Z` (`2030-01-01T00:00:00.000Z`). */
export function formatInstant(value: Date): string {
  return requireInstant(value).toISOString();
}

/** Parses an RFC 3339 UTC instant (`Z` or `+00:00`). A local offset or no offset is rejected. Sub-millisecond digits round UP (never early). */
export function parseInstant(text: string): Date {
  if (typeof text !== "string" || !INSTANT.test(text)) throw new TypeError(`'${String(text)}' is not an RFC 3339 instant in UTC (ending in Z or +00:00).`);
  const m = /^(.{19})(?:\.([0-9]+))?/.exec(text)!;
  const fraction = (m[2] ?? "").padEnd(9, "0");
  let ms = Date.parse(`${m[1]}.${fraction.slice(0, 3)}Z`);
  // Date.parse rolls an impossible day (Feb 31) over instead of failing: require the round trip to give the same calendar fields back.
  if (Number.isNaN(ms) || new Date(ms).toISOString().slice(0, 19) !== m[1]) throw new TypeError(`'${text}' is not a valid instant.`);
  if (/[1-9]/.test(fraction.slice(3))) ms += 1;
  return new Date(ms);
}

function requireInstant(value: unknown): Date {
  if (!(value instanceof Date) || Number.isNaN(value.getTime()))
    throw new TypeError("A due time is a valid Date (an absolute instant). Strings and numbers are refused so a schedule never fires at the wrong time.");
  return value;
}

// ---- errors ------------------------------------------------------------------------------------------------------------------------------------------------

/** Base class for scheduling failures. Nothing was scheduled, changed or approximated unless the subclass says otherwise. */
export class SchedulingError extends PolyTransitError {}

/** The idempotency key was already used with different content (contract, payload, endpoint, kind or due time). */
export class ScheduleConflictError extends SchedulingError {
  constructor(readonly idempotencyKey: string) {
    super("This idempotency key was already used with different content.");
  }
}

/** The provider does not support the requested operation; nothing was scheduled or changed. */
export class SchedulerCapabilityError extends SchedulingError {
  constructor(readonly provider: string, readonly capability: string) {
    super(`Scheduler provider '${provider}' does not support ${capability}.`);
  }
}

/** The gateway dispatches to another broker than the one this application uses (`expectedTransport`): scheduled messages would never arrive. Nothing was scheduled. */
export class SchedulerTransportMismatchError extends SchedulingError {
  constructor(readonly expected: string, readonly gateway: string) {
    super(`This application uses the '${expected}' transport but the scheduling gateway dispatches to '${gateway}'. Point the scheduler at a gateway for '${expected}'.`);
  }
}

/**
 * The scheduling backend could not be reached or failed. Publishing and consuming are unaffected. `maybeApplied` is false when the request provably never took
 * effect (not sent, or the backend said it failed before changing anything): the call is safe to repeat. It is true when the outcome is unknown (a timeout or a
 * lost response after the request was sent): the schedule may exist, so repeat a create only with an idempotency key, and check the status before repeating a
 * cancel or reschedule.
 */
export class SchedulerUnavailableError extends SchedulingError {
  constructor(message: string, readonly maybeApplied = false, options?: { cause?: unknown }) {
    super(message, options);
  }
}

/** The backend refused the credentials (not authenticated, or the token lacks the scope, namespace or owner for this operation). */
export class SchedulerAuthError extends SchedulingError {}

/** The backend refused the request as not acceptable (for example the contract is not served by it). `code` is the backend's stable error code; nothing was scheduled. */
export class ScheduleRejectedError extends SchedulingError {
  constructor(readonly code: string, message: string) {
    super(`${code}: ${message}`);
  }
}

/** The scheduler was used before `start()`. */
export class SchedulerNotStartedError extends SchedulingError {}

/** The scheduler was used after `close()`. */
export class SchedulerClosedError extends SchedulingError {}

// ---- provider interface and registry -----------------------------------------------------------------------------------------------------------------

/**
 * What a scheduling backend implements. Providers store and time schedules; validation, instant checks and capability checks happen in `Scheduler` before a
 * provider is called. Implementations throw the `SchedulingError` subclasses above and report races as outcomes (`tooLate`), never as errors.
 */
export interface ScheduleProvider {
  readonly capabilities: SchedulerCapabilities;
  /** Called once by `Scheduler.start`, before any operation: connect, discover capabilities, fail fast on a bad configuration. */
  open?(options?: CallOptions): Promise<void>;
  create(request: ScheduleRequest, options?: CallOptions): Promise<ScheduleResult>;
  /** The schedule, or `undefined` when it does not exist (or is not visible to the caller). */
  get(id: ScheduleId, options?: CallOptions): Promise<ScheduleInfo | undefined>;
  cancel(id: ScheduleId, options?: CallOptions): Promise<CancelOutcome>;
  reschedule(id: ScheduleId, dueAtUtc: Date, options?: CallOptions): Promise<RescheduleResult>;
  /** Releases connections. Called once by `Scheduler.close`, after in-flight calls finished. */
  close?(): Promise<void>;
}

export type ProviderFactory = (settings: Record<string, unknown>) => ScheduleProvider;
const providers = new Map<string, ProviderFactory>();

/** Makes `createProvider(name, settings)` build a provider, so an application can choose its backend by configuration. */
export function registerProvider(name: string, factory: ProviderFactory, options: { replace?: boolean } = {}): void {
  if (!name || typeof name !== "string") throw new TypeError("A provider name is a non-empty string.");
  if (providers.has(name) && !options.replace) throw new Error(`A scheduling provider named '${name}' is already registered.`);
  providers.set(name, factory);
}

export function createProvider(name: string, settings: Record<string, unknown> = {}): ScheduleProvider {
  const factory = providers.get(name);
  if (!factory) throw new Error(`No scheduling provider named '${name}' is registered (known: ${[...providers.keys()].sort().join(", ") || "none"}).`);
  return factory(settings);
}

// ---- the scheduler ------------------------------------------------------------------------------------------------------------------------------------

export interface SchedulerOptions {
  provider: ScheduleProvider;
  /** Where payload schemas come from. Not needed when every contract is declared `validate: false` (the backend validates) or `schemas` has them. */
  registryUrl?: string;
  registryToken?: RegistryToken;
  /** Schemas by `name:version`, for tests and offline use. */
  schemas?: Record<string, object>;
}

/**
 * Schedules events and commands through a `ScheduleProvider`.
 *
 * ```ts
 * const scheduler = new Scheduler({ provider, registryUrl: "http://localhost:5050" });
 * scheduler.events("orders.order-cancelled:1.0");
 * await scheduler.start();
 * const r = await scheduler.scheduleEvent("orders.order-cancelled", { ... }, new Date(Date.now() + 3_600_000), { idempotencyKey: "cancel:42" });
 * await scheduler.close();
 * ```
 *
 * Contracts are declared before `start()`; `start()` loads them from the registry (or from `schemas`) so every payload is validated before anything is accepted,
 * exactly as `Messaging.publish` does. Scheduling is separate from consuming: a scheduled message is delivered once, later, by the backend; consumer retry and
 * backoff are unrelated.
 */
export class Scheduler {
  private readonly provider: ScheduleProvider;
  private readonly eventContracts = new Map<string, ContractIdentity>();
  private readonly commandContracts = new Map<string, ContractIdentity>();
  private readonly validate = new Map<string, boolean>();
  private readonly contracts = new Map<string, Contract>();
  private state: "new" | "started" | "closed" = "new";
  private inflight = 0;
  private idle?: () => void;
  private closing?: Promise<void>;
  private starting?: Promise<void>;

  constructor(private readonly options: SchedulerOptions) {
    if (!options || typeof options.provider?.create !== "function") throw new TypeError("options.provider must be a ScheduleProvider.");
    this.provider = options.provider;
  }

  get capabilities(): SchedulerCapabilities {
    return this.provider.capabilities;
  }

  /** Declare an event contract (`name:version`) this application schedules. `validate: false` skips the local schema check and needs no registry: use it only when the backend validates (the scheduling gateway always does). */
  events(contract: string, options: { validate?: boolean } = {}): void {
    this.declare(this.eventContracts, contract, options.validate ?? true);
  }

  /** Declare a command contract (`name:version`) this application schedules to a named endpoint. */
  commands(contract: string, options: { validate?: boolean } = {}): void {
    this.declare(this.commandContracts, contract, options.validate ?? true);
  }

  private declare(target: Map<string, ContractIdentity>, contract: string, validate: boolean): void {
    if (this.state !== "new") throw new SchedulingError("Contracts are declared before start().");
    const id = ContractIdentity.parse(contract);
    const existing = target.get(id.name);
    if (existing && !existing.equals(id)) throw new Error(`${id.name} is already declared as version ${existing.version}.`);
    const key = id.toString();
    if (this.validate.has(key) && this.validate.get(key) !== validate)
      throw new Error(`${key} is declared both with and without local validation; declare it the same way everywhere.`);
    this.validate.set(key, validate);
    target.set(id.name, id);
  }

  /** Loads and compiles the declared contracts and opens the provider. Fails with `StartupError` naming each contract that is missing or invalid. A failed start is final. */
  start(options: CallOptions = {}): Promise<void> {
    if (this.state === "closed") return Promise.reject(new SchedulerClosedError("This scheduler was closed; create a new one."));
    if (this.state === "started") return Promise.resolve();
    this.starting ??= this.doStart(options);
    return this.starting;
  }

  private async doStart(options: CallOptions): Promise<void> {
    try {
      await this.load(options);
      await raceAbort(this.provider.open?.(options) ?? Promise.resolve(), options.signal);
      if (this.state === "closed") throw new SchedulerClosedError("The scheduler was closed while it was starting.");
      this.state = "started";
    } catch (ex) {
      if (this.state !== "closed") {
        this.state = "closed"; // release the provider's connections; build a new Scheduler to retry
        this.closing = (this.provider.close?.() ?? Promise.resolve()).catch(() => undefined); // the startup error below is the one the caller needs
        await this.closing;
      } // else close() was called while starting; it closes the provider itself, after this start settled
      throw ex;
    }
  }

  private async load(options: CallOptions): Promise<void> {
    const wanted = [...this.eventContracts.values(), ...this.commandContracts.values()];
    const problems: string[] = [];
    const registry = this.options.registryUrl ? new RegistryClient(this.options.registryUrl, undefined, this.options.registryToken) : undefined;
    for (const id of wanted) {
      options.signal?.throwIfAborted();
      const key = id.toString();
      if (this.contracts.has(key)) continue;
      if (this.validate.get(key) === false) {
        this.contracts.set(key, { identity: id, hash: "", validator: new SchemaValidator({}) }); // the backend validates
        continue;
      }
      try {
        const local = this.options.schemas?.[key];
        if (local) this.contracts.set(key, { identity: id, hash: "", validator: new SchemaValidator(local) });
        else if (registry) {
          const body = await raceAbort(registry.get(id), options.signal);
          this.contracts.set(key, { identity: id, hash: body.hash, validator: new SchemaValidator(body.schema) });
        } else problems.push(`Contract ${key} needs a registry to validate against: pass registryUrl (or schemas), or declare it with validate: false.`);
      } catch (ex) {
        problems.push(ex instanceof StartupError ? ex.message : `Contract ${key} came back unusable (${(ex as Error).message}).`);
      }
    }
    if (problems.length) throw new StartupError("Scheduler startup failed:\n  - " + problems.join("\n  - "));
  }

  /** Stops accepting calls, waits for the ones in flight, then closes the provider. Safe to call more than once, concurrently too. */
  close(): Promise<void> {
    if (this.state !== "closed") {
      this.state = "closed";
      this.closing = (async () => {
        await this.starting?.catch(() => undefined);
        if (this.inflight > 0) await new Promise<void>((resolve) => (this.idle = resolve));
        await this.provider.close?.();
      })();
    }
    return this.closing ?? Promise.resolve();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  private async run<T>(call: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    if (this.state === "new") throw new SchedulerNotStartedError("The scheduler is not started: call start() first.");
    if (this.state === "closed") throw new SchedulerClosedError("The scheduler is closed.");
    signal?.throwIfAborted();
    this.inflight++;
    try {
      return await call();
    } finally {
      if (--this.inflight === 0) this.idle?.();
    }
  }

  private require(supported: boolean, capability: string): void {
    if (!supported) throw new SchedulerCapabilityError(this.provider.capabilities.provider, capability);
  }

  /** Publishes `payload` as an event no earlier than `dueAtUtc`. A past instant is accepted and dispatched as soon as possible. */
  scheduleEvent(contract: string, payload: unknown, dueAtUtc: Date, options: ScheduleOptions = {}): Promise<ScheduleResult> {
    return this.create("event", contract, undefined, payload, dueAtUtc, options);
  }

  /** Sends `payload` as a command to `endpoint` no earlier than `dueAtUtc`. */
  scheduleCommand(contract: string, endpoint: string, payload: unknown, dueAtUtc: Date, options: ScheduleOptions = {}): Promise<ScheduleResult> {
    if (!validEndpoint(endpoint))
      return Promise.reject(new TypeError(`'${String(endpoint)}' is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit.`));
    return this.create("command", contract, endpoint, payload, dueAtUtc, options);
  }

  private create(kind: ScheduleKind, contract: string, endpoint: string | undefined, payload: unknown, dueAtUtc: Date, o: ScheduleOptions): Promise<ScheduleResult> {
    return this.run(async () => {
      const caps = this.provider.capabilities;
      this.require(kind === "event" ? caps.events : caps.commands, kind === "event" ? "scheduling events" : "scheduling commands");
      const due = requireInstant(dueAtUtc);
      if (o.idempotencyKey !== undefined) {
        this.require(caps.idempotentCreate, "idempotent creation");
        if (typeof o.idempotencyKey !== "string" || o.idempotencyKey.length < 1 || o.idempotencyKey.length > 200 || /[\x00-\x1f\x7f]/.test(o.idempotencyKey))
          throw new TypeError("An idempotency key is 1-200 characters with no control characters.");
      }
      for (const [name, value] of [["correlationId", o.correlationId], ["causationId", o.causationId]] as const)
        if (value !== undefined && (typeof value !== "string" || value.length < 1 || value.length > 200)) throw new TypeError(`${name} is 1-200 characters.`);
      const declared = (kind === "event" ? this.eventContracts : this.commandContracts).get(contract);
      if (!declared) throw new Error(`${contract} is not declared for scheduling as ${kind}s. Call ${kind}s('${contract}:<version>').`);
      const wire = toJson(payload); // validate exactly the JSON that will be sent, before anything is accepted
      const errors = this.contracts.get(declared.toString())!.validator.validate(wire);
      if (errors.length) throw new ContractValidationError(declared.toString(), errors);
      const request: ScheduleRequest = { kind, contract: declared.name, contractVersion: declared.version, dueAtUtc: due, payload: wire };
      if (endpoint !== undefined) request.endpoint = endpoint;
      if (o.idempotencyKey !== undefined) request.idempotencyKey = o.idempotencyKey;
      if (o.correlationId !== undefined) request.correlationId = o.correlationId;
      if (o.causationId !== undefined) request.causationId = o.causationId;
      return this.provider.create(request, { signal: o.signal });
    }, o.signal);
  }

  /** The schedule, or `undefined` when it does not exist (or is not visible to the caller). Never contains the payload. */
  getStatus(id: string, options: CallOptions = {}): Promise<ScheduleInfo | undefined> {
    return this.run(() => this.provider.get(scheduleId(id), options), options.signal);
  }

  /** Cancels a schedule that has not begun dispatching. Returns `tooLate` otherwise; a race is never an error. */
  cancel(id: string, options: CallOptions = {}): Promise<CancelOutcome> {
    return this.run(async () => {
      this.require(this.provider.capabilities.cancel, "cancel");
      return this.provider.cancel(scheduleId(id), options);
    }, options.signal);
  }

  /** Moves a schedule that has not begun dispatching to a new instant. The message content is unchanged. */
  reschedule(id: string, dueAtUtc: Date, options: CallOptions = {}): Promise<RescheduleResult> {
    return this.run(async () => {
      this.require(this.provider.capabilities.reschedule, "reschedule");
      return this.provider.reschedule(scheduleId(id), requireInstant(dueAtUtc), options);
    }, options.signal);
  }
}

/** Rejects as soon as the signal aborts, even if `work` (a fetch that takes no signal) is still pending. */
function raceAbort<T>(work: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return work;
  signal.throwIfAborted();
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason);
    signal.addEventListener("abort", onAbort, { once: true });
    work.then(resolve, reject).finally(() => signal.removeEventListener("abort", onAbort));
  });
}

/** The JSON that will be sent: rejects `NaN`/`Infinity` (JSON.stringify would silently turn them into null) and anything not representable. */
function toJson(payload: unknown): unknown {
  let text: string | undefined;
  try {
    text = JSON.stringify(payload, (_key, value: unknown) => {
      if (typeof value === "number" && !Number.isFinite(value)) throw new TypeError("the payload contains a non-finite number");
      return value;
    });
  } catch (ex) {
    throw new TypeError(`The payload is not JSON-serializable: ${(ex as Error).message}`);
  }
  if (text === undefined) throw new TypeError("The payload is not JSON-serializable: it has no JSON form.");
  return JSON.parse(text);
}

// ---- an in-memory provider for tests ----------------------------------------------------------------------------------------------------------------

interface FakeRecord {
  id: ScheduleId;
  request: ScheduleRequest;
  messageId: string;
  createdAt: Date;
  status: ScheduleStatus;
  dueAt: Date;
  dispatchedAt?: Date;
  attempts: number;
  lastError?: string;
  fingerprint: string;
}

const stable = (value: unknown): string =>
  JSON.stringify(value, (_k, v: unknown) =>
    v && typeof v === "object" && !Array.isArray(v) ? Object.fromEntries(Object.entries(v as object).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) : v);

/**
 * An in-memory provider with the real outcomes and races, driven by hand: nothing is dispatched until a test calls `beginDispatch`, `completeDispatch` or
 * `failDispatch`. Not durable (`capabilities.durable` is false).
 */
export class FakeScheduleProvider implements ScheduleProvider {
  readonly capabilities: SchedulerCapabilities;
  readonly requests: ScheduleRequest[] = [];
  closed = false;
  /** The next call throws this, once. */
  failNext?: SchedulingError;
  private readonly records = new Map<string, FakeRecord>();
  private readonly keys = new Map<string, string>();

  constructor(options: { capabilities?: Partial<SchedulerCapabilities>; clock?: () => Date } = {}) {
    this.capabilities = {
      provider: "fake", events: true, commands: true, cancel: true, reschedule: true, idempotentCreate: true, durable: false, ownerChecks: false,
      ...options.capabilities,
    };
    this.clock = options.clock ?? (() => new Date());
  }
  private readonly clock: () => Date;

  private check(options?: CallOptions): void {
    options?.signal?.throwIfAborted();
    if (this.closed) throw new SchedulerUnavailableError("The fake provider is closed.");
    if (this.failNext) {
      const error = this.failNext;
      this.failNext = undefined;
      throw error;
    }
  }

  async create(request: ScheduleRequest, options?: CallOptions): Promise<ScheduleResult> {
    this.check(options);
    const fingerprint = createHash("sha256")
      .update(stable([request.kind, request.contract, request.contractVersion, request.endpoint ?? null, formatInstant(request.dueAtUtc), request.payload]))
      .digest("hex");
    if (request.idempotencyKey !== undefined) {
      const existing = this.keys.get(request.idempotencyKey);
      if (existing) {
        const r = this.records.get(existing)!;
        if (r.fingerprint !== fingerprint) throw new ScheduleConflictError(request.idempotencyKey);
        return { id: r.id, outcome: "alreadyExists", status: r.status, dueAtUtc: new Date(r.dueAt.getTime()), messageId: r.messageId };
      }
    }
    const r: FakeRecord = { id: newScheduleId(), request, messageId: randomUUID(), createdAt: this.clock(), status: "scheduled", dueAt: new Date(request.dueAtUtc.getTime()), attempts: 0, fingerprint };
    this.records.set(r.id, r);
    if (request.idempotencyKey !== undefined) this.keys.set(request.idempotencyKey, r.id);
    this.requests.push(request);
    return { id: r.id, outcome: "created", status: r.status, dueAtUtc: new Date(r.dueAt.getTime()), messageId: r.messageId };
  }

  async get(id: ScheduleId, options?: CallOptions): Promise<ScheduleInfo | undefined> {
    this.check(options);
    const r = this.records.get(id);
    if (!r) return undefined;
    const q = r.request;
    const info: ScheduleInfo = {
      id: r.id, status: r.status, kind: q.kind, contract: q.contract, contractVersion: q.contractVersion, dueAtUtc: new Date(r.dueAt.getTime()), messageId: r.messageId,
      createdAtUtc: new Date(r.createdAt.getTime()), attempts: r.attempts,
    };
    if (q.endpoint !== undefined) info.endpoint = q.endpoint;
    if (r.dispatchedAt) info.dispatchedAtUtc = new Date(r.dispatchedAt.getTime());
    if (r.lastError !== undefined) info.lastError = r.lastError;
    return info;
  }

  async cancel(id: ScheduleId, options?: CallOptions): Promise<CancelOutcome> {
    this.check(options);
    const r = this.records.get(id);
    if (!r) return "notFound";
    if (r.status === "cancelled") return "alreadyCancelled";
    if (r.status !== "scheduled") return "tooLate";
    r.status = "cancelled";
    return "cancelled";
  }

  async reschedule(id: ScheduleId, dueAtUtc: Date, options?: CallOptions): Promise<RescheduleResult> {
    this.check(options);
    const r = this.records.get(id);
    if (!r) return { outcome: "notFound" };
    if (r.status === "cancelled") return { outcome: "cancelled" };
    if (r.status !== "scheduled") return { outcome: "tooLate" };
    r.dueAt = new Date(dueAtUtc.getTime());
    return { outcome: "rescheduled", dueAtUtc: new Date(dueAtUtc.getTime()) };
  }

  async close(): Promise<void> {
    this.closed = true;
  }

  // -- test controls: what a real backend's worker does --------------------------------------------------------------------------------------------------
  /** A worker claims the schedule: from now on cancel and reschedule answer `tooLate`. */
  beginDispatch(id: string): void {
    const r = this.record(id);
    if (r.status !== "scheduled") throw new Error(`${id} is ${r.status}, not scheduled`);
    r.status = "dispatching";
    r.attempts++;
  }

  completeDispatch(id: string): void {
    const r = this.record(id);
    r.status = "dispatched";
    r.dispatchedAt = this.clock();
  }

  failDispatch(id: string, error: string, options: { final?: boolean } = {}): void {
    const r = this.record(id);
    r.status = options.final ? "failed" : "scheduled";
    r.lastError = error;
  }

  private record(id: string): FakeRecord {
    const r = this.records.get(id);
    if (!r) throw new Error(`No schedule ${id}`);
    return r;
  }
}

registerProvider("fake", (settings) => new FakeScheduleProvider(settings as ConstructorParameters<typeof FakeScheduleProvider>[0]));
