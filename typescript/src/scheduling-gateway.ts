// A `ScheduleProvider` that talks to the PolyTransit scheduling gateway (HTTP/JSON API v1, ADR 012, wiki: Scheduling).
//
// The gateway fronts the first-party PostgreSQL scheduler (`Gateway:Backend=postgres`, PT-631), Hangfire (PT-632) or Quartz (PT-633); this one client works with
// all three, because the semantics (outcomes, races, idempotency, at-least-once) are the gateway's, not the engine's. It stores nothing itself and never publishes
// to the broker: if the gateway is down only scheduling calls fail, and nothing is dispatched early or immediately.
import { ContractValidationError, type ValidationError } from "./errors.js";
import type { RegistryToken } from "./registry.js";
import {
  CANCEL_OUTCOMES, CREATE_OUTCOMES, RESCHEDULE_OUTCOMES, SCHEDULE_KINDS, SCHEDULE_STATUSES, ScheduleConflictError, ScheduleRejectedError, SchedulerAuthError,
  SchedulerCapabilityError, SchedulerTransportMismatchError, SchedulerUnavailableError, SchedulingError, formatInstant, parseInstant, registerProvider, scheduleId,
  type CallOptions, type CancelOutcome, type RescheduleResult, type ScheduleInfo, type ScheduleProvider, type ScheduleRequest, type ScheduleResult,
  type SchedulerCapabilities,
} from "./scheduling.js";

const API_VERSION = "1";
/** Errors that mean the request never reached the gateway (connect phase). Anything else after the request left may have been applied. */
const NOT_SENT = new Set(["ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN", "ENETUNREACH", "EHOSTUNREACH", "ERR_INVALID_URL", "UND_ERR_CONNECT_TIMEOUT"]);

export interface GatewayScheduleProviderOptions {
  baseUrl: string;
  /** A bearer token, or a (sync or async) function called before every request so a rotated token is picked up. Never logged or put in an error. */
  token?: RegistryToken;
  timeoutMs?: number;
  /**
   * The transport of the adapter your application uses (`"rabbitmq"`, `"azureservicebus"` or `"awssnssqs"`). When the gateway reports another one, `open()` refuses it with
   * `SchedulerTransportMismatchError`; a gateway that reports none (an older one) is accepted.
   */
  expectedTransport?: string;
  /** For tests; defaults to the global `fetch`. */
  fetch?: typeof fetch;
}

type Json = Record<string, unknown>;

const isRecord = (v: unknown): v is Json => typeof v === "object" && v !== null && !Array.isArray(v);
const codeOf = (data: unknown): string => (isRecord(data) && typeof data.code === "string" ? data.code : "");
const messageOf = (data: unknown): string => (isRecord(data) && typeof data.message === "string" ? data.message : "");

function text(value: unknown, what: string): string {
  if (typeof value !== "string" || value === "") throw new Error(`missing ${what}`);
  return value;
}

function oneOf<T extends string>(allowed: readonly T[], value: unknown, what: string): T {
  if (typeof value !== "string" || !allowed.includes(value as T)) throw new Error(`unexpected ${what} '${String(value)}'`);
  return value as T;
}

export class GatewayScheduleProvider implements ScheduleProvider {
  private caps?: SchedulerCapabilities;
  private readonly base: string;
  private readonly timeoutMs: number;
  private readonly doFetch: typeof fetch;
  /** From `GET /v1/capabilities`, after `open()`. */
  maxBodyBytes?: number;
  /** The broker the gateway dispatches to, when it reports one. */
  transport?: string;
  servedContracts: { name: string; version: string }[] = [];

  constructor(private readonly options: GatewayScheduleProviderOptions) {
    if (!options?.baseUrl) throw new TypeError("baseUrl is required.");
    this.base = options.baseUrl.replace(/\/+$/, "");
    this.timeoutMs = options.timeoutMs ?? 10_000;
    this.doFetch = options.fetch ?? fetch;
  }

  get capabilities(): SchedulerCapabilities {
    if (!this.caps) throw new SchedulingError("The gateway provider has not been opened: start the Scheduler (or await provider.open()) first.");
    return this.caps;
  }

  async open(options: CallOptions = {}): Promise<void> {
    const { status, data } = await this.send("GET", "/v1/capabilities", undefined, options);
    if (status !== 200 || !isRecord(data)) throw this.error(status, data);
    if (data.apiVersion !== API_VERSION)
      throw new SchedulerCapabilityError(String(data.provider ?? "gateway"), `API version '${String(data.apiVersion)}' (this client speaks ${API_VERSION})`);
    this.transport = typeof data.transport === "string" ? data.transport : undefined;
    if (this.options.expectedTransport !== undefined && this.transport !== undefined && this.transport.toLowerCase() !== this.options.expectedTransport.trim().toLowerCase())
      throw new SchedulerTransportMismatchError(this.options.expectedTransport, this.transport);
    this.caps = {
      provider: String(data.provider ?? "gateway"), events: data.events === true, commands: data.commands === true, cancel: data.cancel === true,
      reschedule: data.reschedule === true, idempotentCreate: data.idempotentCreate === true, durable: data.durable === true, ownerChecks: data.ownerChecks === true,
    };
    if (typeof data.maxBodyBytes === "number") this.maxBodyBytes = data.maxBodyBytes;
    this.servedContracts = Array.isArray(data.contracts)
      ? data.contracts.filter((c): c is { name: string; version: string } => isRecord(c) && typeof c.name === "string" && typeof c.version === "string")
      : [];
  }

  async create(request: ScheduleRequest, options: CallOptions = {}): Promise<ScheduleResult> {
    const body: Json = {
      kind: request.kind, contract: request.contract, contractVersion: request.contractVersion, dueAtUtc: formatInstant(request.dueAtUtc), payload: request.payload,
    };
    if (request.endpoint !== undefined) body.endpoint = request.endpoint;
    if (request.idempotencyKey !== undefined) body.idempotencyKey = request.idempotencyKey;
    if (request.correlationId !== undefined) body.correlationId = request.correlationId;
    if (request.causationId !== undefined) body.causationId = request.causationId;
    const { status, data } = await this.send("POST", "/v1/schedules", body, options);
    if ((status === 200 || status === 202) && isRecord(data)) {
      try {
        return {
          id: scheduleId(String(data.id)), outcome: oneOf(CREATE_OUTCOMES, data.outcome, "outcome"), status: oneOf(SCHEDULE_STATUSES, data.status, "status"),
          dueAtUtc: parseInstant(String(data.dueAtUtc)), messageId: text(data.messageId, "messageId"),
        };
      } catch (ex) {
        throw new SchedulerUnavailableError(`The scheduling gateway returned an unreadable create response: ${(ex as Error).message}`, true, { cause: ex });
      }
    }
    const code = codeOf(data);
    if (status === 409 && code === "idempotency_conflict") throw new ScheduleConflictError(request.idempotencyKey ?? "");
    if (status === 422 && code === "contract_invalid") throw new ContractValidationError(`${request.contract}:${request.contractVersion}`, validationErrors(data));
    throw this.error(status, data, true);
  }

  async get(id: string, options: CallOptions = {}): Promise<ScheduleInfo | undefined> {
    const { status, data } = await this.send("GET", `/v1/schedules/${encodeURIComponent(id)}`, undefined, options);
    if (status === 404 && codeOf(data) === "not_found") return undefined;
    if (status !== 200 || !isRecord(data)) throw this.error(status, data);
    try {
      const info: ScheduleInfo = {
        id: scheduleId(String(data.id)), status: oneOf(SCHEDULE_STATUSES, data.status, "status"), kind: oneOf(SCHEDULE_KINDS, data.kind, "kind"),
        contract: text(data.contract, "contract"), contractVersion: text(data.contractVersion, "contractVersion"), dueAtUtc: parseInstant(String(data.dueAtUtc)),
        messageId: text(data.messageId, "messageId"),
        createdAtUtc: parseInstant(String(data.createdAtUtc)), attempts: typeof data.attempts === "number" ? data.attempts : 0,
      };
      if (typeof data.endpoint === "string") info.endpoint = data.endpoint;
      if (typeof data.dispatchedAtUtc === "string") info.dispatchedAtUtc = parseInstant(data.dispatchedAtUtc);
      if (typeof data.lastError === "string") info.lastError = data.lastError;
      return info;
    } catch (ex) {
      throw new SchedulerUnavailableError(`The scheduling gateway returned an unreadable status response: ${(ex as Error).message}`, false, { cause: ex });
    }
  }

  async cancel(id: string, options: CallOptions = {}): Promise<CancelOutcome> {
    const { status, data } = await this.send("POST", `/v1/schedules/${encodeURIComponent(id)}/cancel`, undefined, options);
    if (status === 200 && isRecord(data)) {
      try {
        return oneOf(CANCEL_OUTCOMES, data.outcome, "outcome");
      } catch (ex) {
        throw new SchedulerUnavailableError(`The scheduling gateway returned an unreadable cancel response: ${(ex as Error).message}`, true, { cause: ex });
      }
    }
    if (status === 404 && codeOf(data) === "not_found") return "notFound";
    if (status === 409 && codeOf(data) === "too_late") return "tooLate";
    throw this.error(status, data, true);
  }

  async reschedule(id: string, dueAtUtc: Date, options: CallOptions = {}): Promise<RescheduleResult> {
    const { status, data } = await this.send("POST", `/v1/schedules/${encodeURIComponent(id)}/reschedule`, { dueAtUtc: formatInstant(dueAtUtc) }, options);
    if (status === 200 && isRecord(data)) {
      try {
        return { outcome: oneOf(RESCHEDULE_OUTCOMES, data.outcome, "outcome"), dueAtUtc: parseInstant(String(data.dueAtUtc)) };
      } catch (ex) {
        throw new SchedulerUnavailableError(`The scheduling gateway returned an unreadable reschedule response: ${(ex as Error).message}`, true, { cause: ex });
      }
    }
    const code = codeOf(data);
    if (status === 404 && code === "not_found") return { outcome: "notFound" };
    if (status === 409 && code === "too_late") return { outcome: "tooLate" };
    if (status === 409 && code === "cancelled") return { outcome: "cancelled" };
    throw this.error(status, data, true);
  }

  // -- plumbing -------------------------------------------------------------------------------------------------------------------------------------------
  private async send(method: string, path: string, body: unknown, options: CallOptions): Promise<{ status: number; data: unknown }> {
    const headers: Record<string, string> = { accept: "application/json" };
    let token: string | undefined;
    try {
      token = typeof this.options.token === "function" ? await this.options.token() : this.options.token;
    } catch (ex) {
      throw new SchedulerAuthError(`The scheduling token callback failed (${(ex as Error).name}).`, { cause: ex });
    }
    if (token !== undefined && typeof token !== "string") throw new SchedulerAuthError("The scheduling token must be a string (or a function returning one).");
    token = token?.trim();
    if (token) {
      // Checked here so fetch never sees (and reports) a bad value: the message must not contain the token.
      if (!/^[\x21-\x7e]+$/.test(token)) throw new SchedulerAuthError("The configured scheduling token contains whitespace or non-ASCII characters and is not a valid bearer token.");
      headers.authorization = `Bearer ${token}`;
    }
    if (body !== undefined) headers["content-type"] = "application/json";
    const timeout = AbortSignal.timeout(this.timeoutMs);
    const signal = options.signal ? AbortSignal.any([options.signal, timeout]) : timeout;
    const write = method !== "GET";
    let res: Response;
    try {
      res = await this.doFetch(`${this.base}${path}`, { method, headers, signal, ...(body !== undefined ? { body: JSON.stringify(body) } : {}) });
    } catch (ex) {
      if (options.signal?.aborted) throw options.signal.reason ?? ex; // the caller's own abort: an AbortError, not a gateway failure
      const code = String(((ex as { cause?: { code?: unknown } }).cause)?.code ?? "");
      if (NOT_SENT.has(code)) throw new SchedulerUnavailableError(`The scheduling gateway is unreachable (${code}); the request was not sent.`, false, { cause: ex });
      const what = timeout.aborted ? "timed out" : "did not answer";
      throw new SchedulerUnavailableError(
        `The scheduling gateway ${what}${write ? "; the request may have been applied" : ""}.`, write, { cause: ex }); // the outcome of a write is unknown
    }
    let text: string;
    try {
      text = await res.text();
    } catch (ex) {
      if (options.signal?.aborted) throw options.signal.reason ?? ex;
      // The answer was cut off after the gateway began to send it: for a write the request was received and may have been applied.
      throw new SchedulerUnavailableError(`The scheduling gateway's response was cut off${write ? "; the request may have been applied" : ""}.`, write, { cause: ex });
    }
    let data: unknown;
    try {
      data = text ? JSON.parse(text) : undefined;
    } catch {
      data = undefined; // not JSON (an HTML error page from a proxy): the status alone decides
    }
    return { status: res.status, data };
  }

  private error(status: number, data: unknown, write = false): SchedulingError {
    const code = codeOf(data);
    const message = messageOf(data);
    if (status === 401 || status === 403) return new SchedulerAuthError(`The scheduling gateway refused the request (HTTP ${status}${code ? ", " + code : ""}): ${message}`);
    if (status === 501 || code === "unsupported") return new SchedulerCapabilityError("gateway", message || "this operation");
    if ([400, 413, 422].includes(status) || ["invalid_request", "contract_not_served", "contract_invalid"].includes(code)) return new ScheduleRejectedError(code || `http_${status}`, message);
    if (status === 404) return new ScheduleRejectedError(code || "not_found", message || "not found");
    const detail = `HTTP ${status}${code ? ", " + code : ""}`;
    if ((status === 503 && code === "scheduler_unavailable") || !write) return new SchedulerUnavailableError(`The scheduling gateway failed (${detail}); nothing was changed.`);
    return new SchedulerUnavailableError(`The scheduling gateway failed (${detail}); the request may have been applied.`, true);
  }
}

function validationErrors(data: unknown): ValidationError[] {
  const items = isRecord(data) && Array.isArray(data.errors) ? data.errors : [];
  const out = items.filter(isRecord).map((e) => ({ path: String(e.path ?? "$"), message: String(e.message ?? "") }));
  return out.length ? out : [{ path: "$", message: messageOf(data) || "The payload does not satisfy the contract." }];
}

const factory = (settings: Record<string, unknown>) => new GatewayScheduleProvider(settings as unknown as GatewayScheduleProviderOptions);
registerProvider("gateway", factory);
registerProvider("quartz", factory); // PT-633: the gateway with Gateway:Backend=quartz
registerProvider("hangfire", factory); // PT-632: the gateway with Gateway:Backend=hangfire
registerProvider("native", factory); // PT-631: the gateway with Gateway:Backend=postgres; same client, named for configuration
