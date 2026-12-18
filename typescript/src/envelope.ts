import { ContractIdentity } from "./contracts.js";
import type { ValidationError } from "./errors.js";

export const PROTOCOL_VERSION = "1";

export const ERROR_RESPONSE_TYPE = "polytransit.error-response";

export const H = {
  messageId: "x-message-id",
  messageType: "x-message-type",
  contractVersion: "x-contract-version",
  protocol: "x-messaging-protocol-version",
  correlationId: "x-correlation-id",
  causationId: "x-causation-id",
  source: "x-source",
  messageKind: "x-message-kind", // "command" on a command, absent on events (docs/commands.md)
  endpoint: "x-endpoint",
  replyTo: "x-reply-to",
  expiresAt: "x-expires-at",
  inReplyTo: "x-in-reply-to",
  replyStatus: "x-reply-status",
  retryCount: "x-retry-count",
  retryReason: "x-retry-reason",
  retryTimestamp: "x-retry-timestamp",
  originalQueue: "x-original-queue",
  errorReason: "x-error-reason",
  errorTimestamp: "x-error-timestamp",
  errorConsumer: "x-error-consumer",
  invalidReason: "x-invalid-reason",
  invalidErrors: "x-invalid-errors",
  invalidTimestamp: "x-invalid-timestamp",
  invalidConsumer: "x-invalid-consumer",
  replayCount: "x-replay-count",
  replayedAt: "x-replayed-at",
  replayedFrom: "x-replayed-from",
} as const;

export interface Envelope {
  messageId: string;
  contract: ContractIdentity;
  timestamp: Date;
  correlationId: string | null;
  causationId: string | null;
  source: string;
  payload: unknown;
}

export interface EnvelopeResult {
  envelope?: Envelope;
  reason?: string;
  errors?: ValidationError[];
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const ISO = /^\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}:\d{2}(\.\d+)?([Zz]|[+-]\d{2}:\d{2})?$/;

const fail = (reason: string, path: string, message: string): EnvelopeResult => ({ reason, errors: [{ path, message }] });

/** Reads protocol v1 tolerantly: unknown extra fields are ignored (protocol section 2.1). */
export function readEnvelope(body: Uint8Array, headers: Record<string, string>): EnvelopeResult {
  const protocol = headers[H.protocol];
  if (protocol === undefined) return fail("Protocol failure: missing protocol version header.", H.protocol, "header is required");
  if (protocol !== PROTOCOL_VERSION)
    return fail(`Protocol failure: unsupported messaging protocol version '${protocol}'.`, H.protocol, `expected ${PROTOCOL_VERSION}`);

  let root: unknown;
  try {
    root = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
  } catch (ex) {
    return fail("Protocol failure: body is not valid JSON.", "$", (ex as Error).message);
  }
  if (root === null || typeof root !== "object" || Array.isArray(root))
    return fail("Protocol failure: envelope must be a JSON object.", "$", "expected object");

  const obj = root as Record<string, unknown>;
  const errors: ValidationError[] = [];
  const required = (name: string): string | undefined => {
    if (!(name in obj)) return void errors.push({ path: `$.${name}`, message: "required property missing" });
    const v = obj[name];
    if (typeof v !== "string" || !v.trim()) return void errors.push({ path: `$.${name}`, message: "expected non-empty string" });
    return v;
  };
  const optional = (name: string): string | null => {
    const v = obj[name];
    if (v === undefined || v === null) return null;
    if (typeof v === "string") return v;
    errors.push({ path: `$.${name}`, message: "expected string or null" });
    return null;
  };

  const messageId = required("messageId");
  if (messageId !== undefined && !UUID.test(messageId)) errors.push({ path: "$.messageId", message: "expected UUID" });
  const type = required("messageType");
  const version = required("contractVersion");
  const rawTs = required("timestamp");
  let timestamp: Date | undefined;
  if (rawTs !== undefined) {
    timestamp = new Date(rawTs);
    if (!ISO.test(rawTs) || Number.isNaN(timestamp.getTime())) {
      errors.push({ path: "$.timestamp", message: "expected ISO-8601 date-time" });
      timestamp = undefined;
    }
  }
  const source = required("source");
  const correlationId = optional("correlationId");
  const causationId = optional("causationId");
  if (!("payload" in obj)) errors.push({ path: "$.payload", message: "required property missing" });

  let contract: ContractIdentity | undefined;
  if (type !== undefined && version !== undefined) {
    try {
      contract = new ContractIdentity(type, version);
    } catch (ex) {
      errors.push({ path: "$.messageType", message: (ex as Error).message });
    }
  }
  if (errors.length || !messageId || !timestamp || !contract || !source)
    return { reason: "Protocol failure: malformed envelope.", errors };
  return { envelope: { messageId, contract, timestamp, correlationId, causationId, source, payload: obj["payload"] } };
}

/** The current instant as an ISO-8601 UTC string (every timestamp the SDK writes is UTC). */
export const utcNow = (): string => new Date().toISOString();
