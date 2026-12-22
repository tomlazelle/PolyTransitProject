/**
 * Correlation / causation and OpenTelemetry spans (docs/observability.md).
 *
 * Spans are optional: with `@opentelemetry/api` not installed, or no tracer provider registered, everything here is a cheap no-op and
 * messaging behaves exactly as before. Spans carry identifiers and outcomes only: never the payload, never exception messages, never
 * validation messages. A fault in the tracing layer never reaches publish or consume.
 */
import { AsyncLocalStorage } from "node:async_hooks";
import * as topology from "./topology.js";

type Api = typeof import("@opentelemetry/api");
// The real OpenTelemetry span, used only inside private functions so it never reaches the emitted declarations.
type OtelSpan = import("@opentelemetry/api").Span;

/**
 * The few Span methods used here, declared locally so the emitted declarations never import `@opentelemetry/api` (an optional peer). The real
 * OpenTelemetry `Span` is assignable to it.
 */
interface Span {
  setAttribute(key: string, value: string | number): unknown;
  setStatus(status: { code: number }): unknown;
  updateName(name: string): unknown;
  end(): void;
}
// Compile-time guard: the real OpenTelemetry span must stay assignable to the local one, so drift in the peer's types fails the build.
void ((s: OtelSpan): Span => s);
type Context = import("@opentelemetry/api").Context;

// `@opentelemetry/api` is an optional peer dependency.
const api: Api | undefined = await import("@opentelemetry/api").then((m) => m, () => undefined);

export const H_TRACEPARENT = "traceparent";
export const H_TRACESTATE = "tracestate";

const A = {
  system: "messaging.system",
  operationType: "messaging.operation.type",
  destination: "messaging.destination.name",
  messageId: "messaging.message.id",
  conversationId: "messaging.message.conversation_id",
  contractName: "polytransit.contract.name",
  contractVersion: "polytransit.contract.version",
  causationId: "polytransit.message.causation_id",
  attempt: "polytransit.delivery.attempt",
  outcome: "polytransit.outcome",
  errorType: "error.type",
} as const;

// -- correlation and causation -------------------------------------------------------------------------------------------
/** The message being handled in this logical flow of control. */
export interface CurrentMessage {
  messageId: string;
  correlationId: string | null;
  causationId: string | null;
}

const scope = new AsyncLocalStorage<CurrentMessage>();

/** The message being handled, or `undefined` outside a handler. Follows `await`, timers and promises started from the handler. */
export function currentMessage(): CurrentMessage | undefined {
  return scope.getStore();
}

export function runInMessageScope<T>(message: CurrentMessage, fn: () => T): T {
  return scope.run(message, fn);
}

/** Explicit values win; inside a handler the inbound message supplies the rest; empty strings mean "not set". */
export function resolveCorrelation(
  inbound: { messageId: string; correlationId?: string | null } | undefined,
  correlationId?: string | null,
  causationId?: string | null,
): { correlationId: string | null; causationId: string | null } {
  const correlation = correlationId || null;
  const causation = causationId || null;
  if (!inbound) return { correlationId: correlation, causationId: causation };
  const inboundId = inbound.messageId.toLowerCase();
  return { correlationId: correlation ?? (inbound.correlationId || null) ?? inboundId, causationId: causation ?? inboundId };
}

// -- W3C trace context ---------------------------------------------------------------------------------------------------
const TRACEPARENT = /^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-[\s\S]*)?$/;

export interface ParsedTraceParent {
  traceId: string;
  parentId: string;
  sampled: boolean;
}

/** The W3C grammar. Version 00 is exactly four fields; a later version may add fields after the flags. */
export function parseTraceParent(value: string | undefined | null): ParsedTraceParent | undefined {
  if (!value) return undefined;
  const m = TRACEPARENT.exec(value);
  if (!m) return undefined;
  const [, version, traceId, parentId, flags, extra] = m as unknown as [string, string, string, string, string, string | undefined];
  if (version === "ff" || /^0+$/.test(traceId) || /^0+$/.test(parentId)) return undefined;
  if (version === "00" && extra !== undefined) return undefined;
  return { traceId, parentId, sampled: (Number.parseInt(flags, 16) & 1) === 1 };
}

export function available(): boolean {
  return api !== undefined;
}

function tracer() {
  return api!.trace.getTracer("polytransit");
}

function attr(span: Span | undefined, key: string, value: string | number | undefined | null): void {
  if (!span || value === undefined || value === null) return;
  try { span.setAttribute(key, value); } catch { /* tracing must never break messaging */ }
}

/** Marks the span failed. Only the exception *type* is recorded: its message can quote the data that caused it. */
export function fail(span: Span | undefined, ex: unknown): void {
  if (!span || !api) return;
  try {
    attr(span, A.errorType, typeof ex === "string" ? ex : ex instanceof Error ? (ex.constructor?.name || ex.name) : typeof ex);
    span.setStatus({ code: api.SpanStatusCode.ERROR });
  } catch { /* ignore */ }
}

async function inSpan<T>(
  name: string, kind: import("@opentelemetry/api").SpanKind, parent: Context | undefined, fn: (span: Span | undefined) => Promise<T>,
  init?: (span: Span) => void,
): Promise<T> {
  let span: OtelSpan | undefined;
  let ctx: Context | undefined;
  try {
    const base = parent ?? api!.context.active();
    span = tracer().startSpan(name, { kind }, base);
    init?.(span);
    ctx = api!.trace.setSpan(base, span);
  } catch {
    span = undefined;
  }
  if (!span || !ctx) return fn(undefined);
  try {
    return await api!.context.with(ctx, () => fn(span));
  } catch (ex) {
    fail(span, ex);
    throw ex;
  } finally {
    try { span.end(); } catch { /* ignore */ }
  }
}

const SYSTEMS: Record<string, string> = { rabbitmq: "rabbitmq", "azure-service-bus": "servicebus", "aws-sns-sqs": "aws_sqs" };

/** The OpenTelemetry `messaging.system` value for a transport's `provider`: `rabbitmq`, `servicebus` or `aws_sqs`. Another provider reports its own name; none, `_OTHER`. */
export function messagingSystem(provider: string | undefined): string {
  if (!provider || provider === "unknown") return "_OTHER";
  return SYSTEMS[provider] ?? provider;
}

/** The `messaging.destination.name` of a publish: the entity the transport really uses, else the RabbitMQ name. A name the transport refuses falls back too: the publish reports that itself. */
export function destination(transport: { eventDestination?(c: string): string; commandDestination?(e: string, c: string): string }, contractName: string, endpoint?: string): string {
  try {
    if (endpoint === undefined && transport.eventDestination) return transport.eventDestination(contractName);
    if (endpoint !== undefined && transport.commandDestination) return transport.commandDestination(endpoint, contractName);
  } catch { /* the publish reports it */ }
  return endpoint === undefined ? topology.exchangeName(contractName) : topology.commandQueueName(endpoint, contractName);
}

export function withPublishSpan<T>(
  enabled: boolean, contract: { name: string; version: string }, destination: string, fn: (span: Span | undefined) => Promise<T>, command = false,
  system = "rabbitmq",
): Promise<T> {
  if (!enabled || !api) return fn(undefined);
  return inSpan(`${contract.name} ${command ? "send" : "publish"}`, api.SpanKind.PRODUCER, undefined, fn, (span) => {
    // On AWS an event goes to an SNS topic and a command straight to an SQS queue.
    attr(span, A.system, system === "aws_sqs" && !command ? "aws_sns" : system);
    attr(span, A.operationType, "send");
    attr(span, A.destination, destination);
    attr(span, A.contractName, contract.name);
    attr(span, A.contractVersion, contract.version);
  });
}

export function describePublish(span: Span | undefined, messageId: string, correlationId: string | null, causationId: string | null): void {
  attr(span, A.messageId, messageId);
  attr(span, A.conversationId, correlationId || undefined);
  attr(span, A.causationId, causationId || undefined);
}

/** Writes the current span's context (the publish span, or the caller's when no provider is registered) as `traceparent`. */
export function inject(enabled: boolean, headers: Record<string, string>): void {
  if (!enabled || !api) return;
  try {
    const sc = api.trace.getSpan(api.context.active())?.spanContext();
    if (!sc || !api.isSpanContextValid(sc)) return;
    headers[H_TRACEPARENT] = `00-${sc.traceId}-${sc.spanId}-${(sc.traceFlags & 0xff).toString(16).padStart(2, "0")}`;
    const state = sc.traceState?.serialize();
    if (state) headers[H_TRACESTATE] = state;
  } catch { /* ignore */ }
}

export function withProcessSpan<T>(
  enabled: boolean, headers: Record<string, string>, fn: (span: Span | undefined) => Promise<T>, system = "rabbitmq",
): Promise<T> {
  if (!enabled || !api) return fn(undefined);
  // An absent or unreadable header starts a new trace; it never inherits whatever is ambient on the consumer's stack.
  let parent: Context = api.ROOT_CONTEXT;
  try {
    const tp = parseTraceParent(headers[H_TRACEPARENT]);
    if (tp) {
      const state = headers[H_TRACESTATE];
      parent = api.trace.setSpanContext(api.ROOT_CONTEXT, {
        traceId: tp.traceId, spanId: tp.parentId, traceFlags: tp.sampled ? api.TraceFlags.SAMPLED : api.TraceFlags.NONE, isRemote: true,
        ...(state ? { traceState: api.createTraceState(state) } : {}),
      });
    }
  } catch { parent = api.ROOT_CONTEXT; }
  return inSpan("process", api.SpanKind.CONSUMER, parent, fn, (span) => {
    attr(span, A.system, system);
    attr(span, A.operationType, "process");
  });
}

export function describeProcess(
  span: Span | undefined, contract: { name: string; version: string }, queue: string, messageId: string,
  correlationId: string | null, causationId: string | null, attempt: number,
): void {
  if (!span) return;
  try { span.updateName(`${contract.name} process`); } catch { /* ignore */ }
  if (queue) attr(span, A.destination, queue);
  attr(span, A.contractName, contract.name);
  attr(span, A.contractVersion, contract.version);
  attr(span, A.messageId, messageId);
  attr(span, A.conversationId, correlationId || undefined);
  attr(span, A.causationId, causationId || undefined);
  attr(span, A.attempt, attempt);
}

export function setOutcome(span: Span | undefined, disposition: string): void {
  if (!span) return;
  attr(span, A.outcome, disposition);
  if (disposition !== "ack" && disposition !== "defer") fail(span, disposition);
}

export function withHandlerSpan<T>(
  enabled: boolean, contract: { name: string; version: string }, fn: (span: Span | undefined) => Promise<T>,
): Promise<T> {
  if (!enabled || !api) return fn(undefined);
  return inSpan(`${contract.name} handle`, api.SpanKind.INTERNAL, undefined, fn, (span) => {
    attr(span, A.contractName, contract.name);
    attr(span, A.contractVersion, contract.version);
  });
}
