/**
 * Operator tools: inspect and replay the `_error` / `_invalid` queues (protocol section 6.4, docs/operations.md).
 * AMQP only; there is deliberately no HTTP endpoint. Use a RabbitMQ user that may read `*._error` / `*._invalid` and publish
 * to the consumer queues, nothing more.
 */
import { connect, type ConfirmChannel, type GetMessage } from "amqplib";
import { H } from "./envelope.js";

export const REPLAY_COUNT = "x-replay-count";
export const REPLAYED_AT = "x-replayed-at";
export const REPLAYED_FROM = "x-replayed-from";
export const MAX_BATCH = 1000;
export const MAX_SCAN = 10_000;

export class AdminError extends Error {}

export type Kind = "error" | "invalid";
export const kindOf = (queue: string): Kind => {
  if (queue.endsWith("._error")) return "error";
  if (queue.endsWith("._invalid")) return "invalid";
  throw new AdminError(`'${queue}' is not an error or invalid queue (expected a name ending in ._error or ._invalid)`);
};

type Headers = Record<string, unknown>;
const text = (v: unknown): string | null => (v == null ? null : Buffer.isBuffer(v) ? v.toString("utf8") : String(v));
const int = (v: unknown): number => {
  const n = Number.parseInt(text(v) ?? "0", 10);
  return Number.isNaN(n) ? 0 : n;
};

export function targetQueue(queue: string, headers: Headers): string {
  const original = text(headers[H.originalQueue]);
  if (original) return original;
  return queue.replace(/\._(error|invalid)$/, "");
}

export interface FailedMessage {
  messageId: string | null; kind: Kind; queue: string; originalQueue: string; contract: string | null; contractVersion: string | null;
  reason: string | null; failedAt: string | null; consumer: string | null; retryCount: number; replayCount: number; sizeBytes: number;
  errors?: unknown; payload?: string;
}

/** A summary of a failed message. The payload is only included when asked for: it may hold sensitive data. */
export function describe(queue: string, msg: { content: Buffer; properties: { messageId?: string; headers?: Headers } }, showPayload = false): FailedMessage {
  const h = msg.properties.headers ?? {};
  const kind = kindOf(queue);
  const k = kind === "error" ? "error" : "invalid";
  const out: FailedMessage = {
    messageId: msg.properties.messageId ?? text(h["x-message-id"]), kind, queue, originalQueue: targetQueue(queue, h),
    contract: text(h["x-message-type"]), contractVersion: text(h["x-contract-version"]),
    reason: text(h[`x-${k}-reason`]), failedAt: text(h[`x-${k}-timestamp`]), consumer: text(h[`x-${k}-consumer`]),
    retryCount: int(h[H.retryCount]), replayCount: int(h[REPLAY_COUNT]), sizeBytes: msg.content.length,
  };
  if (kind === "invalid") {
    const raw = text(h["x-invalid-errors"]);
    let parsed: unknown;
    try { parsed = raw ? JSON.parse(raw) : []; } catch { parsed = raw; }
    // The validation text can quote payload values: by default only say where it failed.
    if (showPayload) out.errors = parsed;
    else out.errors = Array.isArray(parsed) ? parsed.map((e) => ({ path: (e as { path?: unknown })?.path })) : [];
  }
  if (showPayload) out.payload = msg.content.toString("utf8");
  return out;
}

/** Headers for the replayed copy: failure and retry metadata dropped (full attempts again), `x-replay-*` recorded, the rest untouched. */
export function replayHeaders(queue: string, headers: Headers, now: Date = new Date()): Headers {
  const out: Headers = {};
  for (const [k, v] of Object.entries(headers))
    if (!/^x-(error-|invalid-|retry-|death|first-death-)/.test(k)) out[k] = v;
  out[H.originalQueue] = targetQueue(queue, headers);
  out[REPLAY_COUNT] = String(int(headers[REPLAY_COUNT]) + 1);
  out[REPLAYED_AT] = now.toISOString();
  out[REPLAYED_FROM] = queue;
  return out;
}

export interface ReplayReport {
  dryRun: boolean;
  replayed: (FailedMessage & { target: string })[];
  notFound: string[];
  failed: { messageId: string | null; target: string; error: string } | null;
  cancelled: boolean;
  /** The scan limit was reached before the whole queue was searched. */
  incomplete: boolean;
}

const checkLimit = (limit: number) => {
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_BATCH) throw new AdminError(`limit must be between 1 and ${MAX_BATCH}`);
};

async function withChannel<T>(amqpUrl: string, fn: (ch: ConfirmChannel) => Promise<T>): Promise<T> {
  const conn = await connect(amqpUrl, { noDelay: true }); // see client.ts: Nagle plus delayed ACK costs ~40 ms per larger publish
  try {
    const ch = await conn.createConfirmChannel();
    ch.on("error", () => { /* surfaced through the failing call */ });
    return await fn(ch);
  } finally {
    await conn.close().catch(() => undefined);
  }
}

/** Peek at up to `limit` messages. They are put back (requeued) afterwards; nothing is consumed. */
export async function inspect(amqpUrl: string, queue: string, opts: { limit?: number; showPayload?: boolean } = {}): Promise<FailedMessage[]> {
  kindOf(queue);
  const limit = opts.limit ?? 20;
  checkLimit(limit);
  return withChannel(amqpUrl, async (ch) => {
    await ch.checkQueue(queue);
    const taken: GetMessage[] = [];
    for (let i = 0; i < limit; i++) {
      const m = await ch.get(queue, { noAck: false });
      if (!m) break;
      taken.push(m);
    }
    const out = taken.map((m) => describe(queue, m, opts.showPayload));
    for (const m of taken) ch.nack(m, false, true);
    await ch.checkQueue(queue);   // a round trip, so the nacks are processed before the connection closes
    return out;
  });
}

/**
 * Move failed messages back to the queue they came from. Each message is republished (confirmed, mandatory) *before* the
 * original is acknowledged, so a failure never loses it. `ids` selects by message id; otherwise the first `limit` messages.
 * `dryRun` reports what would happen and leaves every message where it is.
 */
export async function replay(
  amqpUrl: string, queue: string,
  opts: { ids?: string[]; limit?: number; dryRun?: boolean; signal?: AbortSignal } = {},
): Promise<ReplayReport> {
  kindOf(queue);
  const limit = opts.limit ?? 10;
  checkLimit(limit);
  const wanted = opts.ids?.length ? new Set(opts.ids) : null;
  const report: ReplayReport = { dryRun: !!opts.dryRun, replayed: [], notFound: [], failed: null, cancelled: false, incomplete: false };
  return withChannel(amqpUrl, async (ch) => {
    await ch.checkQueue(queue);
    const returned = new Set<string>();
    ch.on("return", (m) => { if (m.properties.correlationId) returned.add(m.properties.correlationId); });
    const held: GetMessage[] = [];
    const seen = new Set<string>();
    let budget = limit;
    let exhausted = false;
    for (let scanned = 0; budget > 0; scanned++) {
      if (scanned >= MAX_SCAN) { report.incomplete = true; break; }
      if (opts.signal?.aborted) { report.cancelled = true; break; }
      const m = await ch.get(queue, { noAck: false });
      if (!m) { exhausted = true; break; }
      held.push(m);
      const id = m.properties.messageId ?? text((m.properties.headers ?? {})["x-message-id"]) ?? "";
      if ((wanted && !wanted.has(id)) || seen.has(id)) continue;   // seen: a running consumer bounced it straight back
      budget--;
      seen.add(id);
      const summary = describe(queue, m);
      const target = targetQueue(queue, m.properties.headers ?? {});
      if (opts.dryRun) { report.replayed.push({ ...summary, target }); continue; }
      try {
        const transferId = crypto.randomUUID();
        await new Promise<void>((resolve, reject) => {
          ch.sendToQueue(target, m.content, {
            contentType: m.properties.contentType, messageId: m.properties.messageId, correlationId: transferId, persistent: true, mandatory: true,
            headers: replayHeaders(queue, m.properties.headers ?? {}),
          }, (err) => (err ? reject(err) : returned.delete(transferId) ? reject(new Error(`queue '${target}' does not exist (message returned)`)) : resolve()));
        });
      } catch (ex) {
        report.failed = { messageId: id, target, error: (ex as Error).message };
        break;
      }
      ch.ack(m);
      held.splice(held.indexOf(m), 1);
      report.replayed.push({ ...summary, target });
    }
    if (wanted && exhausted) report.notFound = [...wanted].filter((i) => !seen.has(i)).sort();
    for (const m of held) { try { ch.nack(m, false, true); } catch { /* channel gone: the broker requeues */ } }
    await ch.checkQueue(queue).catch(() => undefined);   // a round trip, so the acks and nacks are processed before closing
    return report;
  });
}
