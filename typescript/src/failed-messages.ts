/**
 * The normalized failed-message record every transport reports (docs/failed-messages-design.md), the same shape as the .NET `FailedMessageRecord` and the Python one.
 *
 * Absent means *the broker does not give this*, never a default: a field a message does not carry is `null`. The body is only present when it was explicitly asked for.
 * The Azure Service Bus and AWS SNS/SQS adapters produce these (`polytransit/azure-servicebus`, `polytransit/aws-sns-sqs`); this module imports no cloud SDK.
 */

/** Where in the delivery a message failed. `null` on a record means the broker moved the message without telling PolyTransit why. */
export type FailureStage =
  | "publish-to-subscription"   // the broker could not deliver it to a subscription
  | "consumer-processing"       // consumer processing failed and its attempts were exhausted
  | "validation"                // the message broke its contract
  | "forwarding";               // the broker moved it between entities (a transfer dead-letter queue)

export interface FailedMessageRecord {
  messageId: string | null;
  contract: string | null;
  contractVersion: string | null;
  sourceApplication: string | null;
  consumerApplication: string | null;
  originalDestination: string;
  failureStage: FailureStage | null;
  provider: string;
  nativeAddress: string;
  firstFailedAt: string | null;
  lastFailedAt: string | null;
  attempts: number | null;
  nativeReason: string | null;
  nativeDescription: string | null;
  diagnostics: string | null;
  correlationId: string | null;
  causationId: string | null;
  traceparent: string | null;
  replayCount: number;
  lastReplayedAt: string | null;
  replayedFrom: string | null;
  payloadRetrievable: boolean;
  sizeBytes: number;
  payload: string | null;
}

/** How many failed messages an entity holds. `exact` is false when counting stopped at a scan limit (so the true number is at least `count`) or the broker only estimates; `method` says where the number came from (`management-api`, `peek`, `sqs-approximate`). */
export interface FailedMessageCount { count: number; exact: boolean; method: string }

export const MAX_LIMIT = 1000;

/** A non-negative integer written with ASCII digits, else `null` (a header a foreign writer garbled is unknown, not an error). */
export const parseCount = (text: string | null | undefined): number | null => (text !== null && text !== undefined && /^[0-9]+$/.test(text) ? Number(text) : null);

/** A timestamp in UTC as `yyyy-MM-ddTHH:mm:ss.fffZ`, or `null` when the text is not one (nothing is guessed). */
export function utcText(value: string | null | undefined): string | null {
  if (!value || !value.trim()) return null;
  const t = value.trim();
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}/.test(t)) return null;
  const d = new Date(/(?:Z|[+-]\d{2}:?\d{2})$/i.test(t) ? t : t + "Z");
  return Number.isNaN(d.getTime()) ? null : d.toISOString();
}

/** The validation text can quote payload values, so unless the payload was asked for only the failing paths are shown. */
export function invalidDiagnostics(raw: string | null | undefined, showPayload: boolean): string | null {
  if (raw === null || raw === undefined) return null;
  if (showPayload) return raw;
  try {
    const errors: unknown = JSON.parse(raw);
    if (!Array.isArray(errors)) return null;
    return JSON.stringify(errors.filter((e): e is { path: string } => typeof e === "object" && e !== null && typeof (e as { path?: unknown }).path === "string").map((e) => ({ path: e.path })));
  } catch {
    return null;
  }
}

/** A replay run's bounds. `limit` is 1 to 1000 and is ignored when `messageIds` names the messages. */
export function checkLimit(limit: number, what = "limit"): void {
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LIMIT) throw new RangeError(`${what} must be between 1 and ${MAX_LIMIT}`);
}
