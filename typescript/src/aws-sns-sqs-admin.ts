/**
 * Failed-message management on AWS SNS/SQS (docs/failed-messages-design.md, docs/aws-sns-sqs.md): the TypeScript counterpart of the .NET `AwsFailedMessageAdmin` and the Python one.
 * Exported from `polytransit/aws-sns-sqs`.
 *
 * A queue's failed messages live in its parking queue `<queue>__dlq`: what PolyTransit parked (`polytransit-parked-reason` `fault`, `invalid`, `unrecognized`) and what SQS moved there
 * itself at `maxReceiveCount` (no reason). **SQS has no peek**, so inspecting receives the messages and gives them back at once: it is not strictly read-only, because each inspection
 * raises SQS's `ApproximateReceiveCount` of the messages it shows (which is why that number is a diagnostic, never `attempts`). A crash mid-call loses nothing: the messages reappear
 * when the 30-second hold ends. Counts are SQS's approximations. Replay republishes each parked message to its **source queue (never the topic**: a topic would fan it out to every
 * application) and deletes the parked copy only after the send succeeded; it is at-least-once and the inbox absorbs the duplicate an interrupted run can leave. Purge is not offered.
 *
 * Needs `sqs:GetQueueUrl`, `sqs:ReceiveMessage`, `sqs:ChangeMessageVisibility` (inspect), `sqs:GetQueueAttributes` (count), and for replay also `sqs:DeleteMessage` on the parking queue
 * and `sqs:SendMessage` on the source queue.
 *
 * ```ts
 * const admin = new AwsFailedMessageAdmin({ region: "eu-west-1" }, console.log);
 * const records = await admin.inspectEvents("orders.placed", "billing");
 * const report = await admin.replayEvents("orders.placed", "billing", { limit: 5, dryRun: true });
 * admin.close();
 * ```
 */
import {
  ChangeMessageVisibilityBatchCommand, DeleteMessageCommand, GetQueueAttributesCommand, GetQueueUrlCommand, ReceiveMessageCommand, SendMessageCommand, SQSClient,
  type Message,
} from "@aws-sdk/client-sqs";
import { H } from "./envelope.js";
import { MAX_LIMIT, checkLimit, invalidDiagnostics, parseCount, utcText, type FailedMessageCount, type FailedMessageRecord, type FailureStage } from "./failed-messages.js";
import { H_TRACEPARENT } from "./telemetry.js";
import { TransportCapabilities, TransportResourceMissingError, UnsupportedTransportCapabilityError, type TransportCapability } from "./transport.js";
import {
  HEADERS_ATTRIBUTE, PARKED_DETAIL_ATTRIBUTE, PARKED_REASON_ATTRIBUTE, PROVIDER, commandQueueFor, parkingQueueFor, queueFor, subscriptionDeadLetterQueueFor, validatePrefix,
  type AwsCredentials, type AwsSnsSqsOptions,
} from "./aws-sns-sqs.js";

const HOLD_SECONDS = 30;
const NO_QUEUE = new Set(["AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist"]);
const DENIED = new Set(["AccessDenied", "AccessDeniedException", "AuthorizationError", "KMS.AccessDeniedException"]);
/** Bad or expired credentials are not a missing permission: they surface as themselves. */
const CREDENTIAL_ERRORS = new Set(["InvalidClientTokenId", "SignatureDoesNotMatch", "ExpiredToken", "UnrecognizedClientException", "InvalidSignatureException"]);

/** What a replay run does. `messageIds` replays only those PolyTransit ids (empty: any parked messages); `limit` is the most messages one run replays (1 to 1000, default 10) and is ignored when ids are named. `dryRun` lists what would be replayed and sends and deletes nothing (SQS has no peek, so the messages are received and released, which raises their receive count). `minIntervalMs` is the pause after each replayed message, to bound the rate. */
export interface ReplayOptions { messageIds?: readonly string[]; limit?: number; dryRun?: boolean; minIntervalMs?: number }

/** The outcome of a replay run. `failure` is set when the run stopped early; treat that as a failed run. `unreplayable` are ids left in the parking queue because they carry no readable `polytransit-headers` (an `unrecognized` message): replaying them would only park them again. `incomplete`: more may remain than this run was allowed to take. */
export interface ReplayReport { messageIds: string[]; unreplayable: string[]; incomplete: boolean; failure: string | null; dryRun: boolean }

export interface InspectOptions { limit?: number; showPayload?: boolean }

const codeOf = (e: unknown): string => String((e as { name?: string } | null)?.name ?? "");
const statusOf = (e: unknown): number => Number((e as { $metadata?: { httpStatusCode?: number } } | null)?.$metadata?.httpStatusCode ?? 0);
const isAwsError = (e: unknown): boolean => typeof (e as { $metadata?: unknown } | null)?.$metadata === "object";
const isDenied = (e: unknown): boolean => isAwsError(e) && (DENIED.has(codeOf(e)) || (statusOf(e) === 403 && !CREDENTIAL_ERRORS.has(codeOf(e))));
const isNoQueue = (e: unknown): boolean => NO_QUEUE.has(codeOf(e));
const errName = (e: unknown): string => (e as Error | null)?.name ?? typeof e;
const errText = (e: unknown): string => (e as Error | null)?.message ?? String(e);
const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

const refusal = (capability: TransportCapability, permission: string, queue: string, inner: unknown): UnsupportedTransportCapabilityError =>
  new UnsupportedTransportCapabilityError(PROVIDER, capability, `Not allowed to use '${queue}': the principal needs ${permission} on it (${errName(inner)}).`);
const missingSource = (queue: string, inner: unknown): TransportResourceMissingError =>
  new TransportResourceMissingError(queue, `The SQS source queue '${queue}' does not exist, so there is nowhere to replay to; the parked messages are untouched. ${errText(inner)}`, { cause: inner });
const missing = (queue: string, inner: unknown, subscription = false): TransportResourceMissingError =>
  new TransportResourceMissingError(queue, subscription
    ? `The subscription dead-letter queue '${queue}' does not exist: SubscriptionDeadLetterQueue was never enabled for this queue, so messages SNS could not deliver are not captured at all (docs/aws-sns-sqs.md). ${errText(inner)}`
    : `The SQS parking queue '${queue}' does not exist, so it has no failed messages to show. ${errText(inner)}`, { cause: inner });

const attribute = (m: Message, name: string): string | null => m.MessageAttributes?.[name]?.StringValue ?? null;

/** The PolyTransit headers of a queue message with lower-cased keys (`keepCase`: as written, for a copy that must not change them), or `null` when the attribute is missing or not a JSON object. */
export function readHeaders(m: Message, keepCase = false): Record<string, string> | null {
  const raw = attribute(m, HEADERS_ATTRIBUTE);
  if (!raw) return null;
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
    return Object.fromEntries(Object.entries(parsed).map(([k, v]) => [keepCase ? k : k.toLowerCase(), String(v)]));
  } catch {
    return null;
  }
}

/** Maps one parked or redriven message to the normalized record. Nothing is invented: a value the message does not carry is `null`. With `subscription` the message came from the subscription's dead-letter queue: SNS's `ERROR_CODE` and `ERROR_MESSAGE` are the reason and description when present (a real SNS sends neither), and the stage is `publish-to-subscription`. */
export function describe(m: Message, queue: string, consumer: string, nativeAddress: string, showPayload: boolean, subscription = false): FailedMessageRecord {
  const headers = readHeaders(m) ?? {};
  const reason = subscription ? attribute(m, "ERROR_CODE") : attribute(m, PARKED_REASON_ATTRIBUTE);
  const invalid = reason === "invalid";
  const stage: FailureStage | null = subscription ? "publish-to-subscription" : invalid ? "validation" : reason === "fault" || reason === null ? "consumer-processing" : null;   // no reason: SQS moved it at maxReceiveCount, which only a consumer that never finished can cause
  const receives = m.Attributes?.ApproximateReceiveCount;
  const body = m.Body ?? "";
  const parts = [invalid ? invalidDiagnostics(headers[H.invalidErrors], showPayload) : null, receives !== undefined ? `sqs-approximate-receive-count=${receives} (includes inspections)` : null].filter((p): p is string => !!p);
  return {
    messageId: headers[H.messageId] ?? m.MessageId ?? null, contract: headers[H.messageType] ?? null, contractVersion: headers[H.contractVersion] ?? null, sourceApplication: headers[H.source] ?? null,
    consumerApplication: subscription ? consumer : headers[invalid ? H.invalidConsumer : H.errorConsumer] || (reason === "fault" || reason === "invalid" ? consumer : null),
    originalDestination: queue, failureStage: stage, provider: PROVIDER, nativeAddress, firstFailedAt: null,
    lastFailedAt: utcText(headers[invalid ? H.invalidTimestamp : H.errorTimestamp]),   // a redriven message has none: SQS gives no move time
    attempts: null,   // ApproximateReceiveCount counts every inspection too, so it is shown as a diagnostic instead
    nativeReason: reason, nativeDescription: subscription ? attribute(m, "ERROR_MESSAGE") : attribute(m, PARKED_DETAIL_ATTRIBUTE),
    diagnostics: parts.length ? parts.join("; ") : null, correlationId: headers[H.correlationId] ?? null, causationId: headers[H.causationId] ?? null, traceparent: headers[H_TRACEPARENT] ?? null,
    replayCount: parseCount(headers[H.replayCount]) ?? 0, lastReplayedAt: utcText(headers[H.replayedAt]), replayedFrom: headers[H.replayedFrom] ?? null,
    payloadRetrievable: true, sizeBytes: Buffer.byteLength(body, "utf8"), payload: showPayload ? body : null,
  };
}

/** The canonical identity, correlation, causation, trace and source are kept (every other header keeps its key as written); retry and failure state go, so the replay gets a full set of attempts; `x-replay-*` are added. */
export function replayHeaders(original: Record<string, string>, replayedFrom: string): Record<string, string> {
  const dropped = new Set<string>([H.retryCount, H.retryReason, H.retryTimestamp, H.replayCount, H.replayedAt, H.replayedFrom]);
  const headers: Record<string, string> = {};
  for (const [k, v] of Object.entries(original)) {
    const key = k.toLowerCase();
    if (!dropped.has(key) && !key.startsWith("x-error-") && !key.startsWith("x-invalid-")) headers[k] = v;
  }
  const earlier = Object.entries(original).find(([k]) => k.toLowerCase() === H.replayCount)?.[1];
  headers[H.replayCount] = String((parseCount(earlier) ?? 0) + 1);
  headers[H.replayedAt] = new Date().toISOString();
  headers[H.replayedFrom] = replayedFrom;
  return headers;
}

type AdminOptions = Pick<AwsSnsSqsOptions, "region" | "serviceUrl" | "credentials" | "namePrefix" | "operationTimeoutMs" | "maxRetries">;

/** Inspect, count and replay the failed messages of SQS queues. One instance owns one SQS client; call `close()` when done. */
export class AwsFailedMessageAdmin {
  private readonly sqs: SQSClient;
  private readonly prefix: string;
  private readonly audit: (line: string) => void;

  /** @param options the same options as the transport. @param audit receives one line per replayed message and per stop; defaults to nothing. */
  constructor(options: AdminOptions, audit?: (line: string) => void) {
    this.prefix = options.namePrefix ?? "pt-";
    validatePrefix(this.prefix);
    this.audit = audit ?? (() => {});
    const timeout = options.operationTimeoutMs ?? 30_000;
    this.sqs = new SQSClient({
      region: options.region ?? "us-east-1", ...(options.serviceUrl ? { endpoint: options.serviceUrl } : {}), ...(options.credentials ? { credentials: options.credentials as AwsCredentials } : {}),
      maxAttempts: (options.maxRetries ?? 3) + 1, requestHandler: { requestTimeout: timeout + 2000, connectionTimeout: timeout, throwOnRequestTimeout: true },
    });
  }

  close(): void {
    this.sqs.destroy();
  }

  private say(line: string): void {
    try { this.audit(line); } catch { /* an audit sink that throws must not lose a replay that already happened */ }
  }

  private eventQueue(contract: string, application: string): string {
    if (!contract?.trim() || !application?.trim()) throw new RangeError("contract and application are required");
    return queueFor(this.prefix, application, contract);
  }

  private commandQueue(endpoint: string, contract: string): string {
    if (!endpoint?.trim() || !contract?.trim()) throw new RangeError("endpoint and contract are required");
    return commandQueueFor(this.prefix, endpoint, contract);
  }

  // -- inspect --------------------------------------------------------------------------------------------
  /** Failed messages of `application`'s queue for the event `contract`, in the order SQS returns them (not guaranteed). A list taken while another operator holds messages in flight can be incomplete: compare it with `countEvents`. */
  inspectEvents(contract: string, application: string, o: InspectOptions = {}): Promise<FailedMessageRecord[]> {
    return this.inspect(this.eventQueue(contract, application), application, o, false);
  }

  /** Failed commands of the queue of `endpoint` for `contract`. */
  inspectCommands(endpoint: string, contract: string, o: InspectOptions = {}): Promise<FailedMessageRecord[]> {
    return this.inspect(this.commandQueue(endpoint, contract), endpoint, o, false);
  }

  /** Messages SNS could not deliver to `application`'s queue for `contract` (the subscription's dead-letter queue `<queue>__sdl`), stage `publish-to-subscription`: a different place from the parking queue, which holds what the consumer failed. Replay is not offered for these: fix the cause (the queue, its policy, its key), then let the producer publish again. */
  inspectSubscriptionFailures(contract: string, application: string, o: InspectOptions = {}): Promise<FailedMessageRecord[]> {
    return this.inspect(this.eventQueue(contract, application), application, o, true);
  }

  private async inspect(queue: string, consumer: string, o: InspectOptions, subscription: boolean): Promise<FailedMessageRecord[]> {
    const limit = o.limit ?? 20;
    checkLimit(limit);
    const parking = subscription ? subscriptionDeadLetterQueueFor(queue) : parkingQueueFor(queue);
    const url = await this.parkingUrl(parking, TransportCapabilities.FailedMessageInspect, subscription);
    const seen = new Set<string>();
    const held: Message[] = [];
    const result: FailedMessageRecord[] = [];
    try {
      let idle = 0;
      while (result.length < limit && idle < 2) {
        let response;
        try {
          response = await this.sqs.send(new ReceiveMessageCommand({
            QueueUrl: url, MaxNumberOfMessages: Math.min(10, limit - result.length), WaitTimeSeconds: 1, VisibilityTimeout: HOLD_SECONDS,
            MessageSystemAttributeNames: ["ApproximateReceiveCount", "SentTimestamp"], MessageAttributeNames: ["All"],
          }));
        } catch (ex) {
          if (isNoQueue(ex)) throw missing(parking, ex, subscription);
          if (isDenied(ex)) throw refusal(TransportCapabilities.FailedMessageInspect, "sqs:ReceiveMessage", parking, ex);
          throw ex;
        }
        let fresh = 0;
        for (const m of response.Messages ?? []) {
          held.push(m);
          if (seen.has(m.MessageId!)) continue;
          seen.add(m.MessageId!);
          fresh++;
          result.push(describe(m, queue, consumer, parking, o.showPayload ?? false, subscription));
        }
        idle = fresh === 0 ? idle + 1 : 0;
      }
    } finally {
      await this.release(url, held);
    }
    return result;
  }

  // -- count ----------------------------------------------------------------------------------------------
  /** An approximate count (SQS gives no exact one) of the parking queue of `application`'s queue for `contract`. */
  countEvents(contract: string, application: string): Promise<FailedMessageCount> {
    return this.count(this.eventQueue(contract, application), false);
  }

  /** An approximate count of the parking queue of the command queue of `endpoint` for `contract`. */
  countCommands(endpoint: string, contract: string): Promise<FailedMessageCount> {
    return this.count(this.commandQueue(endpoint, contract), false);
  }

  /** An approximate count of the subscription's dead-letter queue (see `inspectSubscriptionFailures`). */
  countSubscriptionFailures(contract: string, application: string): Promise<FailedMessageCount> {
    return this.count(this.eventQueue(contract, application), true);
  }

  private async count(queue: string, subscription: boolean): Promise<FailedMessageCount> {
    const parking = subscription ? subscriptionDeadLetterQueueFor(queue) : parkingQueueFor(queue);
    const url = await this.parkingUrl(parking, TransportCapabilities.FailedMessageCount, subscription);
    try {
      const names = ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible", "ApproximateNumberOfMessagesDelayed"] as const;
      const a = (await this.sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: [...names] }))).Attributes ?? {};
      return { count: names.reduce((sum, n) => sum + Number(a[n] ?? 0), 0), exact: false, method: "sqs-approximate" };
    } catch (ex) {
      if (isNoQueue(ex)) throw missing(parking, ex, subscription);
      if (isDenied(ex)) throw refusal(TransportCapabilities.FailedMessageCount, "sqs:GetQueueAttributes", parking, ex);
      throw ex;
    }
  }

  // -- replay ---------------------------------------------------------------------------------------------
  /** Replays parked messages of `application`'s queue for the event `contract` back into that queue (never the topic: a topic would fan them out to every application). */
  replayEvents(contract: string, application: string, o: ReplayOptions = {}): Promise<ReplayReport> {
    return this.replay(this.eventQueue(contract, application), o);
  }

  /** Replays parked commands of the queue of `endpoint` for `contract` back into that queue. */
  replayCommands(endpoint: string, contract: string, o: ReplayOptions = {}): Promise<ReplayReport> {
    return this.replay(this.commandQueue(endpoint, contract), o);
  }

  private async replay(queue: string, o: ReplayOptions): Promise<ReplayReport> {
    const wanted = o.messageIds && o.messageIds.length > 0 ? new Set(o.messageIds) : null;
    const limit = wanted?.size ?? o.limit ?? 10;
    checkLimit(limit, "limit (or the number of ids)");
    const minInterval = o.minIntervalMs ?? 0, dryRun = o.dryRun ?? false;
    if (minInterval < 0) throw new RangeError("minIntervalMs must not be negative");
    const parking = parkingQueueFor(queue);
    const parkingUrl = await this.parkingUrl(parking, TransportCapabilities.FailedMessageReplay);
    let sourceUrl: string;
    try {
      sourceUrl = (await this.sqs.send(new GetQueueUrlCommand({ QueueName: queue }))).QueueUrl!;
    } catch (ex) {
      if (isNoQueue(ex)) throw missingSource(queue, ex);
      if (isDenied(ex)) throw refusal(TransportCapabilities.FailedMessageReplay, "sqs:GetQueueUrl", queue, ex);
      throw ex;
    }

    const replayed: string[] = [];
    const unreplayable: string[] = [];
    let failure: string | null = null;
    let incomplete = false;
    const seen = new Set<string>();
    const held: Message[] = [];        // received but not deleted (not selected, dry run, unreplayable, failed): released at the end
    let unhandled: Message[] = [];     // received in the current batch and not looked at yet: a refusal midway must not leave them hidden for the hold
    let scanned = 0;
    const startedMs = Date.now();      // a message that fails again and is parked after the run began is not this run's to replay (it would loop)
    try {
      let idle = 0;
      while (replayed.length < limit && failure === null && idle < 2) {
        if (scanned >= MAX_LIMIT) { incomplete = true; break; }
        let response;
        try {
          response = await this.sqs.send(new ReceiveMessageCommand({
            QueueUrl: parkingUrl, MaxNumberOfMessages: wanted ? 10 : Math.min(10, limit - replayed.length), WaitTimeSeconds: 1, VisibilityTimeout: HOLD_SECONDS,
            MessageSystemAttributeNames: ["ApproximateReceiveCount", "SentTimestamp"], MessageAttributeNames: ["All"],
          }));
        } catch (ex) {
          if (isNoQueue(ex)) throw missing(parking, ex);
          if (isDenied(ex)) throw refusal(TransportCapabilities.FailedMessageReplay, "sqs:ReceiveMessage", parking, ex);
          throw ex;
        }
        let fresh = 0;
        const batch = response.Messages ?? [];
        unhandled = [...batch];
        for (const m of batch) {
          unhandled = unhandled.filter((x) => x !== m);
          scanned++;
          if (seen.has(m.MessageId!)) { held.push(m); continue; }
          seen.add(m.MessageId!);
          fresh++;
          const sent = m.Attributes?.SentTimestamp;
          if (sent !== undefined && /^\d+$/.test(sent) && Number(sent) > startedMs) { held.push(m); continue; }
          if (minInterval > 0) await this.renew(parkingUrl, [m, ...unhandled]);   // the hold of this message and of the rest of the batch is renewed, so a long pause cannot expose them
          const headers = readHeaders(m);
          const id = headers?.[H.messageId] || m.MessageId!;
          if (failure !== null || replayed.length >= limit) { held.push(m); incomplete = incomplete || wanted === null; continue; }
          if (wanted && !wanted.has(id)) { held.push(m); continue; }
          if (headers === null || !(H.messageId in headers) || attribute(m, PARKED_REASON_ATTRIBUTE) === "unrecognized") {
            held.push(m);
            unreplayable.push(id);
            this.say(`replay skipped ${queue} ${id}: not a PolyTransit message (no readable headers with x-message-id)`);   // the consumer would only park it again
            continue;
          }
          if (dryRun) { held.push(m); replayed.push(id); this.say(`replay dry-run ${queue} ${id}`); continue; }
          try {
            await this.sqs.send(new SendMessageCommand({
              QueueUrl: sourceUrl, MessageBody: m.Body!,
              MessageAttributes: { [HEADERS_ATTRIBUTE]: { DataType: "String", StringValue: JSON.stringify(replayHeaders(readHeaders(m, true) ?? headers, parking)) } },
            }));
          } catch (ex) {
            held.push(m);
            if (isNoQueue(ex)) throw missingSource(queue, ex);
            if (isDenied(ex)) throw refusal(TransportCapabilities.FailedMessageReplay, "sqs:SendMessage", queue, ex);
            failure = `The copy of ${id} was not accepted (${errName(ex)}: ${errText(ex)}); the parked message stays and the replay stopped.`;
            this.say(`replay stopped ${queue} ${id}: ${failure}`);
            continue;
          }
          try {
            await this.sqs.send(new DeleteMessageCommand({ QueueUrl: parkingUrl, ReceiptHandle: m.ReceiptHandle! }));
          } catch (ex) {
            // The copy is in the queue but the parked message could not be deleted: it reappears and a second run replays it again (a duplicate, which the inbox suppresses).
            failure = `The copy of ${id} was accepted but the parked message could not be removed (${errName(ex)}); running the replay again replays it again.`;
            this.say(`replay stopped ${queue} ${id}: ${failure}`);
            replayed.push(id);
            held.push(m);
            continue;
          }
          replayed.push(id);
          this.say(`replayed ${queue} ${id}`);
          if (minInterval > 0) await sleep(minInterval);
        }
        idle = fresh === 0 ? idle + 1 : 0;
      }
    } catch (ex) {
      if (replayed.length === 0 || dryRun) throw ex;
      // Some messages are already gone from the parking queue: the caller must learn which, so this is a report, not an exception.
      failure = `The replay stopped after ${replayed.length} message(s): ${errName(ex)}: ${errText(ex)}`;
      this.say(`replay stopped ${queue}: ${failure}`);
    } finally {
      await this.release(parkingUrl, [...held, ...unhandled]);
    }
    if (wanted === null && replayed.length >= limit && failure === null) incomplete = true;   // the limit stopped the run: more may remain
    return { messageIds: replayed, unreplayable, incomplete, failure, dryRun };
  }

  // -- shared ---------------------------------------------------------------------------------------------
  private async parkingUrl(parking: string, capability: TransportCapability, subscription = false): Promise<string> {
    try {
      return (await this.sqs.send(new GetQueueUrlCommand({ QueueName: parking }))).QueueUrl!;
    } catch (ex) {
      if (isNoQueue(ex)) throw missing(parking, ex, subscription);
      if (isDenied(ex)) throw refusal(capability, "sqs:GetQueueUrl", parking, ex);
      throw ex;
    }
  }

  /** Extends the hold of the given messages by another 30 seconds. A failure is harmless here: a message whose hold lapsed fails its own send or delete and the run reports it. */
  private async renew(url: string, held: Message[]): Promise<void> {
    for (let i = 0; i < held.length; i += 10) {
      await this.sqs.send(new ChangeMessageVisibilityBatchCommand({
        QueueUrl: url, Entries: held.slice(i, i + 10).map((m, n) => ({ Id: String(n), ReceiptHandle: m.ReceiptHandle!, VisibilityTimeout: HOLD_SECONDS })),
      })).catch(() => {});
    }
  }

  /** Makes every message visible again at once. A failure here, or an entry the batch reports as failed because its hold already expired, is harmless: the visibility timeout frees the message within 30 seconds. */
  private async release(url: string, held: Message[]): Promise<void> {
    for (let i = 0; i < held.length; i += 10) {
      const chunk = held.slice(i, i + 10);
      await this.sqs.send(new ChangeMessageVisibilityBatchCommand({
        QueueUrl: url, Entries: chunk.map((m, n) => ({ Id: String(n), ReceiptHandle: m.ReceiptHandle!, VisibilityTimeout: 0 })),
      })).catch(() => {});
    }
  }
}
