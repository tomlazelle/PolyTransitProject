/**
 * Failed-message management on Azure Service Bus (docs/failed-messages-design.md, docs/azure-service-bus.md): the TypeScript counterpart of the .NET `AzureFailedMessageAdmin`
 * and the Python one. Exported from `polytransit/azure-servicebus`.
 *
 * *Inspect* and *count* are read-only: they **peek** the dead-letter queue of a subscription (events: `topic = contract`, `subscription = application`) or of a command queue
 * (`<endpoint>/<contract>._command`), so nothing is locked, redelivered or removed. *Replay* sends each selected message back to the topic (addressed to the failing application only) or
 * the command queue and settles the dead-letter original **only after the broker accepted the copy**; it is at-least-once, and the preserved `x-message-id` lets the inbox absorb the
 * duplicate an interrupted replay can leave. Purge is reserved and not offered.
 *
 * Receiving needs the *Azure Service Bus Data Receiver* role, replay also *Data Sender*, an exact count from the management API *Manage* rights.
 *
 * ```ts
 * const admin = new AzureFailedMessageAdmin({ connectionString }, console.log);
 * const records = await admin.inspectEvents("orders.placed", "billing");
 * const report = await admin.replayEvents("orders.placed", "billing", { limit: 5, dryRun: true });
 * await admin.close();
 * ```
 */
import { randomUUID } from "node:crypto";
import {
  ServiceBusAdministrationClient, ServiceBusClient, type ServiceBusMessage, type ServiceBusReceivedMessage, type ServiceBusReceiver,
} from "@azure/service-bus";
import { H } from "./envelope.js";
import {
  MAX_LIMIT, checkLimit, invalidDiagnostics, parseCount, utcText, type FailedMessageCount, type FailedMessageRecord, type FailureStage,
} from "./failed-messages.js";
import { H_TRACEPARENT } from "./telemetry.js";
import { TransportCapabilities, TransportResourceMissingError, UnsupportedTransportCapabilityError, type TransportCapability } from "./transport.js";
import { PROVIDER, TARGET_APPLICATION_PROPERTY, commandQueueFor, subscriptionFor, topicFor, type AzureServiceBusOptions } from "./azure-servicebus.js";

/** The most messages a count scans when it has to peek (no management API). */
export const MAX_COUNT_SCAN = 10_000;
const PAGE = 250;

/** Which dead-letter sub-queue to read: the entity's dead-letter queue (consumer faults, invalid messages, max delivery count) or its transfer dead-letter queue (messages the broker could not forward). */
export type DeadLetterSource = "deadLetter" | "transferDeadLetter";

/** What a replay run does. `messageIds` replays only those PolyTransit ids (empty: the oldest messages); `limit` is the most messages one run replays (1 to 1000, default 10) and is ignored when ids are named. Messages that are not selected are released, which raises the broker's delivery count of a dead-lettered message by one. `dryRun` lists what would be replayed and sends and settles nothing. */
export interface ReplayOptions { messageIds?: readonly string[]; limit?: number; dryRun?: boolean }

/** The outcome of a replay run. `failure` is set when the run stopped early; treat that as a failed run. `incomplete`: more messages remain than this run was allowed to take. */
export interface ReplayReport { messageIds: string[]; incomplete: boolean; failure: string | null; dryRun: boolean }

export interface InspectOptions { limit?: number; showPayload?: boolean; source?: DeadLetterSource }

const codeOf = (e: unknown): string | undefined => (e as { code?: string } | null)?.code;
const statusOf = (e: unknown): number | undefined => (e as { statusCode?: number } | null)?.statusCode;
/** A credential that is wrong or expired is not a missing role: it surfaces as itself, so nobody goes looking for a role assignment that is not the problem. */
const isBadCredential = (e: unknown): boolean => ["AuthenticationError", "CredentialUnavailableError", "AggregateAuthenticationError"].includes((e as Error | null)?.name ?? "")
  || /InvalidSignature|ExpiredToken|token (is|has) (expired|an invalid)|invalid (token|signature)/i.test((e as Error | null)?.message ?? "");
const isRefused = (e: unknown): boolean => !isBadCredential(e) && (codeOf(e) === "UnauthorizedAccess" || statusOf(e) === 401 || statusOf(e) === 403 || /unauthorized/i.test((e as Error | null)?.message ?? "") && codeOf(e) !== undefined);
const isMissing = (e: unknown): boolean => codeOf(e) === "MessagingEntityNotFound" || statusOf(e) === 404;
const errName = (e: unknown): string => (e as Error | null)?.name ?? typeof e;
const errText = (e: unknown): string => (e as Error | null)?.message ?? String(e);

const refusal = (capability: TransportCapability, message: string, inner: unknown): UnsupportedTransportCapabilityError => new UnsupportedTransportCapabilityError(PROVIDER, capability, `${message} (${errName(inner)})`);
const missing = (entity: string, inner: unknown): TransportResourceMissingError =>
  new TransportResourceMissingError(entity, `The Service Bus entity '${entity}' does not exist, so it has no failed messages to show. ${errText(inner)}`, { cause: inner });
const missingDestination = (destination: string, inner: unknown): TransportResourceMissingError =>
  new TransportResourceMissingError(destination, `The Service Bus destination '${destination}' does not exist, so there is nowhere to replay to; the dead-lettered messages are untouched. ${errText(inner)}`, { cause: inner });

/** What the Python adapter appends to the dead-letter description (and this one too): `reason; key=value; key=value`. */
const DESCRIBED = /;\s*(x-invalid-errors|x-invalid-timestamp|x-invalid-consumer|x-error-timestamp|x-error-consumer)=/g;
export function pairsFromDescription(description: string | undefined | null): Record<string, string> {
  const out: Record<string, string> = {};
  if (!description) return out;
  const marks = [...description.matchAll(DESCRIBED)];
  marks.forEach((m, i) => {
    const next = marks[i + 1];
    out[m[1]!] = description.slice(m.index + m[0].length, next ? next.index : description.length);
  });
  return out;
}

function headersOf(properties: Record<string, unknown> | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(properties ?? {})) if (v !== null && v !== undefined) out[k] = typeof v === "string" ? v : String(v);
  return out;
}

function bodyOf(message: ServiceBusReceivedMessage): Buffer {
  const b = message.body as unknown;
  if (Buffer.isBuffer(b)) return b;
  if (b instanceof Uint8Array) return Buffer.from(b);
  if (typeof b === "string") return Buffer.from(b, "utf8");
  return Buffer.from(JSON.stringify(b), "utf8");
}

const idOf = (m: ServiceBusReceivedMessage): string => headersOf(m.applicationProperties)[H.messageId] || String(m.messageId);
const seqOf = (m: ServiceBusReceivedMessage): string => String(m.sequenceNumber);

/** Maps one dead-lettered message to the normalized record. Nothing is invented: a value the message does not carry is `null`. Diagnostics the .NET and TypeScript adapters write as properties and the Python adapter writes into the description are both read. */
export function describe(message: ServiceBusReceivedMessage, originalDestination: string, nativeAddress: string, source: DeadLetterSource, showPayload: boolean): FailedMessageRecord {
  const props = headersOf(message.applicationProperties);
  const described = pairsFromDescription(message.deadLetterErrorDescription);
  const text = (key: string): string | null => props[key] ?? described[key] ?? null;
  const reason = message.deadLetterReason ?? null;
  const invalid = reason === "invalid", fault = reason === "fault";
  const stage: FailureStage | null = source === "transferDeadLetter" ? "forwarding" : invalid ? "validation" : fault ? "consumer-processing" : null;   // the broker's own reasons do not say where it failed
  const retry = parseCount(text(H.retryCount));
  const delivery = message.deliveryCount ?? 0;
  const body = bodyOf(message);
  return {
    messageId: props[H.messageId] ?? (message.messageId !== undefined ? String(message.messageId) : null),
    contract: props[H.messageType] ?? null, contractVersion: props[H.contractVersion] ?? null, sourceApplication: props[H.source] ?? null,
    consumerApplication: text(invalid ? H.invalidConsumer : H.errorConsumer),
    originalDestination, failureStage: stage, provider: PROVIDER, nativeAddress,
    firstFailedAt: null,   // retries rewrite x-retry-timestamp, and Service Bus gives no first-failure time
    lastFailedAt: utcText(text(invalid ? H.invalidTimestamp : H.errorTimestamp)),   // the broker gives no dead-letter time
    attempts: (invalid || fault) && retry !== null ? retry + 1 : delivery > 0 ? delivery : null,   // PolyTransit's own retries only explain its own dead-letters
    nativeReason: reason, nativeDescription: message.deadLetterErrorDescription ?? null,
    diagnostics: invalid ? invalidDiagnostics(text(H.invalidErrors), showPayload) : null,
    correlationId: props[H.correlationId] ?? null, causationId: props[H.causationId] ?? null, traceparent: props[H_TRACEPARENT] ?? null,
    replayCount: parseCount(props[H.replayCount]) ?? 0, lastReplayedAt: utcText(props[H.replayedAt]), replayedFrom: props[H.replayedFrom] ?? null,
    payloadRetrievable: true, sizeBytes: body.length, payload: showPayload ? body.toString("utf8") : null,
  };
}

/** The replacement of a dead-lettered message: the canonical id, correlation, causation and trace headers stay; failure, retry and routing headers go; `x-replay-*` are added; the broker message id is fresh (duplicate detection must not drop the copy); events carry `x-target-application` so only the failing application receives it. */
export function buildCopy(original: ServiceBusReceivedMessage, targetApplication: string | null, entity: string): ServiceBusMessage {
  const drop = new Set<string>([H.retryCount, H.retryReason, H.retryTimestamp, "DeadLetterReason", "DeadLetterErrorDescription", TARGET_APPLICATION_PROPERTY]);
  const properties: Record<string, string> = {};
  for (const [k, v] of Object.entries(headersOf(original.applicationProperties))) if (!drop.has(k) && !k.startsWith("x-error-") && !k.startsWith("x-invalid-")) properties[k] = v;
  if (targetApplication !== null) properties[TARGET_APPLICATION_PROPERTY] = targetApplication;
  properties[H.replayCount] = String((parseCount(properties[H.replayCount]) ?? 0) + 1);
  properties[H.replayedAt] = new Date().toISOString();
  properties[H.replayedFrom] = entity + "/$deadletterqueue";
  return { body: bodyOf(original), contentType: original.contentType, messageId: randomUUID().replaceAll("-", ""), correlationId: original.correlationId, applicationProperties: properties };
}

const checkSource = (source: string): void => {
  if (source !== "deadLetter" && source !== "transferDeadLetter") throw new RangeError(`source must be "deadLetter" or "transferDeadLetter", not ${JSON.stringify(source)}`);
};
const nativeAddress = (entity: string, source: DeadLetterSource): string => (source === "deadLetter" ? entity + "/$deadletterqueue" : entity + "/$Transfer/$deadletterqueue");

/** Inspect, count and replay the failed messages of Azure Service Bus entities. One instance owns one connection; call `close()` when done. */
export class AzureFailedMessageAdmin {
  /** One client per operation: the SDK remembers the last peeked sequence number per entity on a client, so a second look through the same client would continue where the first stopped instead of starting at the oldest message. */
  private openClient: () => ServiceBusClient;
  private readonly admin?: ServiceBusAdministrationClient;
  private readonly audit: (line: string) => void;

  /** @param options the same options as the transport (connection, timeouts, `useManagementApi`). @param audit receives one line per replayed message and per replay stop (who and when are the host's to add); defaults to nothing. */
  constructor(options: Pick<AzureServiceBusOptions, "connectionString" | "fullyQualifiedNamespace" | "credential" | "useManagementApi" | "operationTimeoutMs" | "maxRetries">, audit?: (line: string) => void) {
    const hasCs = !!options.connectionString?.trim(), hasNs = !!options.fullyQualifiedNamespace?.trim();
    if (hasCs === hasNs) throw new RangeError("Set either connectionString or fullyQualifiedNamespace with a credential (exactly one).");
    if (hasNs && !options.credential) throw new RangeError("fullyQualifiedNamespace needs a credential (for example new DefaultAzureCredential() from @azure/identity).");
    if (hasCs && options.credential) throw new RangeError("credential is only used with fullyQualifiedNamespace; do not set it together with connectionString.");
    this.audit = audit ?? (() => {});
    const clientOptions = { retryOptions: { maxRetries: options.maxRetries ?? 3, timeoutInMs: options.operationTimeoutMs ?? 30_000 } };
    const useApi = options.useManagementApi ?? true;
    if (options.connectionString) {
      const cs = options.connectionString;
      this.openClient = () => new ServiceBusClient(cs, clientOptions);
      if (useApi) this.admin = new ServiceBusAdministrationClient(cs);
    } else {
      const ns = options.fullyQualifiedNamespace!, credential = options.credential!;
      this.openClient = () => new ServiceBusClient(ns, credential, clientOptions);
      if (useApi) this.admin = new ServiceBusAdministrationClient(ns, credential);
    }
  }

  /** Nothing is held open between operations; this exists so callers have one way to finish with an admin. */
  async close(): Promise<void> {}

  private say(line: string): void {
    try { this.audit(line); } catch { /* an audit sink that throws must not lose a replay that already happened */ }
  }

  private receiver(client: ServiceBusClient, entity: { topic: string; subscription?: string }, source: DeadLetterSource): ServiceBusReceiver {
    const options = { subQueueType: source, receiveMode: "peekLock" as const, skipParsingBodyAsJson: true };
    return entity.subscription === undefined ? client.createReceiver(entity.topic, options) : client.createReceiver(entity.topic, entity.subscription, options);
  }

  // -- inspect --------------------------------------------------------------------------------------------
  /** Failed messages of `application`'s subscription to the event `contract`, oldest first. */
  inspectEvents(contract: string, application: string, o: InspectOptions = {}): Promise<FailedMessageRecord[]> {
    const topic = topicFor(contract), subscription = subscriptionFor(application), entity = `${topic}/Subscriptions/${subscription}`;
    return this.peek({ topic, subscription }, entity, o);
  }

  /** Failed messages of the command queue of `endpoint` for `contract`, oldest first. */
  inspectCommands(endpoint: string, contract: string, o: InspectOptions = {}): Promise<FailedMessageRecord[]> {
    const queue = commandQueueFor(endpoint, contract);
    return this.peek({ topic: queue }, queue, o);
  }

  private async peek(target: { topic: string; subscription?: string }, entity: string, o: InspectOptions): Promise<FailedMessageRecord[]> {
    const limit = o.limit ?? 20, source = o.source ?? "deadLetter", showPayload = o.showPayload ?? false;
    checkLimit(limit);
    checkSource(source);
    const client = this.openClient();
    const receiver = this.receiver(client, target, source);
    const records: FailedMessageRecord[] = [];
    try {
      while (records.length < limit) {
        const batch = await receiver.peekMessages(Math.min(PAGE, limit - records.length));
        if (batch.length === 0) break;
        for (const m of batch) records.push(describe(m, entity, nativeAddress(entity, source), source, showPayload));
      }
    } catch (ex) {
      if (isRefused(ex)) throw refusal(TransportCapabilities.FailedMessageInspect, "Inspecting needs receive rights (the Azure Service Bus Data Receiver role) on the entity.", ex);
      if (isMissing(ex)) throw missing(entity, ex);
      throw ex;
    } finally {
      await client.close().catch(() => {});
    }
    return records;
  }

  // -- count ----------------------------------------------------------------------------------------------
  /** How many failed messages `application`'s subscription to `contract` holds: exact from the management API, else counted by peeking. */
  countEvents(contract: string, application: string, source: DeadLetterSource = "deadLetter"): Promise<FailedMessageCount> {
    const topic = topicFor(contract), subscription = subscriptionFor(application);
    return this.count({ topic, subscription }, `${topic}/Subscriptions/${subscription}`, source, this.admin ? async () => this.admin!.getSubscriptionRuntimeProperties(topic, subscription) : undefined);
  }

  /** How many failed messages the command queue of `endpoint` for `contract` holds. */
  countCommands(endpoint: string, contract: string, source: DeadLetterSource = "deadLetter"): Promise<FailedMessageCount> {
    const queue = commandQueueFor(endpoint, contract);
    return this.count({ topic: queue }, queue, source, this.admin ? async () => this.admin!.getQueueRuntimeProperties(queue) : undefined);
  }

  private async count(target: { topic: string; subscription?: string }, entity: string, source: DeadLetterSource, runtime?: () => Promise<{ deadLetterMessageCount: number; transferDeadLetterMessageCount: number }>): Promise<FailedMessageCount> {
    checkSource(source);
    if (runtime) {
      try {
        const p = await runtime();
        return { count: source === "deadLetter" ? p.deadLetterMessageCount : p.transferDeadLetterMessageCount, exact: true, method: "management-api" };
      } catch (ex) {
        if (isRefused(ex)) throw refusal(TransportCapabilities.FailedMessageCount, "Counting with the management API needs Manage rights on the namespace; set useManagementApi: false to count by peeking.", ex);
        if (isMissing(ex)) throw missing(entity, ex);
        throw ex;
      }
    }
    const client = this.openClient();
    const receiver = this.receiver(client, target, source);
    let total = 0;
    try {
      while (total < MAX_COUNT_SCAN) {
        const batch = await receiver.peekMessages(Math.min(PAGE, MAX_COUNT_SCAN - total));
        if (batch.length === 0) return { count: total, exact: true, method: "peek" };
        total += batch.length;
      }
      return { count: total, exact: (await receiver.peekMessages(1)).length === 0, method: "peek" };   // the scan limit was reached: exact only if nothing follows
    } catch (ex) {
      if (isRefused(ex)) throw refusal(TransportCapabilities.FailedMessageCount, "Counting by peeking needs receive rights (the Azure Service Bus Data Receiver role) on the entity.", ex);
      if (isMissing(ex)) throw missing(entity, ex);
      throw ex;
    } finally {
      await client.close().catch(() => {});
    }
  }

  // -- replay ---------------------------------------------------------------------------------------------
  /** Replays dead-lettered messages of `application`'s subscription to the event `contract`: each goes back to the topic addressed to that application only. */
  replayEvents(contract: string, application: string, o: ReplayOptions = {}): Promise<ReplayReport> {
    if (!contract?.trim() || !application?.trim()) throw new RangeError("contract and application are required");
    const topic = topicFor(contract), subscription = subscriptionFor(application);
    return this.replay({ topic, subscription }, topic, application, `${topic}/Subscriptions/${subscription}`, o);
  }

  /** Replays dead-lettered commands of the queue of `endpoint` for `contract` back into that queue. */
  replayCommands(endpoint: string, contract: string, o: ReplayOptions = {}): Promise<ReplayReport> {
    if (!endpoint?.trim() || !contract?.trim()) throw new RangeError("endpoint and contract are required");
    const queue = commandQueueFor(endpoint, contract);
    return this.replay({ topic: queue }, queue, null, queue, o);
  }

  private async replay(target: { topic: string; subscription?: string }, sendTo: string, targetApplication: string | null, entity: string, o: ReplayOptions): Promise<ReplayReport> {
    const wanted = o.messageIds && o.messageIds.length > 0 ? new Set(o.messageIds) : null;
    const limit = wanted?.size ?? o.limit ?? 10;   // naming ids takes exactly those, whatever limit says
    checkLimit(limit, "limit (or the number of ids)");
    const dryRun = o.dryRun ?? false;
    const replayed: string[] = [];
    let failure: string | null = null;
    let incomplete = false;
    const client = this.openClient();
    const receiver = this.receiver(client, target, "deadLetter");
    const sender = dryRun ? undefined : client.createSender(sendTo);
    const held: ServiceBusReceivedMessage[] = [];        // locked but not replayed: kept locked so the next receive moves on, released at the end
    let unhandled: ServiceBusReceivedMessage[] = [];     // received in the current batch and not looked at yet: a refusal midway must not leave them locked
    try {
      if (dryRun) {
        // Peek: a dry run takes no lock and changes no delivery count. It reaches as far as a real run would (the scan cap) and reports `incomplete` by the same rule.
        let peekedCount = 0;
        while (replayed.length < limit && !incomplete) {
          if (peekedCount >= MAX_LIMIT) { incomplete = true; break; }
          const peeked = await receiver.peekMessages(Math.min(PAGE, MAX_LIMIT - peekedCount));
          if (peeked.length === 0) break;
          peekedCount += peeked.length;
          for (const m of peeked) {
            const id = idOf(m);
            if (wanted && !wanted.has(id)) continue;
            if (replayed.length >= limit) { incomplete = true; break; }
            replayed.push(id);
            this.say(`replay dry-run ${entity} ${id}`);
          }
        }
        if (wanted === null && replayed.length >= limit) incomplete = true;   // the limit stopped the run: more may remain
        return { messageIds: replayed, incomplete, failure: null, dryRun: true };
      }

      let scanned = 0;
      const seen = new Set<string>();
      while (replayed.length < limit && failure === null) {
        if (scanned >= MAX_LIMIT) { incomplete = true; break; }
        // Never receive more than the run may still take, so nothing is locked only to be put back (selecting by id is the exception: the others are released).
        const take = Math.min(PAGE, wanted ? MAX_LIMIT - scanned : Math.min(limit - replayed.length, MAX_LIMIT - scanned));
        const batch = await receiver.receiveMessages(take, { maxWaitTimeInMs: 2000 });
        if (batch.length === 0) break;   // nothing more is available; messages locked by another operator are not returned, so they are skipped
        scanned += batch.length;
        let repeated = false;
        unhandled = [...batch];
        for (const original of batch) {
          unhandled = unhandled.filter((m) => m !== original);
          const seq = seqOf(original);
          if (seen.has(seq)) { repeated = true; held.push(original); continue; }
          seen.add(seq);
          const id = idOf(original);
          if (failure !== null || replayed.length >= limit || (wanted && !wanted.has(id))) { held.push(original); continue; }
          try {
            await sender!.sendMessages(buildCopy(original, targetApplication, entity));
          } catch (ex) {
            held.push(original);
            if (isMissing(ex)) throw missingDestination(sendTo, ex);
            if (isRefused(ex)) throw ex;
            failure = `The copy of ${id} was not accepted (${errName(ex)}: ${errText(ex)}); the original stays in the dead-letter queue and the replay stopped.`;
            this.say(`replay stopped ${entity} ${id}: ${failure}`);
            continue;
          }
          try {
            await receiver.completeMessage(original);
          } catch (ex) {
            // The copy was accepted but the original could not be settled (lock lost): a duplicate is possible, which at-least-once delivery and the inbox tolerate. Stop so an operator looks.
            failure = `The copy of ${id} was accepted but the original could not be removed (${errName(ex)}); running the replay again replays it again.`;
            this.say(`replay stopped ${entity} ${id}: ${failure}`);
            replayed.push(id);
            held.push(original);
            continue;
          }
          replayed.push(id);
          this.say(`replayed ${entity} ${id}`);
        }
        if (repeated) break;
      }
    } catch (ex) {
      if (replayed.length > 0 && !dryRun && (isRefused(ex) || isMissing(ex) || ex instanceof TransportResourceMissingError)) {
        // Some messages are already gone from the dead-letter queue: the caller must learn which, so this is a report, not an exception.
        failure = `The replay stopped after ${replayed.length} message(s): ${errName(ex)}: ${errText(ex)}`;
        this.say(`replay stopped ${entity}: ${failure}`);
        return { messageIds: replayed, incomplete: false, failure, dryRun: false };
      }
      if (isRefused(ex)) throw refusal(TransportCapabilities.FailedMessageReplay, "Replaying needs receive rights on the dead-letter queue and send rights on the destination (the Azure Service Bus Data Receiver and Data Sender roles).", ex);
      if (isMissing(ex)) throw missing(entity, ex);
      throw ex;
    } finally {
      for (const m of [...held, ...unhandled]) await receiver.abandonMessage(m).catch(() => {});   // the lock expired or the link closed: the message is free again
      await client.close().catch(() => {});
    }
    if (wanted === null && replayed.length >= limit && failure === null) incomplete = true;   // the limit stopped the run: more may remain (naming ids is complete when they were handled)
    return { messageIds: replayed, incomplete, failure, dryRun: false };
  }
}
