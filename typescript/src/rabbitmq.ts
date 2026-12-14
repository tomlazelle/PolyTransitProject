import { randomUUID } from "node:crypto";
import amqp from "amqplib";
import type { ConfirmChannel, ConsumeMessage, RecoveringChannelModel } from "amqplib";
import type { ContractIdentity } from "./contracts.js";
import { H, utcNow } from "./envelope.js";
import {
  EndpointNotFoundError, PublishOutcomeUnknownError, PublishRejectedError, StartupError, TopologyConflictError, TransportUnavailableError, UnroutableMessageError,
} from "./errors.js";
import { NOTIFICATION_EXCHANGE } from "./notifications.js";
import { readRetryCount } from "./pipeline.js";
import type { RetrySchedule } from "./retry.js";
import * as topology from "./topology.js";
import {
  TransportCapabilities, type ConsumeSettings, type ConsumerEndpoint, type ConsumerTransport, type InboundTransportMessage, type MessageTransport,
  type NotificationTransport, type OutboundTransportMessage, type PublishOptions, type RequestTransport,
} from "./transport.js";

export interface RabbitMqTransportOptions {
  applicationName: string;
  amqpUrl: string;
  /** Unacknowledged deliveries per channel, 1-65535. Default 16. */
  prefetch?: number;
  /**
   * Queue type of the consumer, invalid and error queues: "classic" (default; declares no type, so existing queues are untouched) or "quorum".
   * Retry wait queues are always quorum. Changing the type of a queue that already exists fails startup with TopologyConflictError; the SDK
   * never deletes or alters a queue (docs/topology.md).
   */
  queueType?: topology.QueueType;
  /** Per-contract overrides of `queueType`, keyed by lower-case contract name. */
  contractQueueTypes?: Record<string, topology.QueueType>;
  /** How long publish() waits for the broker's confirm (ms) before the outcome is "unknown". Default 30000. */
  confirmTimeoutMs?: number;
  /** Reject publish() with UnroutableMessageError when no queue is bound to the contract's exchange. Off by default. */
  failOnUnroutable?: boolean;
  /** Delay between automatic reconnect attempts (ms, with backoff). Default 1000. */
  networkRecoveryIntervalMs?: number;
  /** How long stopConsuming() waits for in-flight handlers (ms). `Messaging` passes its own through ConsumeSettings. Default 30000. */
  shutdownTimeoutMs?: number;
  logger?: { info(msg: string): void; warn(msg: string): void; error(msg: string): void };
}

export function normalizeHeaders(raw: Record<string, unknown> | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(raw ?? {})) {
    if (v === null || v === undefined) continue;
    out[k] = Buffer.isBuffer(v) ? v.toString("utf8") : String(v);
  }
  return out;
}

const errorText = (e: unknown): string => (e instanceof Error ? e.message : String(e));
const silent = { info() {}, warn() {}, error() {} };

interface Plan {
  endpoints: ConsumerEndpoint[];
  settings: ConsumeSettings;
}

/** The RabbitMQ adapter: the amqplib connection, topology, publisher confirms, consumers, settlement, reply queues and notifications. */
export class RabbitMqTransport implements MessageTransport, ConsumerTransport, RequestTransport, NotificationTransport {
  readonly provider = "rabbitmq";
  readonly capabilities: number;
  private readonly app: string;
  private readonly url: string;
  private readonly prefetch: number;
  private readonly queueType: topology.QueueType;
  private readonly contractQueueTypes: Map<string, topology.QueueType>;   // a Map: a plain object would inherit keys such as "constructor"
  private readonly confirmTimeoutMs: number;
  private readonly failOnUnroutable: boolean;
  private readonly recoveryMs: number;
  private shutdownTimeoutMs: number;
  private readonly log: NonNullable<RabbitMqTransportOptions["logger"]>;

  private readonly publishes = new Map<string, ContractIdentity>();
  private connection?: RecoveringChannelModel;
  private model?: { createChannel(): Promise<any> };
  private channel?: ConfirmChannel;
  private connected = false;
  private initialSetupDone = false;
  /** Set when queues could not be restored after a reconnect because of a conflict; makes isReady false until a restart. */
  private topologyConflict?: TopologyConflictError;
  private plan?: Plan;
  private onReply?: (m: InboundTransportMessage) => void;
  private onNotification?: (body: Buffer) => Promise<void>;
  private readonly reconnectCallbacks: (() => Promise<void>)[] = [];
  private readonly inflight = new Set<Promise<void>>();
  private readonly consumerTags: string[] = [];
  private notifyChannel?: { cancel(tag: string): Promise<unknown> };
  private notifyTag?: string;
  private warnedOverrides = false;
  /** Message ids the broker returned as unroutable (mandatory publishes). The basic.return arrives before the ack. */
  private readonly returned = new Set<string>();
  private reply?: string;

  constructor(options: RabbitMqTransportOptions) {
    this.app = options.applicationName;
    this.url = options.amqpUrl;
    this.prefetch = options.prefetch ?? 16;
    if (!topology.validPrefetch(this.prefetch)) throw new RangeError(`prefetch must be an integer from 1 to 65535, not ${options.prefetch}`);
    for (const contract of Object.keys(options.contractQueueTypes ?? {}))
      if (contract !== contract.toLowerCase()) throw new RangeError(`contractQueueTypes key '${contract}' must be the lower-case contract name`);
    this.queueType = options.queueType ?? "classic";
    for (const [where, value] of [["queueType", this.queueType], ...Object.entries(options.contractQueueTypes ?? {}).map(([c, t]) => [`contractQueueTypes[${c}]`, t] as const)] as const)
      if (!topology.validQueueType(value)) throw new RangeError(`${where} '${String(value)}' is not supported; use 'classic' or 'quorum'`);
    this.contractQueueTypes = new Map(Object.entries(options.contractQueueTypes ?? {}));
    this.confirmTimeoutMs = options.confirmTimeoutMs ?? 30_000;
    this.failOnUnroutable = options.failOnUnroutable ?? false;
    this.recoveryMs = options.networkRecoveryIntervalMs ?? 1_000;
    this.shutdownTimeoutMs = options.shutdownTimeoutMs ?? 30_000;
    this.log = options.logger ?? silent;
    this.capabilities = TransportCapabilities.Events | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply
      | TransportCapabilities.EventRouteProvisioning | TransportCapabilities.CreatesResources | TransportCapabilities.Notifications
      | (this.failOnUnroutable ? TransportCapabilities.UnroutableDetection : 0);
  }

  get applicationName(): string {
    return this.app;
  }

  get isReady(): boolean {
    return this.connected && this.topologyConflict === undefined;
  }

  get replyAddress(): string | undefined {
    return this.reply;
  }

  declarePublisher(contract: ContractIdentity): void {
    this.publishes.set(contract.name, contract);
  }

  /** Declare the event's exchange now (idempotent) and keep it declared across reconnects. */
  async ensureEventRoute(contract: ContractIdentity): Promise<void> {
    const ch = this.channel;
    if (!ch || !this.isReady) throw new TransportUnavailableError("Cannot declare the event route: the RabbitMQ connection is not ready (not started, or recovering).");
    try {
      await ch.assertExchange(topology.exchangeName(contract.name), "fanout", { durable: true });
    } catch (ex) {
      this.channel = undefined;   // a failed declare closes the channel: fail publishes fast until the reconnect
      throw new TransportUnavailableError(`Cannot declare the exchange for ${contract}: ${(ex as Error).message}`, { cause: ex });
    }
    this.publishes.set(contract.name, contract);
  }

  // -- lifecycle ------------------------------------------------------------------------------------------
  async start(): Promise<void> {
    try {
      this.connection = await amqp.connect(this.url, {
        // amqplib leaves Nagle's algorithm on; with the peer's delayed ACK a publish whose frames exceed the first segment then waits ~40 ms for
        // its confirm (found by the benchmark harness: sequential confirmed publishes of 4 KB took 43 ms instead of 0.2 ms). Every other SDK sends without delay.
        noDelay: true,
        recovery: {
          initialDelay: this.recoveryMs,
          maxDelay: Math.max(this.recoveryMs, 30_000),
          initialMaxRetries: 0, // fail fast on the first connect; Messaging.start() owns startup retry
          setup: async (model: any) => this.setup(model),
        },
      });
    } catch (ex) {
      for (let e: unknown = ex, depth = 0; e && depth < 5; e = (e as { cause?: unknown }).cause, depth++) if (e instanceof TopologyConflictError) throw e;
      throw new StartupError(`RabbitMQ unavailable: ${(ex as Error).message}`, true, { cause: ex });
    }
    this.connection.on("error", (e: Error) => this.log.warn(`RabbitMQ connection error: ${e.message}`));
    this.connection.on("disconnect", (e: Error) => {
      this.connected = false;
      if (this.connection) this.log.warn(`RabbitMQ connection lost: ${e.message}; automatic recovery will reconnect`);
    });
    this.connection.on("connect", () => {
      if (this.initialSetupDone) this.log.info("RabbitMQ connection recovered");
    });
    this.initialSetupDone = true;
  }

  async stop(): Promise<void> {
    this.connected = false;
    this.initialSetupDone = false;
    this.plan = undefined;
    this.onReply = undefined;
    this.onNotification = undefined;
    this.reconnectCallbacks.length = 0;
    this.reply = undefined;
    const c = this.connection;
    this.connection = undefined;
    this.channel = undefined;
    this.model = undefined;
    this.topologyConflict = undefined;
    try {
      await c?.close();
    } catch {
      /* already closed */
    }
  }

  /** Runs after every successful (re)connect: recreate the channel, topology and consumers. */
  private async setup(model: { createConfirmChannel(): Promise<ConfirmChannel>; createChannel(): Promise<any> }): Promise<void> {
    const ch = await model.createConfirmChannel();
    ch.on("error", (e: Error) => this.log.warn(`RabbitMQ channel error: ${e.message}`));
    ch.on("return", (msg) => {
      if (msg.properties.correlationId) this.returned.add(msg.properties.correlationId);
    });
    await ch.prefetch(this.prefetch);
    for (const id of this.publishes.values()) await ch.assertExchange(topology.exchangeName(id.name), "fanout", { durable: true });
    this.model = model;
    this.channel = ch;
    this.consumerTags.length = 0;
    this.reply = undefined;
    if (this.initialSetupDone) {
      // A reconnect: restore consumers, the reply queue and notifications, then let the core reconcile what it may have missed.
      await this.apply(ch, true);
      if (this.onNotification) {
        for (const cb of this.reconnectCallbacks)
          void cb().catch((e: unknown) => this.log.error(`Reconciling contracts after a reconnect failed: ${errorText(e)}`));
      }
    }
    this.connected = true;
  }

  /** Applies the registered consumers, reply queue and notifications to the current channel (first start, and every recovery). */
  private async apply(ch: ConfirmChannel, recovery: boolean): Promise<void> {
    this.topologyConflict = undefined;
    if (this.plan) {
      this.warnUnusedQueueOverrides(this.plan.endpoints);
      const { endpoints, settings } = this.plan;
      // Declare every queue first, then start consuming: a conflicting queue fails startup before any handler can run.
      const queues = new Map<ConsumerEndpoint, string>();
      for (const e of endpoints) queues.set(e, await this.declareConsumer(ch, e, settings.retry, recovery));
      for (const e of endpoints) await this.startConsumer(ch, e, queues.get(e)!, settings.retry);
    }
    if (this.onReply) await this.startReplyQueue(ch, this.onReply);
    if (this.onNotification) await this.startNotificationConsumer(this.onNotification);
  }

  private async applyOrFail(recoveryAware: boolean): Promise<void> {
    const ch = this.channel;
    if (!ch) throw new TransportUnavailableError("The RabbitMQ transport is not started.");
    try {
      await this.apply(ch, recoveryAware);
    } catch (ex) {
      if (ex instanceof StartupError) throw ex;   // includes TopologyConflictError: a configuration problem, not an outage
      throw new StartupError(`RabbitMQ unavailable: ${errorText(ex)}`, true, { cause: ex });
    }
  }

  // -- consuming ------------------------------------------------------------------------------------------
  consumerName(contract: ContractIdentity, command: boolean): string {
    return command ? topology.commandQueueName(this.app, contract.name) : topology.queueName(this.app, contract.name);
  }

  async startConsuming(endpoints: ConsumerEndpoint[], settings: ConsumeSettings): Promise<void> {
    this.plan = { endpoints, settings };
    this.shutdownTimeoutMs = settings.shutdownTimeoutMs;
    await this.applyOrFail(false);
  }

  async stopConsuming(): Promise<void> {
    if (this.notifyChannel && this.notifyTag) await this.notifyChannel.cancel(this.notifyTag).catch(() => undefined);
    this.notifyChannel = this.notifyTag = undefined;
    const ch = this.channel;
    for (const tag of this.consumerTags.splice(0)) {
      try {
        await ch?.cancel(tag);
      } catch {
        /* connection already down */
      }
    }
    if (this.inflight.size) {
      let timer: NodeJS.Timeout | undefined;
      const timedOut = await Promise.race([
        Promise.allSettled([...this.inflight]).then(() => false),
        new Promise<boolean>((r) => (timer = setTimeout(() => r(true), this.shutdownTimeoutMs))),
      ]);
      clearTimeout(timer);
      if (timedOut) this.log.warn(`Shutdown timeout: ${this.inflight.size} in-flight handler(s) abandoned; their messages are redelivered`);
    }
  }

  /** Declares a durable queue. A mismatch with an existing queue is a 406 from the broker, reported as TopologyConflictError; nothing is deleted or altered. */
  private async declareQueue(ch: ConfirmChannel, name: string, queueType: topology.QueueType, recovery: boolean, args?: Record<string, unknown>, waitQueue = false): Promise<void> {
    const merged = args ?? topology.queueArguments(queueType);
    try {
      await ch.assertQueue(name, { durable: true, ...(Object.keys(merged).length ? { arguments: merged } : {}) });
    } catch (ex) {
      if ((ex as { code?: number }).code === 406) {
        const conflict = new TopologyConflictError(name, queueType, (ex as Error).message, waitQueue, { cause: ex });
        // After startup this runs on a reconnect, where nothing awaits it: say so loudly instead of leaving only generic connection warnings.
        if (recovery) {
          this.topologyConflict = conflict;
          this.channel = undefined;   // the 406 closed it: fail publishes fast instead of using a dead channel
          this.log.error(`Topology conflict while restoring queues after a reconnect: ${conflict.message}`);
        }
        throw conflict;
      }
      throw ex;
    }
  }

  private warnUnusedQueueOverrides(endpoints: ConsumerEndpoint[]): void {
    if (this.warnedOverrides) return;
    this.warnedOverrides = true;
    const used = new Set(endpoints.map((e) => e.contract.name));
    for (const k of this.contractQueueTypes.keys()) if (!used.has(k)) this.log.warn(`contractQueueTypes has an entry for '${k}', which this application does not consume; the default queue type applies to its queues`);
  }

  /** Declares the consumer, invalid, error and retry wait queues of one contract and returns the consumer queue name. */
  private async declareConsumer(ch: ConfirmChannel, endpoint: ConsumerEndpoint, retry: RetrySchedule, recovery: boolean): Promise<string> {
    const identity = endpoint.contract, command = endpoint.command;
    const exchange = topology.exchangeName(identity.name);
    // A command handler consumes its own queue, bound to nothing: it never sees events of the same contract (docs/commands.md).
    const queue = this.consumerName(identity, command);
    if (!command) await ch.assertExchange(exchange, "fanout", { durable: true });
    const queueType = this.contractQueueTypes.get(identity.name) ?? this.queueType;
    for (const q of [queue, topology.invalidQueueName(queue), topology.errorQueueName(queue)]) await this.declareQueue(ch, q, queueType, recovery);
    if (!command) await ch.bindQueue(queue, exchange, "");
    // One uniform-TTL wait queue per retry delay; expiry dead-letters back to the consumer queue (docs/adr/001).
    for (const delayMs of retry.tiers()) {
      await this.declareQueue(ch, topology.retryQueueName(queue, delayMs), "quorum", recovery, {
        "x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
        "x-message-ttl": delayMs, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": queue }, true);
    }
    return queue;
  }

  private async startConsumer(ch: ConfirmChannel, endpoint: ConsumerEndpoint, queue: string, retry: RetrySchedule): Promise<void> {
    const { consumerTag } = await ch.consume(queue, (msg) => {
      if (!msg) return;
      const p = this.process(ch, msg, endpoint, queue, retry).finally(() => this.inflight.delete(p));
      this.inflight.add(p);
    });
    this.consumerTags.push(consumerTag);
  }

  private async process(ch: ConfirmChannel, msg: ConsumeMessage, endpoint: ConsumerEndpoint, queue: string, retry: RetrySchedule): Promise<void> {
    const headers = normalizeHeaders(msg.properties.headers);
    const inbound: InboundTransportMessage = { body: msg.content, headers, messageId: msg.properties.messageId };
    const result = await endpoint.handler.handle(inbound);
    let failed = false;   // set when the message reached its final failure: the core may tell the caller after the settle
    try {
      switch (result.disposition) {
        case "ack":
          ch.ack(msg);
          break;
        case "invalid":
          await this.republish(ch, topology.invalidQueueName(queue), queue, msg, {
            [H.invalidReason]: result.reason ?? "invalid message",
            [H.invalidErrors]: JSON.stringify(result.errors.map((e) => ({ path: e.path, message: e.message }))),
            [H.invalidTimestamp]: utcNow(),
            [H.invalidConsumer]: this.app,
          });
          ch.ack(msg);
          failed = true;
          break;
        case "retry":
        {
          const failedAttempts = readRetryCount(headers) + 1;
          const delayMs = retry.delayMs(failedAttempts);
          await this.republish(ch, delayMs === 0 ? queue : topology.retryQueueName(queue, delayMs), queue, msg, {
            [H.retryCount]: String(failedAttempts),
            [H.retryReason]: result.reason ?? "consumer failed",
            [H.retryTimestamp]: utcNow(),
          });
        }
          ch.ack(msg);
          break;
        case "defer": {
          // Look again later without spending an attempt: same x-retry-count, parked in a wait queue.
          const delayMs = retry.delayMs(Math.max(1, readRetryCount(headers)));
          const parked = delayMs > 0 && retry.tiers().includes(delayMs);
          if (!parked) await new Promise((r) => setTimeout(r, 1000)); // no wait queue to use: pause here instead
          await this.republish(ch, parked ? topology.retryQueueName(queue, delayMs) : queue, queue, msg, { [H.retryReason]: result.reason ?? "deferred" });
          ch.ack(msg);
          break;
        }
        case "fault":
          await this.republish(ch, topology.errorQueueName(queue), queue, msg, {
            [H.errorReason]: result.reason ?? "consumer failed",
            [H.errorTimestamp]: utcNow(),
            [H.errorConsumer]: this.app,
          });
          ch.ack(msg);
          failed = true;
          break;
        case "discard":
          ch.reject(msg, false);
          failed = true;
          break;
      }
    } catch (ex) {
      // Never lose a message: give it back to the broker. If the channel is gone the broker redelivers anyway.
      this.log.error(`Could not settle message; requeueing: ${(ex as Error).message}`);
      await new Promise((r) => setTimeout(r, 1000)); // avoid a hot redelivery loop when the retry/error queue is broken
      try {
        ch.nack(msg, false, true);
      } catch {
        /* channel closed */
      }
      return;
    }
    if (failed && endpoint.handler.notifyFailure) await endpoint.handler.notifyFailure(inbound, result);
  }

  /**
   * Confirmed, mandatory copy via the default exchange: a missing target queue fails (the original is requeued), never drops.
   * The broker's own x-death bookkeeping is dropped; x-retry-* replaces it.
   */
  private republish(ch: ConfirmChannel, queue: string, originalQueue: string, original: ConsumeMessage, extra: Record<string, string>): Promise<void> {
    const p = original.properties;
    const headers: Record<string, unknown> = { ...p.headers };
    for (const k of Object.keys(headers)) if (k === "x-death" || k.startsWith("x-first-death-")) delete headers[k];
    Object.assign(headers, { [H.originalQueue]: originalQueue }, extra);
    const transferId = randomUUID();   // returns carry the properties back; correlate per transfer, not by the optional message id
    return new Promise<void>((resolve, reject) => {
      ch.sendToQueue(
        queue, original.content,
        { contentType: p.contentType, messageId: p.messageId, correlationId: transferId, persistent: true, mandatory: true, headers },
        (err) => {
          if (err) return reject(err);
          if (this.returned.delete(transferId)) return reject(new Error(`queue '${queue}' does not exist (message returned)`));
          resolve();
        },
      );
    });
  }

  // -- publishing -----------------------------------------------------------------------------------------
  async publish(message: OutboundTransportMessage, options: PublishOptions = {}): Promise<void> {
    const ch = this.channel;
    if (!ch || !this.isReady) throw new TransportUnavailableError("Cannot publish: the RabbitMQ connection is not ready (not started, or recovering).");
    const identity = message.contract, endpoint = message.endpoint, signal = options.signal;
    signal?.throwIfAborted();   // aborted before the send: nothing was sent
    // A command goes to the default exchange, which routes by queue name; mandatory makes a missing queue come back.
    const mandatory = this.failOnUnroutable || endpoint !== undefined;
    const exchange = endpoint !== undefined ? "" : topology.exchangeName(identity.name);
    const routingKey = endpoint !== undefined ? topology.commandQueueName(endpoint, identity.name) : "";
    const transferId = randomUUID();
    const props = {
      contentType: "application/json", messageId: message.headers[H.messageId], correlationId: transferId, persistent: message.persistent ?? true,
      headers: message.headers, mandatory,
      ...(message.ttlMs !== undefined ? { expiration: String(Math.ceil(message.ttlMs)) } : {}),
    };

    let returnedByBroker = false;
    let timer: NodeJS.Timeout | undefined;
    let onAbort: (() => void) | undefined;
    try {
      await new Promise<void>((resolve, reject) => {
        try {
          // Throws synchronously if the channel is closed: nothing was sent.
          ch.publish(exchange, routingKey, message.body, props, (err) => (err ? reject(err) : resolve()));
        } catch (ex) {
          reject(new TransportUnavailableError(`Cannot publish: ${(ex as Error).message}; the message was not sent.`, { cause: ex }));
          return;
        }
        // From here the message is on the wire: a timeout, a lost connection or an abort leaves the outcome unknown.
        timer = setTimeout(() => reject(new PublishOutcomeUnknownError(
          `RabbitMQ did not confirm the message for ${identity} within ${this.confirmTimeoutMs / 1000}s. It may or may not have been accepted.`,
        )), this.confirmTimeoutMs);
        if (signal) {
          onAbort = () => reject(signal.reason);
          signal.addEventListener("abort", onAbort, { once: true });
        }
      });
    } catch (ex) {
      if (ex instanceof TransportUnavailableError) throw ex;
      if (signal?.aborted && ex === signal.reason) throw ex;
      // amqplib's confirm callback is invoked with an error for a nack and for a channel that closed first.
      if (/nack/i.test((ex as Error)?.message ?? "")) {
        throw new PublishRejectedError(`RabbitMQ rejected the message for ${identity} (negative acknowledgement).`, { cause: ex });
      }
      throw new PublishOutcomeUnknownError(
        `The broker connection failed before the message for ${identity} was confirmed: ${(ex as Error)?.message}. It may or may not have been accepted.`,
        { cause: ex },
      );
    } finally {
      clearTimeout(timer);
      if (onAbort) signal?.removeEventListener("abort", onAbort);
      // A basic.return followed by a timeout, nack or cancel must not leave its entry behind.
      returnedByBroker = mandatory && this.returned.delete(transferId);
    }
    if (returnedByBroker) {
      if (endpoint !== undefined)
        throw new EndpointNotFoundError(
          endpoint, `RabbitMQ returned the command for ${identity}: endpoint '${endpoint}' does not exist (no worker of it has ever started), so it was not delivered.`,
        );
      throw new UnroutableMessageError(
        `RabbitMQ accepted the message for ${identity} but no queue is bound to its exchange (nobody is subscribed), so it was dropped.`,
      );
    }
  }

  // -- request / response ---------------------------------------------------------------------------------
  validateReplyOwner(applicationName: string): void {
    if (!topology.validReplyAddress(topology.replyQueueName(applicationName, "0".repeat(32))))
      throw new Error(`applicationName '${applicationName}' cannot own a reply queue: it must be a valid endpoint name.`);
  }

  isValidReplyAddress(address: unknown): address is string {
    return topology.validReplyAddress(address as string);
  }

  async startReplyConsumer(onReply: (message: InboundTransportMessage) => void): Promise<void> {
    this.onReply = onReply;
    await this.applyReplyOnly();
  }

  private async applyReplyOnly(): Promise<void> {
    const ch = this.channel;
    if (!ch || !this.onReply) throw new TransportUnavailableError("The RabbitMQ transport is not started.");
    try {
      await this.startReplyQueue(ch, this.onReply);
    } catch (ex) {
      throw new StartupError(`RabbitMQ unavailable: ${errorText(ex)}`, true, { cause: ex });
    }
  }

  private async startReplyQueue(ch: ConfirmChannel, onReply: (m: InboundTransportMessage) => void): Promise<void> {
    // A fresh name on every (re)connect: the old queue went away with the old connection.
    const name = topology.replyQueueName(this.app, randomUUID().replaceAll("-", ""));
    await ch.assertQueue(name, { durable: false, exclusive: true, autoDelete: true });
    await ch.consume(name, (msg) => {
      if (msg) onReply({ body: msg.content, headers: normalizeHeaders(msg.properties.headers), messageId: msg.properties.messageId });
    }, { noAck: true });
    this.reply = name;
  }

  /** Non-persistent, mandatory, to the default exchange: a returned reply means the caller is gone and there is nobody to tell. */
  async publishReply(replyTo: string, message: OutboundTransportMessage): Promise<void> {
    const ch = this.channel;
    if (!ch) throw new TransportUnavailableError("Cannot reply: the broker channel is closed (recovering).");
    const transferId = randomUUID();
    let timer: NodeJS.Timeout | undefined;
    try {
      await new Promise<void>((resolve, reject) => {
        timer = setTimeout(() => reject(new Error(`RabbitMQ did not confirm the response within ${this.confirmTimeoutMs / 1000}s`)), this.confirmTimeoutMs);
        try {
          ch.publish("", replyTo, message.body,
            { contentType: "application/json", messageId: message.headers[H.messageId], correlationId: transferId, persistent: false, mandatory: true, headers: message.headers },
            (err) => (err ? reject(err) : resolve()));
        } catch (ex) {
          reject(new TransportUnavailableError(`Cannot reply: ${(ex as Error).message}`, { cause: ex }));
        }
      });
    } finally {
      clearTimeout(timer);
      if (this.returned.delete(transferId)) this.log.info(`Dropped the response to request ${message.headers[H.inReplyTo]}: its caller's reply queue no longer exists`);
    }
  }

  // -- notifications --------------------------------------------------------------------------------------
  onReconnect(callback: () => Promise<void>): void {
    if (!this.reconnectCallbacks.includes(callback)) this.reconnectCallbacks.push(callback);   // idempotent: a restart registers it again
  }

  async startNotifications(onNotification: (body: Buffer) => Promise<void>): Promise<void> {
    this.onNotification = onNotification;
    try {
      await this.startNotificationConsumer(onNotification);
    } catch (ex) {
      throw new StartupError(`RabbitMQ unavailable: ${errorText(ex)}`, true, { cause: ex });
    }
  }

  private async startNotificationConsumer(onNotification: (body: Buffer) => Promise<void>): Promise<void> {
    const model = this.model;
    if (!model) throw new TransportUnavailableError("The RabbitMQ transport is not started.");
    const ch = await model.createChannel();
    ch.on("error", (e: Error) => this.log.warn(`RabbitMQ notification channel error: ${e.message}`));
    await ch.assertExchange(NOTIFICATION_EXCHANGE, "fanout", { durable: true });
    // Exclusive and auto-delete: this instance's own copy of every notification (no competing consumers). A fresh name on every
    // (re)connect, because the old queue went away with the old connection.
    const queue = `${this.app}.contract-events.${randomUUID().replaceAll("-", "")}`;
    await ch.assertQueue(queue, { durable: false, exclusive: true, autoDelete: true });
    await ch.bindQueue(queue, NOTIFICATION_EXCHANGE, "");
    const { consumerTag } = await ch.consume(queue, (msg: ConsumeMessage | null) => {
      if (!msg) return;
      const running = onNotification(msg.content);
      this.inflight.add(running);   // stop waits for a running handler, like any consumer
      void running.finally(() => this.inflight.delete(running));
    }, { noAck: true }); // best effort: nothing is redelivered
    this.notifyChannel = ch;
    this.notifyTag = consumerTag;
  }
}
