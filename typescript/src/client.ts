import { randomUUID } from "node:crypto";
import amqp from "amqplib";
import type { ConfirmChannel, ConsumeMessage, RecoveringChannelModel } from "amqplib";
import { ContractIdentity, SchemaValidator, type Contract } from "./contracts.js";
import { H, PROTOCOL_VERSION } from "./envelope.js";
import {
  ContractValidationError, PublishOutcomeUnknownError, PublishRejectedError, StartupError, TransportUnavailableError,
  UnroutableMessageError, EndpointNotFoundError,
} from "./errors.js";
import { ConsumerPipeline, readRetryCount, type AcceptedVersions, type Handler } from "./pipeline.js";
import { ContractStore, type RefreshResult } from "./refresh.js";
import { RegistryClient, type RegistryToken } from "./registry.js";
import {
  NOTIFICATION_EXCHANGE, NotificationDeduper, parseNotification, type ContractPublished, type NotificationHandler, type ResyncHandler,
} from "./notifications.js";
import * as topology from "./topology.js";
import * as telemetry from "./telemetry.js";
import { RetrySchedule } from "./retry.js";
import { InboxGuard, type InboxOptions, type InboxStore } from "./inbox.js";

export interface MessagingOptions {
  applicationName: string;
  registryUrl: string;
  /** Bearer token for the Contract Registry, or a function returning one (called before every request, so rotation works). */
  registryToken?: RegistryToken;
  amqpUrl: string;
  /** Unacknowledged deliveries per channel. Default 16. */
  prefetch?: number;
  /** Total delivery attempts before the error queue. Default 5. */
  maxConsumerAttempts?: number;
  /** Delay before the first retry, waited out inside the broker (ms). 0 = redeliver immediately. Default 1000. */
  retryInitialDelayMs?: number;
  /** Cap for the retry delay (ms). Default 60000. */
  retryMaxDelayMs?: number;
  /** Multiplier applied to the delay on each further retry. Default 2. */
  retryBackoffFactor?: number;
  /** Wait either the delay or half of it, to spread out retries. Default true. */
  retryJitter?: boolean;
  /**
   * Opt in to duplicate suppression: a message id a consumer already processed is acknowledged without running its handler.
   * See docs/idempotency.md for what this does and does not guarantee.
   */
  inbox?: InboxStore;
  inboxOptions?: InboxOptions;
  /** Drop failing messages instead of retrying them. Default false. */
  discardOnFailure?: boolean;
  /** Window (ms) in which an unreachable registry or broker is retried at startup. Default 0 (fail fast). */
  startupRetryTimeoutMs?: number;
  /** How long stop() waits for in-flight handlers (ms). Default 30000. */
  shutdownTimeoutMs?: number;
  /** How long publish() waits for the broker's confirm (ms) before the outcome is "unknown". Default 30000. */
  confirmTimeoutMs?: number;
  /**
   * Reject publish() with UnroutableMessageError when no queue is bound to the contract's exchange. Off by default: with
   * publish/subscribe, having no subscriber yet is normal and the broker silently drops the message.
   */
  failOnUnroutable?: boolean;
  /** Reconcile every configured contract with the registry this often (ms); 0 (default) turns it off. See docs/contract-refresh.md. */
  contractRefreshIntervalMs?: number;
  /** Refresh a configured contract when the registry announces it (notifications are started for you). Default false. */
  refreshOnNotification?: boolean;
  /**
   * Emit publish / receive / handler spans and write and read the W3C `traceparent` header (needs `@opentelemetry/api`; see
   * docs/observability.md). `false` turns all of it off; correlation and causation ids still work. Default true: nothing happens
   * unless an OpenTelemetry tracer provider is registered.
   */
  tracing?: boolean;
  /** Delay between automatic reconnect attempts (ms, with backoff). Default 1000. */
  networkRecoveryIntervalMs?: number;
  logger?: Logger;
}

export interface Logger {
  info(msg: string): void;
  warn(msg: string): void;
  error(msg: string): void;
}

const silent: Logger = { info() {}, warn() {}, error() {} };
const utcNow = () => new Date().toISOString();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function normalizeHeaders(raw: Record<string, unknown> | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(raw ?? {})) {
    if (v === null || v === undefined) continue;
    out[k] = Buffer.isBuffer(v) ? v.toString("utf8") : String(v);
  }
  return out;
}

/**
 * One application's connection to the framework.
 *
 *     const m = new Messaging({ applicationName: "ts-app", registryUrl, amqpUrl });
 *     m.publishes("orders.order-submitted:1.0");
 *     m.consumes("orders.order-submitted:1.0", async (ctx) => { ... });
 *     await m.start();
 *     await m.publish("orders.order-submitted", { ... });
 */
export class Messaging {
  readonly applicationName: string;
  private readonly o: Required<Omit<MessagingOptions, "logger" | "inbox" | "inboxOptions" | "registryToken">>;
  private readonly registryToken?: RegistryToken;
  private readonly log: Logger;
  private readonly pubs = new Map<string, ContractIdentity>();
  private readonly cons: { identity: ContractIdentity; handler: Handler }[] = [];
  private readonly sendsMap = new Map<string, ContractIdentity>();
  private readonly commandHandlers: { identity: ContractIdentity; handler: Handler }[] = [];
  private readonly store: ContractStore;
  /** Extra versions a consumer was explicitly configured to accept, by contract name. */
  private readonly accepts = new Map<string, ContractIdentity[]>();
  private refreshTimer?: NodeJS.Timeout;
  private connection?: RecoveringChannelModel;
  private channel?: ConfirmChannel;
  private connected = false;
  private stopping = false;
  private started = false;
  private readonly inflight = new Set<Promise<void>>();
  private readonly consumerTags: string[] = [];
  /** Message ids the broker returned as unroutable (mandatory publishes). The basic.return arrives before the ack. */
  private readonly returned = new Set<string>();

  constructor(options: MessagingOptions) {
    if (!options.applicationName?.trim()) throw new Error("applicationName is required");
    this.applicationName = options.applicationName;
    this.log = options.logger ?? silent;
    this.store = new ContractStore((level, msg) => this.log[level](msg));
    this.registryToken = options.registryToken;
    this.o = {
      applicationName: options.applicationName,
      registryUrl: options.registryUrl,
      amqpUrl: options.amqpUrl,
      prefetch: options.prefetch ?? 16,
      maxConsumerAttempts: options.maxConsumerAttempts ?? 5,
      discardOnFailure: options.discardOnFailure ?? false,
      retryInitialDelayMs: options.retryInitialDelayMs ?? 1_000,
      retryMaxDelayMs: options.retryMaxDelayMs ?? 60_000,
      retryBackoffFactor: options.retryBackoffFactor ?? 2,
      retryJitter: options.retryJitter ?? true,
      startupRetryTimeoutMs: options.startupRetryTimeoutMs ?? 0,
      shutdownTimeoutMs: options.shutdownTimeoutMs ?? 30_000,
      networkRecoveryIntervalMs: options.networkRecoveryIntervalMs ?? 1_000,
      confirmTimeoutMs: options.confirmTimeoutMs ?? 30_000,
      failOnUnroutable: options.failOnUnroutable ?? false,
      contractRefreshIntervalMs: options.contractRefreshIntervalMs ?? 0,
      refreshOnNotification: options.refreshOnNotification ?? false,
      tracing: options.tracing ?? true,
    };
    if (this.o.contractRefreshIntervalMs < 0) throw new Error("contractRefreshIntervalMs cannot be negative");
    this.inboxGuard = options.inbox ? new InboxGuard(options.inbox, options.inboxOptions) : undefined;
    this.schedule = new RetrySchedule(
      this.o.maxConsumerAttempts, this.o.retryInitialDelayMs / 1000, this.o.retryMaxDelayMs / 1000, this.o.retryBackoffFactor, this.o.retryJitter,
    );
  }

  // -- declaration -----------------------------------------------------------------------------------------
  publishes(contract: string): void {
    const id = ContractIdentity.parse(contract);
    const existing = this.pubs.get(id.name);
    if (existing && !existing.equals(id)) throw new Error(`${id.name} is already registered for publishing as version ${existing.version}.`);
    this.pubs.set(id.name, id);
  }

  /** Declare a contract this application sends as a command to a named endpoint with `send` (docs/commands.md). */
  sends(contract: string): void {
    const id = ContractIdentity.parse(contract);
    const existing = this.sendsMap.get(id.name);
    if (existing && !existing.equals(id)) throw new Error(`${id.name} is already registered for sending as version ${existing.version}.`);
    this.sendsMap.set(id.name, id);
  }

  /**
   * Handle `name:version` commands addressed to this application. Workers sharing `applicationName` compete: each command is processed
   * by one of them. A contract is an event consumer or a command handler in one application, not both.
   */
  handles(contract: string, handler: Handler): void {
    const id = ContractIdentity.parse(contract);
    if (!topology.validEndpoint(this.o.applicationName))
      throw new Error(`applicationName '${this.o.applicationName}' is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit.`);
    if (this.commandHandlers.some((c) => c.identity.name === id.name)) throw new Error(`${id.name} already has a command handler in this application.`);
    if (this.cons.some((c) => c.identity.name === id.name)) throw new Error(`${id.name} is already consumed as an event in this application; use one.`);
    this.commandHandlers.push({ identity: id, handler });
  }

  /**
   * Consume `name:version`. `acceptVersions` lists other versions of the same contract the handler also accepts, e.g. `["1.1"]`: they
   * are loaded from the registry when they exist, and picked up later (refresh, notification) when they do not yet. A version that is
   * not listed is rejected. You are asserting that the handler reads those versions' payloads.
   */
  consumes(contract: string, handler: Handler, options: { acceptVersions?: string[] } = {}): void {
    const id = ContractIdentity.parse(contract);
    if (this.cons.some((c) => c.identity.name === id.name)) throw new Error(`${id.name} already has a consumer in this application.`);
    if (this.commandHandlers.some((c) => c.identity.name === id.name)) throw new Error(`${id.name} is already handled as a command in this application; use one.`);
    const extra = (options.acceptVersions ?? []).map((v) => new ContractIdentity(id.name, v));
    if (extra.some((e) => e.equals(id))) throw new Error(`${id} is already the consumed version; acceptVersions lists the other versions.`);
    this.cons.push({ identity: id, handler });
    this.accepts.set(id.name, [...new Map(extra.map((e) => [e.toString(), e])).values()]);
  }

  private wanted(): ContractIdentity[] {
    const all = new Map<string, ContractIdentity>();
    for (const id of [...this.pubs.values(), ...this.sendsMap.values(), ...this.cons.map((c) => c.identity), ...this.commandHandlers.map((c) => c.identity), ...[...this.accepts.values()].flat()]) all.set(id.toString(), id);
    return [...all.values()].sort((a, b) => a.toString().localeCompare(b.toString()));
  }

  /**
   * Fetch `name:version` from the registry now and add it to the loaded contracts (docs/contract-refresh.md).
   *
   * Only a contract this application is configured for can be refreshed; anything else throws, so an unknown version stays rejected.
   * The outcome says what happened and never throws for a registry problem: on any failure what is loaded is exactly as before. A
   * loaded version is never changed; different content in the registry is a `conflict`.
   */
  async refreshContract(contract: string, options: { expectedHash?: string } = {}): Promise<RefreshResult> {
    const id = ContractIdentity.parse(contract);
    if (!this.wanted().some((w) => w.equals(id))) throw new Error(`${id} is not configured for this application (publishes, consumes or acceptVersions).`);
    const registry = new RegistryClient(this.o.registryUrl, undefined, this.registryToken);
    return this.store.refresh(id, (i) => registry.get(i), options.expectedHash);
  }

  /**
   * Check every configured contract against the registry: load the missing ones, flag any that differ from what is loaded. Runs on a
   * timer (`contractRefreshIntervalMs`) and after a broker reconnect; call it yourself for a forced refresh.
   */
  async reconcileContracts(): Promise<RefreshResult[]> {
    const registry = new RegistryClient(this.o.registryUrl, undefined, this.registryToken);
    return Promise.all(this.wanted().map((id) => this.store.refresh(id, (i) => registry.get(i))));
  }

  /** Refresh outcomes counted since the object was created, by outcome name (`loaded`, `unchanged`, `conflict`, ...). */
  get refreshStats(): Readonly<Record<string, number>> {
    return { ...this.store.stats };
  }

  /** True while started and the broker connection is up (use for readiness probes). */
  get isReady(): boolean {
    return this.started && this.connected && !this.stopping;
  }

  // -- lifecycle -------------------------------------------------------------------------------------------
  async start(): Promise<void> {
    const deadline = Date.now() + this.o.startupRetryTimeoutMs;
    let delay = 500;
    for (;;) {
      try {
        await this.startOnce();
        return;
      } catch (ex) {
        await this.closeTransport();
        if (!(ex instanceof StartupError) || !ex.transient || Date.now() >= deadline) throw ex;
        const wait = Math.min(delay, 10_000) * (0.5 + Math.random());
        this.log.warn(`Startup dependency unavailable (${ex.message}); retrying in ${(wait / 1000).toFixed(1)}s`);
        await sleep(wait);
        delay *= 2;
      }
    }
  }

  private async startOnce(): Promise<void> {
    const required = new Set([...this.pubs.values(), ...this.sendsMap.values(), ...this.cons.map((c) => c.identity), ...this.commandHandlers.map((c) => c.identity)].map((i) => i.toString())); // failing to load these fails startup
    const extras = new Set([...this.accepts.values()].flat().map((i) => i.toString()));
    const wanted = new Map<string, ContractIdentity>();
    for (const id of this.wanted()) wanted.set(id.toString(), id);

    const registry = new RegistryClient(this.o.registryUrl, undefined, this.registryToken);
    const problems: string[] = [];
    let transient = false;
    for (const [key, id] of [...wanted].sort(([a], [b]) => a.localeCompare(b))) {
      if (this.store.has(id)) continue;
      if (extras.has(key) && !required.has(key)) {
        // An extra accepted version may legitimately not exist yet: load it if it does, pick it up later if not.
        const r = await this.store.refresh(id, (i) => registry.get(i));
        if (r.outcome === "rejected" || r.outcome === "invalidSchema" || r.outcome === "conflict")
          problems.push(`Accepted contract ${id} cannot be used: ${r.reason}`);
        continue;
      }
      try {
        const body = await registry.get(id);
        this.store.add({ identity: id, hash: body.hash, validator: new SchemaValidator(body.schema) });
      } catch (ex) {
        if (ex instanceof StartupError) {
          problems.push(ex.message);
          transient ||= ex.transient;
        } else problems.push(`Contract ${id} has an invalid schema: ${(ex as Error).message}`);
      }
    }
    if (problems.length) throw new StartupError(`Messaging startup failed:\n  - ${problems.join("\n  - ")}`, transient);

    try {
      this.connection = await amqp.connect(this.o.amqpUrl, {
        recovery: {
          initialDelay: this.o.networkRecoveryIntervalMs,
          maxDelay: Math.max(this.o.networkRecoveryIntervalMs, 30_000),
          initialMaxRetries: 0, // fail fast on the first connect; the start() loop owns startup retry
          setup: async (model: any) => this.setup(model),
        },
      });
    } catch (ex) {
      throw new StartupError(`RabbitMQ unavailable: ${(ex as Error).message}`, true, { cause: ex });
    }
    this.connection.on("error", (e: Error) => this.log.warn(`RabbitMQ connection error: ${e.message}`));
    this.connection.on("disconnect", (e: Error) => {
      this.connected = false;
      if (!this.stopping) this.log.warn(`RabbitMQ connection lost: ${e.message}; automatic recovery will reconnect`);
    });
    this.connection.on("connect", () => {
      if (this.started) this.log.info("RabbitMQ connection recovered");
    });
    this.started = true;
    if (this.o.contractRefreshIntervalMs > 0 && !this.refreshTimer) {
      this.refreshTimer = setInterval(() => {
        void this.reconcileContracts().catch((e: unknown) => this.log.error(`Periodic contract reconcile failed: ${errorText(e)}`));
      }, this.o.contractRefreshIntervalMs);
      this.refreshTimer.unref();
    }
    this.log.info(`Messaging runtime ready (${this.store.items.size} contract(s))`);
  }

  /** Runs after every successful (re)connect: recreate the channel, topology and consumers. */
  private async setup(model: { createConfirmChannel(): Promise<ConfirmChannel> }): Promise<void> {
    const ch = await model.createConfirmChannel();
    ch.on("error", (e: Error) => this.log.warn(`RabbitMQ channel error: ${e.message}`));
    ch.on("return", (msg) => {
      if (msg.properties.correlationId) this.returned.add(msg.properties.correlationId);
    });
    await ch.prefetch(this.o.prefetch);
    for (const id of this.pubs.values()) await ch.assertExchange(topology.exchangeName(id.name), "fanout", { durable: true });
    this.consumerTags.length = 0;
    for (const { identity, handler } of this.cons) await this.startConsumer(ch, identity, handler);
    for (const { identity, handler } of this.commandHandlers) await this.startConsumer(ch, identity, handler, true);
    this.channel = ch;
    if (this.notifyHandler || this.o.refreshOnNotification) {
      await this.startNotifications(model as any);
      const resync = this.notifyResync;
      if (this.started && (resync || this.o.refreshOnNotification)) {
        void (async () => {
          if (this.o.refreshOnNotification) await this.reconcileContracts(); // notifications may have been missed while disconnected
          if (resync) await resync();
        })().catch((e: unknown) => this.log.error(`Reconciling contracts after a reconnect failed: ${errorText(e)}`));
      }
    }
    this.connected = true;
  }

  private notifyHandler?: NotificationHandler;
  private notifyResync?: ResyncHandler;
  private readonly deduper = new NotificationDeduper();
  private notifyChannel?: { cancel(tag: string): Promise<unknown> };
  private notifyTag?: string;

  /**
   * Hear "contract published" notifications from the registry (docs/contract-notifications.md); call before `start()`.
   *
   * Each running instance receives every notification. They are hints, never schema bytes: fetch the authoritative contract from the
   * registry. Duplicates and malformed bodies are dropped; delayed, reordered or lost ones are possible, so `onResync` runs after every
   * broker reconnect for you to reconcile with the registry.
   */
  onContractPublished(handler: NotificationHandler, onResync?: ResyncHandler): void {
    this.notifyHandler = handler;
    this.notifyResync = onResync;
  }

  /** Handle one received body: parse, drop malformed and duplicates, call the handler. Public so tests can feed bodies. */
  async processNotification(body: Buffer | string): Promise<void> {
    const parsed = parseNotification(body);
    if (parsed.result === "invalid") {
      this.log.warn(`Ignored a malformed contract notification: ${parsed.error}`);
      return;
    }
    if (parsed.result === "ignored" || (!this.notifyHandler && !this.o.refreshOnNotification)) return;
    const event: ContractPublished = parsed.event;
    if (!this.deduper.tryAdd(event.eventId)) return;
    if (this.o.refreshOnNotification) {
      try {
        await this.onHint(event);
      } catch (ex) {
        this.log.error(`Refreshing ${event.name}:${event.version} after a notification failed: ${errorText(ex)}`);
      }
    }
    if (!this.notifyHandler) return;
    try {
      await this.notifyHandler(event);
    } catch (ex) {
      this.log.error(`The contract notification handler failed for ${event.name}:${event.version}: ${errorText(ex)}`);
    }
  }

  /** A notification names a contract: refresh it only if this application is configured for it. The notification is a hint. */
  private async onHint(event: ContractPublished): Promise<void> {
    let id: ContractIdentity;
    try {
      id = new ContractIdentity(event.name, event.version);
    } catch {
      return;
    }
    if (this.wanted().some((w) => w.equals(id))) await this.refreshContract(id.toString(), { expectedHash: event.hash });
  }

  private nudge(identity: ContractIdentity): void {
    if (this.store.isRefreshing(identity)) return;
    void this.refreshContract(identity.toString()).catch((e: unknown) => this.log.error(`Background refresh of ${identity} failed: ${errorText(e)}`));
  }

  private acceptedFor(identity: ContractIdentity): AcceptedVersions | undefined {
    const list = this.accepts.get(identity.name) ?? [];
    if (!list.length) return undefined;
    return {
      lookup: (i) => (list.some((l) => l.equals(i)) ? this.store.get(i) : undefined),
      isConfigured: (i) => list.some((l) => l.equals(i)),
      nudge: (i) => this.nudge(i),
    };
  }

  private async startNotifications(model: { createChannel(): Promise<any> }): Promise<void> {
    const ch = await model.createChannel();
    ch.on("error", (e: Error) => this.log.warn(`RabbitMQ notification channel error: ${e.message}`));
    await ch.assertExchange(NOTIFICATION_EXCHANGE, "fanout", { durable: true });
    // Exclusive and auto-delete: this instance's own copy of every notification (no competing consumers). A fresh name on every
    // (re)connect, because the old queue went away with the old connection.
    const queue = `${this.o.applicationName}.contract-events.${randomUUID().replaceAll("-", "")}`;
    await ch.assertQueue(queue, { durable: false, exclusive: true, autoDelete: true });
    await ch.bindQueue(queue, NOTIFICATION_EXCHANGE, "");
    const { consumerTag } = await ch.consume(queue, (msg: ConsumeMessage | null) => {
      if (!msg) return;
      const running = this.processNotification(msg.content);
      this.inflight.add(running);   // stop() waits for a running handler, like any consumer
      void running.finally(() => this.inflight.delete(running));
    }, { noAck: true }); // best effort: nothing is redelivered
    this.notifyChannel = ch;
    this.notifyTag = consumerTag;
  }

  private readonly schedule: RetrySchedule;
  private readonly inboxGuard: InboxGuard | undefined;

  private async startConsumer(ch: ConfirmChannel, identity: ContractIdentity, handler: Handler, command = false): Promise<void> {
    const exchange = topology.exchangeName(identity.name);
    // A command handler consumes its own queue, bound to nothing: it never sees events of the same contract (docs/commands.md).
    const queue = command ? topology.commandQueueName(this.o.applicationName, identity.name) : topology.queueName(this.o.applicationName, identity.name);
    if (!command) await ch.assertExchange(exchange, "fanout", { durable: true });
    for (const q of [queue, topology.invalidQueueName(queue), topology.errorQueueName(queue)]) await ch.assertQueue(q, { durable: true });
    if (!command) await ch.bindQueue(queue, exchange, "");
    // One uniform-TTL wait queue per retry delay; expiry dead-letters back to the consumer queue (docs/adr/001).
    for (const delayMs of this.schedule.tiers()) {
      await ch.assertQueue(topology.retryQueueName(queue, delayMs), {
        durable: true,
        arguments: {
          "x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
          "x-message-ttl": delayMs, "x-dead-letter-exchange": "", "x-dead-letter-routing-key": queue },
      });
    }

    const pipeline = new ConsumerPipeline(
      this.store.get(identity)!, handler, this.o.maxConsumerAttempts, this.o.discardOnFailure,
      (level, msg) => this.log[level](msg), this.inboxGuard, queue, this.acceptedFor(identity), this.o.tracing,
    );
    const { consumerTag } = await ch.consume(queue, (msg) => {
      if (!msg) return;
      const p = this.process(ch, msg, pipeline, queue).finally(() => this.inflight.delete(p));
      this.inflight.add(p);
    });
    this.consumerTags.push(consumerTag);
  }

  private async process(ch: ConfirmChannel, msg: ConsumeMessage, pipeline: ConsumerPipeline, queue: string): Promise<void> {
    const headers = normalizeHeaders(msg.properties.headers);
    const result = await pipeline.handle(msg.content, headers);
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
            [H.invalidConsumer]: this.o.applicationName,
          });
          ch.ack(msg);
          break;
        case "retry":
        {
          const failed = readRetryCount(headers) + 1;
          const delayMs = this.schedule.delayMs(failed);
          await this.republish(ch, delayMs === 0 ? queue : topology.retryQueueName(queue, delayMs), queue, msg, {
            [H.retryCount]: String(failed),
            [H.retryReason]: result.reason ?? "consumer failed",
            [H.retryTimestamp]: utcNow(),
          });
        }
          ch.ack(msg);
          break;
        case "defer": {
          // Look again later without spending an attempt: same x-retry-count, parked in a wait queue.
          const delayMs = this.schedule.delayMs(Math.max(1, readRetryCount(headers)));
          const parked = delayMs > 0 && this.schedule.tiers().includes(delayMs);
          if (!parked) await new Promise((r) => setTimeout(r, 1000)); // no wait queue to use: pause here instead
          await this.republish(ch, parked ? topology.retryQueueName(queue, delayMs) : queue, queue, msg, { [H.retryReason]: result.reason ?? "deferred" });
          ch.ack(msg);
          break;
        }
        case "fault":
          await this.republish(ch, topology.errorQueueName(queue), queue, msg, {
            [H.errorReason]: result.reason ?? "consumer failed",
            [H.errorTimestamp]: utcNow(),
            [H.errorConsumer]: this.o.applicationName,
          });
          ch.ack(msg);
          break;
        case "discard":
          ch.reject(msg, false);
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
    }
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

  private async closeTransport(): Promise<void> {
    this.connected = false;
    this.started = false;
    const c = this.connection;
    this.connection = undefined;
    this.channel = undefined;
    try {
      await c?.close();
    } catch {
      /* already closed */
    }
  }

  /** Stop taking deliveries, let in-flight handlers finish (bounded), then close. */
  async stop(): Promise<void> {
    this.stopping = true;
    if (this.refreshTimer) clearInterval(this.refreshTimer);
    this.refreshTimer = undefined;
    if (this.notifyChannel && this.notifyTag) await this.notifyChannel.cancel(this.notifyTag).catch(() => undefined);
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
        new Promise<boolean>((r) => (timer = setTimeout(() => r(true), this.o.shutdownTimeoutMs))),
      ]);
      clearTimeout(timer);
      if (timedOut) this.log.warn(`Shutdown timeout: ${this.inflight.size} in-flight handler(s) abandoned; their messages are redelivered`);
    }
    await this.closeTransport();
    this.stopping = false;
    this.log.info("Messaging runtime stopped");
  }

  // -- publishing ------------------------------------------------------------------------------------------
  /** Validate `payload` locally, wrap it in the envelope and publish with a broker confirm. Returns the messageId. */
  async publish(
    contractName: string, payload: unknown, opts: { correlationId?: string; causationId?: string; signal?: AbortSignal } = {},
  ): Promise<string> {
    const ch = this.channel;
    if (!this.isReady || !ch) throw new TransportUnavailableError("Cannot publish: messaging is not ready (not started, or the broker connection is down).");
    const identity = this.pubs.get(contractName);
    if (!identity) throw new Error(`${contractName} is not declared for publishing. Call publishes('${contractName}:<version>').`);
    return telemetry.withPublishSpan(this.o.tracing, identity, topology.exchangeName(identity.name), (span) =>
      this.publishNow(ch, identity, payload, opts, span));
  }

  /**
   * Send `payload` as a command to the logical `endpoint` (the receiving application's name): exactly one of its workers processes it.
   * Validated locally like `publish`; throws `EndpointNotFoundError` when the endpoint does not exist (docs/commands.md). Every other
   * outcome is publish's. Returns the messageId.
   */
  async send(
    contractName: string, endpoint: string, payload: unknown, opts: { correlationId?: string; causationId?: string; signal?: AbortSignal } = {},
  ): Promise<string> {
    if (!topology.validEndpoint(endpoint))
      throw new Error(`'${String(endpoint)}' is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit.`);
    const ch = this.channel;
    if (!this.isReady || !ch) throw new TransportUnavailableError("Cannot send: messaging is not ready (not started, or the broker connection is down).");
    const identity = this.sendsMap.get(contractName);
    if (!identity) throw new Error(`${contractName} is not declared for sending. Call sends('${contractName}:<version>').`);
    return telemetry.withPublishSpan(this.o.tracing, identity, topology.commandQueueName(endpoint, identity.name), (span) =>
      this.publishNow(ch, identity, payload, opts, span, endpoint), true);
  }

  private async publishNow(
    ch: ConfirmChannel, identity: ContractIdentity, payload: unknown,
    opts: { correlationId?: string; causationId?: string; signal?: AbortSignal }, span: Parameters<typeof telemetry.describePublish>[0],
    endpoint?: string,
  ): Promise<string> {
    // Validate exactly the JSON that will be sent.
    const payloadJson = JSON.stringify(payload);
    if (payloadJson === undefined) throw new Error("payload is not JSON-serializable");
    const parsed = JSON.parse(payloadJson);
    const errors = this.store.get(identity)!.validator.validate(parsed);
    if (errors.length) {
      this.log.warn(`Contract validation failed for ${identity} (${errors.length} error(s)); message not published`);
      throw new ContractValidationError(identity.toString(), errors);
    }

    const messageId = randomUUID();
    const { correlationId, causationId } = telemetry.resolveCorrelation(telemetry.currentMessage(), opts.correlationId, opts.causationId);
    telemetry.describePublish(span, messageId, correlationId, causationId);
    const envelope = {
      messageId, messageType: identity.name, contractVersion: identity.version, timestamp: utcNow(),
      correlationId, causationId,
      source: this.o.applicationName, payload: parsed,
    };
    const headers: Record<string, string> = {
      [H.messageId]: messageId, [H.messageType]: identity.name, [H.contractVersion]: identity.version,
      [H.protocol]: PROTOCOL_VERSION, [H.source]: this.o.applicationName,
    };
    if (correlationId) headers[H.correlationId] = correlationId;
    if (causationId) headers[H.causationId] = causationId;
    if (endpoint !== undefined) {
      headers[H.messageKind] = "command";
      headers[H.endpoint] = endpoint;
    }
    telemetry.inject(this.o.tracing, headers);

    opts.signal?.throwIfAborted();   // aborted before the send: nothing was sent
    // A command goes to the default exchange, which routes by queue name; mandatory makes a missing queue come back.
    const mandatory = this.o.failOnUnroutable || endpoint !== undefined;
    const exchange = endpoint !== undefined ? "" : topology.exchangeName(identity.name);
    const routingKey = endpoint !== undefined ? topology.commandQueueName(endpoint, identity.name) : "";
    const content = Buffer.from(JSON.stringify(envelope), "utf8");
    const transferId = randomUUID();
    const props = { contentType: "application/json", messageId, correlationId: transferId, persistent: true, headers, mandatory };

    let returnedByBroker = false;
    let timer: NodeJS.Timeout | undefined;
    let onAbort: (() => void) | undefined;
    try {
      await new Promise<void>((resolve, reject) => {
        try {
          // Throws synchronously if the channel is closed: nothing was sent.
          ch.publish(exchange, routingKey, content, props, (err) => (err ? reject(err) : resolve()));
        } catch (ex) {
          reject(new TransportUnavailableError(`Cannot publish: ${(ex as Error).message}; the message was not sent.`, { cause: ex }));
          return;
        }
        // From here the message is on the wire: a timeout, a lost connection or an abort leaves the outcome unknown.
        timer = setTimeout(() => reject(new PublishOutcomeUnknownError(
          `RabbitMQ did not confirm the message for ${identity} within ${this.o.confirmTimeoutMs / 1000}s. It may or may not have been accepted.`,
        )), this.o.confirmTimeoutMs);
        if (opts.signal) {
          onAbort = () => reject(opts.signal!.reason);
          opts.signal.addEventListener("abort", onAbort, { once: true });
        }
      });
    } catch (ex) {
      if (ex instanceof TransportUnavailableError) throw ex;
      if (opts.signal?.aborted && ex === opts.signal.reason) throw ex;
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
      if (onAbort) opts.signal?.removeEventListener("abort", onAbort);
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
    this.log.info(`${endpoint !== undefined ? `Sent command to ${endpoint}:` : "Published"} message ${messageId} for contract ${identity}`);
    return messageId;
  }
}

/** Thrown values are not always Errors (a handler can reject with undefined or throw null). */
function errorText(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}
