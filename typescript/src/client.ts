import { randomUUID } from "node:crypto";
import { ContractIdentity, SchemaValidator, type Contract } from "./contracts.js";
import { ERROR_RESPONSE_TYPE, H, PROTOCOL_VERSION, utcNow } from "./envelope.js";
import {
  ContractValidationError, StartupError, TransportUnavailableError,
  InvalidResponseError, RequestFailedError, RequestFailure, RequestTimeoutError, InvalidMessageError, codePointLength,
} from "./errors.js";
import { ConsumerPipeline, type AcceptedVersions, type Handler, type InboundResult, type MessageContext } from "./pipeline.js";
import { ContractStore, type RefreshResult } from "./refresh.js";
import { RegistryClient, type RegistryToken } from "./registry.js";
import {
  NotificationDeduper, parseNotification, type ContractPublished, type NotificationHandler, type ResyncHandler,
} from "./notifications.js";
import * as topology from "./topology.js";
import * as telemetry from "./telemetry.js";
import { RetrySchedule } from "./retry.js";
import { InboxGuard, type InboxOptions, type InboxStore } from "./inbox.js";
import { RabbitMqTransport } from "./rabbitmq.js";
import {
  TransportCapabilities, hasCapability, isConsumerTransport, isNotificationTransport, isRequestTransport, requireCapability,
  type ConsumerEndpoint, type InboundTransportMessage, type MessageTransport, type OutboundTransportMessage, type RequestTransport,
} from "./transport.js";

export interface MessagingOptions {
  applicationName: string;
  /** Contract Registry URL. Required unless every contract is declared with `validate: false`. */
  registryUrl?: string;
  /** Bearer token for the Contract Registry, or a function returning one (called before every request, so rotation works). */
  registryToken?: RegistryToken;
  /** RabbitMQ connection URL. Builds the RabbitMQ transport; pass `amqpUrl` or `transport`, not both. */
  amqpUrl?: string;
  /** Any other transport adapter (docs/transports.md). The RabbitMQ options below belong to the RabbitMQ adapter and cannot be combined with it. */
  transport?: MessageTransport;
  /** Unacknowledged deliveries per channel, 1-65535. Default 16. */
  prefetch?: number;
  /**
   * Queue type of the consumer, invalid and error queues: "classic" (default; declares no type, so existing queues are untouched) or "quorum"
   * (replicated, safer on a cluster, lower throughput). Retry wait queues are always quorum. Changing the type of a queue that already exists
   * fails startup with TopologyConflictError; the SDK never deletes or alters a queue (docs/topology.md).
   */
  queueType?: topology.QueueType;
  /** Per-contract overrides of `queueType`, keyed by contract name. */
  contractQueueTypes?: Record<string, topology.QueueType>;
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
/** `x-expires-at` is on the caller's clock; a few seconds of skew must not drop a live request. */
const CLOCK_TOLERANCE_MS = 5000;
/** Whether an `x-expires-at` instant has passed; a missing or malformed value never expires a request. */
function expired(expiresAt: string | undefined): boolean {
  if (!expiresAt || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z$/.test(expiresAt)) return false;
  const t = Date.parse(expiresAt);
  return !Number.isNaN(t) && t + CLOCK_TOLERANCE_MS < Date.now();
}

interface PendingRequest {
  resolve(value: unknown): void;
  reject(reason: unknown): void;
  /** The response contract this request expects back. */
  expected: ContractIdentity;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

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
  private readonly o: Required<Omit<MessagingOptions, "logger" | "inbox" | "inboxOptions" | "registryToken" | "contractQueueTypes" | "amqpUrl" | "transport" | "queueType" | "prefetch" | "confirmTimeoutMs" | "failOnUnroutable" | "networkRecoveryIntervalMs">>;
  private readonly registryToken?: RegistryToken;
  private readonly log: Logger;
  private readonly pubs = new Map<string, ContractIdentity>();
  private readonly cons: { identity: ContractIdentity; handler: Handler }[] = [];
  private readonly sendsMap = new Map<string, ContractIdentity>();
  private readonly commandHandlers: { identity: ContractIdentity; handler: Handler }[] = [];
  private readonly requestsMap = new Map<string, { request: ContractIdentity; response: ContractIdentity }>();
  private readonly responders = new Map<string, ContractIdentity>();
  /** Requests waiting for their response, by request message id. */
  private readonly pending = new Map<string, PendingRequest>();
  private readonly store: ContractStore;
  /** Extra versions a consumer was explicitly configured to accept, by contract name. */
  private readonly accepts = new Map<string, ContractIdentity[]>();
  private refreshTimer?: NodeJS.Timeout;
  private readonly transport: MessageTransport;
  private stopping = false;
  private started = false;

  constructor(options: MessagingOptions) {
    if (!options.applicationName?.trim()) throw new Error("applicationName is required");
    this.applicationName = options.applicationName;
    this.log = options.logger ?? silent;
    this.store = new ContractStore((level, msg) => this.log[level](msg));
    this.registryToken = options.registryToken;
    if (options.transport) {
      if (options.amqpUrl) throw new Error("Pass amqpUrl or transport, not both.");
      if (options.prefetch !== undefined || options.queueType !== undefined || options.contractQueueTypes !== undefined || options.confirmTimeoutMs !== undefined
        || options.failOnUnroutable !== undefined || options.networkRecoveryIntervalMs !== undefined)
        throw new Error("prefetch, queueType, contractQueueTypes, confirmTimeoutMs, failOnUnroutable and networkRecoveryIntervalMs configure the RabbitMQ adapter; set them on the transport you pass, not on Messaging.");
      const adapterName = (options.transport as { applicationName?: string }).applicationName;
      if (adapterName !== undefined && adapterName !== options.applicationName)
        throw new Error(`The transport serves application '${adapterName}' but Messaging is '${options.applicationName}'.`);
      this.transport = options.transport;
    } else {
      if (!options.amqpUrl) throw new Error("A transport is required: pass amqpUrl (RabbitMQ) or transport.");
      // RabbitMQ options (queue policy, confirms, unroutable detection) are the adapter's; it validates them (docs/topology.md).
      this.transport = new RabbitMqTransport({
        applicationName: options.applicationName, amqpUrl: options.amqpUrl, prefetch: options.prefetch, queueType: options.queueType,
        contractQueueTypes: options.contractQueueTypes, confirmTimeoutMs: options.confirmTimeoutMs, failOnUnroutable: options.failOnUnroutable,
        networkRecoveryIntervalMs: options.networkRecoveryIntervalMs, shutdownTimeoutMs: options.shutdownTimeoutMs, logger: this.log,
      });
    }
    this.o = {
      applicationName: options.applicationName,
      registryUrl: options.registryUrl ?? "",
      maxConsumerAttempts: options.maxConsumerAttempts ?? 5,
      discardOnFailure: options.discardOnFailure ?? false,
      retryInitialDelayMs: options.retryInitialDelayMs ?? 1_000,
      retryMaxDelayMs: options.retryMaxDelayMs ?? 60_000,
      retryBackoffFactor: options.retryBackoffFactor ?? 2,
      retryJitter: options.retryJitter ?? true,
      startupRetryTimeoutMs: options.startupRetryTimeoutMs ?? 0,
      shutdownTimeoutMs: options.shutdownTimeoutMs ?? 30_000,
      contractRefreshIntervalMs: options.contractRefreshIntervalMs ?? 0,
      refreshOnNotification: options.refreshOnNotification ?? false,
      tracing: options.tracing ?? true,
    };
    if (options.refreshOnNotification) requireCapability(this.transport, TransportCapabilities.Notifications, "Registry notifications are delivered over the broker.");
    if (this.o.contractRefreshIntervalMs < 0) throw new Error("contractRefreshIntervalMs cannot be negative");
    this.inboxGuard = options.inbox ? new InboxGuard(options.inbox, options.inboxOptions) : undefined;
    this.schedule = new RetrySchedule(
      this.o.maxConsumerAttempts, this.o.retryInitialDelayMs / 1000, this.o.retryMaxDelayMs / 1000, this.o.retryBackoffFactor, this.o.retryJitter,
    );
  }

  /** The transport in use (the RabbitMQ adapter when `amqpUrl` was given). */
  get messageTransport(): MessageTransport {
    return this.transport;
  }

  // -- declaration -----------------------------------------------------------------------------------------
  /** Contracts declared WITHOUT `validate: false`: loaded from the registry and enforced. Everything else runs unvalidated. */
  private readonly strict = new Set<string>();

  private note(validate: boolean | undefined, ...ids: ContractIdentity[]): void {
    if (validate !== false) for (const id of ids) this.strict.add(id.toString());
  }

  /**
   * Declare an event contract this application publishes. `validate: false` publishes it with no registered schema and no validation
   * (wiki: Contract Lifecycle); by default the contract must be registered first and startup fails if it is not.
   */
  publishes(contract: string, options: { validate?: boolean } = {}): void {
    const id = ContractIdentity.parse(contract);
    requireCapability(this.transport, TransportCapabilities.Events, "Publishing events needs publish/subscribe delivery.");
    const existing = this.pubs.get(id.name);
    if (existing && !existing.equals(id)) throw new Error(`${id.name} is already registered for publishing as version ${existing.version}.`);
    this.pubs.set(id.name, id);
    this.note(options.validate, id);
  }

  /** Declare a contract this application sends as a command to a named endpoint with `send` (docs/commands.md). */
  sends(contract: string, options: { validate?: boolean } = {}): void {
    const id = ContractIdentity.parse(contract);
    requireCapability(this.transport, TransportCapabilities.Commands, "Commands need point-to-point delivery to a named endpoint.");
    const existing = this.sendsMap.get(id.name);
    if (existing && !existing.equals(id)) throw new Error(`${id.name} is already registered for sending as version ${existing.version}.`);
    this.sendsMap.set(id.name, id);
    this.note(options.validate, id);
  }

  /**
   * Handle `name:version` commands addressed to this application. Workers sharing `applicationName` compete: each command is processed
   * by one of them. A contract is an event consumer or a command handler in one application, not both.
   */
  handles(contract: string, handler: Handler, options: { validate?: boolean } = {}): void {
    const id = ContractIdentity.parse(contract);
    requireCapability(this.transport, TransportCapabilities.Commands, "Commands need point-to-point delivery to a named endpoint.");
    if (!topology.validEndpoint(this.o.applicationName))
      throw new Error(`applicationName '${this.o.applicationName}' is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit.`);
    if (this.commandHandlers.some((c) => c.identity.name === id.name)) throw new Error(`${id.name} already has a command handler in this application.`);
    if (this.cons.some((c) => c.identity.name === id.name)) throw new Error(`${id.name} is already consumed as an event in this application; use one.`);
    this.commandHandlers.push({ identity: id, handler });
    this.note(options.validate, id);
  }

  /** Declare a request this application asks with `request`, and the response contract it expects back (docs/request-response.md). */
  requests(requestContract: string, responseContract: string, options: { validate?: boolean } = {}): void {
    const req = ContractIdentity.parse(requestContract), resp = ContractIdentity.parse(responseContract);
    this.requestTransport().validateReplyOwner(this.o.applicationName);
    if (req.name === resp.name) throw new Error("A request and its response must be different contracts.");
    const existing = this.requestsMap.get(req.name);
    if (existing && !(existing.request.equals(req) && existing.response.equals(resp)))
      throw new Error(`${req.name} is already registered as a request with different contracts.`);
    this.requestsMap.set(req.name, { request: req, response: resp });
    this.note(options.validate, req, resp);
  }

  /**
   * Answer `requestContract` requests addressed to this application: `handler` returns the response payload (validated against
   * `responseContract` before it is sent). Throw `RequestFailure` to reject on purpose. Workers sharing `applicationName` compete.
   */
  responds(requestContract: string, responseContract: string, handler: (ctx: MessageContext) => unknown, options: { validate?: boolean } = {}): void {
    const req = ContractIdentity.parse(requestContract), resp = ContractIdentity.parse(responseContract);
    this.requestTransport();
    if (req.name === resp.name) throw new Error("A request and its response must be different contracts.");
    this.handles(requestContract, this.responder(resp, handler), options);
    this.responders.set(req.name, resp);
    this.note(options.validate, resp);
  }

  private requestTransport(): MessageTransport & RequestTransport {
    requireCapability(this.transport, TransportCapabilities.RequestReply, "Request/response needs a reply address on the broker.");
    if (!isRequestTransport(this.transport)) throw new Error(`The '${this.transport.provider}' transport declares request/reply but does not implement RequestTransport.`);
    return this.transport;
  }

  private requestContracts(): ContractIdentity[] {
    return [...[...this.requestsMap.values()].flatMap((p) => [p.request, p.response]), ...this.responders.values()];
  }

  /**
   * Consume `name:version`. `acceptVersions` lists other versions of the same contract the handler also accepts, e.g. `["1.1"]`: they
   * are loaded from the registry when they exist, and picked up later (refresh, notification) when they do not yet. A version that is
   * not listed is rejected. You are asserting that the handler reads those versions' payloads.
   */
  consumes(contract: string, handler: Handler, options: { acceptVersions?: string[]; validate?: boolean } = {}): void {
    const id = ContractIdentity.parse(contract);
    requireCapability(this.transport, TransportCapabilities.Consuming, "Consuming events needs a consumer-capable transport.");
    if (this.cons.some((c) => c.identity.name === id.name)) throw new Error(`${id.name} already has a consumer in this application.`);
    if (this.commandHandlers.some((c) => c.identity.name === id.name)) throw new Error(`${id.name} is already handled as a command in this application; use one.`);
    const extra = (options.acceptVersions ?? []).map((v) => new ContractIdentity(id.name, v));
    if (options.validate === false && extra.length) throw new Error("acceptVersions cannot be combined with validate: false: an unvalidated contract has no registry versions.");
    if (extra.some((e) => e.equals(id))) throw new Error(`${id} is already the consumed version; acceptVersions lists the other versions.`);
    this.cons.push({ identity: id, handler });
    this.accepts.set(id.name, [...new Map(extra.map((e) => [e.toString(), e])).values()]);
    this.note(options.validate, id, ...extra);
  }

  /** The contracts that come from the registry (and so can be refreshed): everything declared without `validate: false`. */
  private wanted(): ContractIdentity[] {
    return this.declared().filter((id) => this.strict.has(id.toString()));
  }

  private declared(): ContractIdentity[] {
    const all = new Map<string, ContractIdentity>();
    for (const id of [...this.pubs.values(), ...this.sendsMap.values(), ...this.cons.map((c) => c.identity), ...this.commandHandlers.map((c) => c.identity), ...[...this.accepts.values()].flat(), ...this.requestContracts()]) all.set(id.toString(), id);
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
    if (!this.wanted().some((w) => w.equals(id))) {
      const hint = this.declared().some((d) => d.equals(id)) ? " It is declared validate: false, so it has no registry version to refresh." : "";
      throw new Error(`${id} is not configured for this application (publishes, consumes or acceptVersions).${hint}`);
    }
    const registry = this.registryOrThrow();
    return this.store.refresh(id, (i) => registry.get(i), options.expectedHash);
  }

  /**
   * Check every configured contract against the registry: load the missing ones, flag any that differ from what is loaded. Runs on a
   * timer (`contractRefreshIntervalMs`) and after a broker reconnect; call it yourself for a forced refresh.
   */
  async reconcileContracts(): Promise<RefreshResult[]> {
    if (this.wanted().length === 0) return [];   // nothing comes from the registry (everything is validate: false)
    const registry = this.registryOrThrow();
    return Promise.all(this.wanted().map((id) => this.store.refresh(id, (i) => registry.get(i))));
  }

  private registryOrThrow(): RegistryClient {
    if (!this.o.registryUrl) throw new Error("registryUrl is required to refresh contracts.");
    return new RegistryClient(this.o.registryUrl, undefined, this.registryToken);
  }

  /** Refresh outcomes counted since the object was created, by outcome name (`loaded`, `unchanged`, `conflict`, ...). */
  get refreshStats(): Readonly<Record<string, number>> {
    return { ...this.store.stats };
  }

  /** True while started and the broker connection is up (use for readiness probes). */
  get isReady(): boolean {
    return this.started && this.transport.isReady && !this.stopping;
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

  /**
   * Load every declared contract from the registry (or build the unvalidated ones) without connecting to the broker, so a service
   * that only writes to the transactional outbox (docs/outbox-typescript.md) can validate and prepare messages. `start()` does this
   * itself. Throws `StartupError`.
   */
  async loadContracts(): Promise<void> {
    await this.loadContractsOnce();
  }

  private async startOnce(): Promise<void> {
    await this.loadContractsOnce();
    for (const id of this.pubs.values()) this.transport.declarePublisher(id);
    await this.transport.start();   // throws StartupError (transient says whether the startup retry window applies)
    await this.startRuntime();
  }

  private async loadContractsOnce(): Promise<void> {
    const required = new Set([...this.pubs.values(), ...this.sendsMap.values(), ...this.cons.map((c) => c.identity), ...this.commandHandlers.map((c) => c.identity), ...this.requestContracts()].map((i) => i.toString())); // failing to load these fails startup
    const extras = new Set([...this.accepts.values()].flat().map((i) => i.toString()));
    const wanted = new Map<string, ContractIdentity>();
    for (const id of this.declared()) wanted.set(id.toString(), id);

    const registry = this.o.registryUrl ? new RegistryClient(this.o.registryUrl, undefined, this.registryToken) : undefined;
    const problems: string[] = [];
    let transient = false;
    for (const [key, id] of [...wanted].sort(([a], [b]) => a.localeCompare(b))) {
      if (this.store.has(id)) continue;
      if (!this.strict.has(key)) {
        // Declared `validate: false`: no registry request, no schema. The pipeline still checks protocol and envelope.
        this.log.warn(`Contract ${id} is used without validation: it has no registered schema, so its messages are not checked`);
        this.store.add({ identity: id, hash: "", validator: new SchemaValidator({}) });
        continue;
      }
      if (!registry) {
        problems.push(`Contract ${id} needs a registry to validate against: set registryUrl, or declare it with validate: false.`);
        continue;
      }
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
  }

  private async startRuntime(): Promise<void> {
    if (this.cons.length || this.commandHandlers.length) {
      if (!isConsumerTransport(this.transport)) throw new StartupError(`The '${this.transport.provider}' transport cannot consume.`);
      requireCapability(this.transport, TransportCapabilities.Consuming);
      const t = this.transport;
      const endpoints: ConsumerEndpoint[] = [
        ...this.cons.map((c) => ({ contract: c.identity, handler: this.pipelineHandler(c.identity, c.handler, false), command: false })),
        ...this.commandHandlers.map((c) => ({ contract: c.identity, handler: this.pipelineHandler(c.identity, c.handler, true), command: true })),
      ];
      await t.startConsuming(endpoints, { retry: this.schedule, shutdownTimeoutMs: this.o.shutdownTimeoutMs });
    }
    if (this.requestsMap.size) await this.requestTransport().startReplyConsumer((m) => this.onReply(m));
    if (this.notifyHandler || this.o.refreshOnNotification) await this.startNotifications();
    this.started = true;
    if (this.o.contractRefreshIntervalMs > 0 && !this.refreshTimer) {
      this.refreshTimer = setInterval(() => {
        void this.reconcileContracts().catch((e: unknown) => this.log.error(`Periodic contract reconcile failed: ${errorText(e)}`));
      }, this.o.contractRefreshIntervalMs);
      this.refreshTimer.unref();
    }
    this.log.info(`Messaging runtime ready (${this.store.items.size} contract(s))`);
  }

  private notifyHandler?: NotificationHandler;
  private notifyResync?: ResyncHandler;
  private readonly deduper = new NotificationDeduper();

  /**
   * Hear "contract published" notifications from the registry (docs/contract-notifications.md); call before `start()`.
   *
   * Each running instance receives every notification. They are hints, never schema bytes: fetch the authoritative contract from the
   * registry. Duplicates and malformed bodies are dropped; delayed, reordered or lost ones are possible, so `onResync` runs after every
   * broker reconnect for you to reconcile with the registry.
   */
  onContractPublished(handler: NotificationHandler, onResync?: ResyncHandler): void {
    requireCapability(this.transport, TransportCapabilities.Notifications, "Registry notifications are delivered over the broker.");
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

  private readonly resyncAfterReconnect = async (): Promise<void> => {
    if (this.o.refreshOnNotification) await this.reconcileContracts(); // notifications may have been missed while disconnected
    if (this.notifyResync) await this.notifyResync();
  };

  private async startNotifications(): Promise<void> {
    requireCapability(this.transport, TransportCapabilities.Notifications, "Registry notifications are delivered over the broker.");
    const t = this.transport;
    if (!isNotificationTransport(t)) throw new StartupError(`The '${t.provider}' transport cannot receive notifications.`);
    if (this.notifyResync || this.o.refreshOnNotification) {
      t.onReconnect(this.resyncAfterReconnect);   // one stable function: a transport keeps one callback per identity, so a restart does not stack duplicates
    }
    await t.startNotifications((body) => this.processNotification(body));
  }

  private readonly schedule: RetrySchedule;
  private readonly inboxGuard: InboxGuard | undefined;

  /** Adapts the consumer pipeline to the transport's handler interface (and tells a failed request's caller). */
  private pipelineHandler(identity: ContractIdentity, handler: Handler, command: boolean) {
    const t = this.transport;
    if (!isConsumerTransport(t)) throw new Error("not a consumer transport");
    const pipeline = new ConsumerPipeline(
      this.store.get(identity)!, handler, this.o.maxConsumerAttempts, this.o.discardOnFailure,
      (level, msg) => this.log[level](msg), this.inboxGuard, t.consumerName(identity, command), this.acceptedFor(identity), this.o.tracing,
      telemetry.messagingSystem(t.provider),
    );
    return {
      handle: (m: InboundTransportMessage) => pipeline.handle(m.body, m.headers),
      notifyFailure: async (m: InboundTransportMessage, result: InboundResult) => {
        if (m.headers[H.messageKind] !== "request") return;
        await this.replyFailure(m.headers, result.disposition === "invalid" ? "invalid-request" : "handler-failed");
      },
    };
  }

  private async closeTransport(): Promise<void> {
    this.started = false;
    for (const p of [...this.pending.values()])   // nobody can answer any more: fail the callers instead of leaving them to time out
      p.reject(new TransportUnavailableError("Messaging stopped, or the broker connection was closed, while waiting for a response."));
    this.pending.clear();
    await this.transport.stop();
  }

  /** Stop taking deliveries, let in-flight handlers finish (bounded), then close. */
  async stop(): Promise<void> {
    this.stopping = true;
    if (this.refreshTimer) clearInterval(this.refreshTimer);
    this.refreshTimer = undefined;
    if (isConsumerTransport(this.transport)) await this.transport.stopConsuming();   // in-flight handlers finish, bounded by shutdownTimeoutMs
    await this.closeTransport();
    this.stopping = false;
    this.log.info("Messaging runtime stopped");
  }

  // -- publishing ------------------------------------------------------------------------------------------
  /** Validate `payload` locally, wrap it in the envelope and publish with a broker confirm. Returns the messageId. */
  async publish(
    contractName: string, payload: unknown, opts: { correlationId?: string; causationId?: string; signal?: AbortSignal } = {},
  ): Promise<string> {
    if (!this.isReady) throw new TransportUnavailableError("Cannot publish: messaging is not ready (not started, or the broker connection is down).");
    const identity = this.pubs.get(contractName);
    if (!identity) throw new Error(`${contractName} is not declared for publishing. Call publishes('${contractName}:<version>').`);
    return telemetry.withPublishSpan(this.o.tracing, identity, telemetry.destination(this.transport, identity.name), (span) =>
      this.publishNow(identity, payload, opts, span), false, telemetry.messagingSystem(this.transport.provider));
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
    if (!this.isReady) throw new TransportUnavailableError("Cannot send: messaging is not ready (not started, or the broker connection is down).");
    const identity = this.sendsMap.get(contractName);
    if (!identity) throw new Error(`${contractName} is not declared for sending. Call sends('${contractName}:<version>').`);
    return telemetry.withPublishSpan(this.o.tracing, identity, telemetry.destination(this.transport, identity.name, endpoint), (span) =>
      this.publishNow(identity, payload, opts, span, endpoint), true, telemetry.messagingSystem(this.transport.provider));
  }

  // -- request / response (docs/request-response.md) ------------------------------------------------------
  /**
   * Send `payload` as a request to `endpoint` and return the response payload (validated against the response contract).
   *
   * Rejects with `RequestTimeoutError` when nothing arrives within `timeoutMs` (the handler may still have run), `RequestFailedError`
   * when the responder answered with an error, `InvalidResponseError` when the answer does not satisfy the response contract, and
   * everything `send` throws. Aborting `signal` abandons the request; there is no recall, so it may still be processed. Every exit
   * releases the pending entry.
   */
  async request(
    contractName: string, endpoint: string, payload: unknown,
    opts: { timeoutMs?: number; correlationId?: string; causationId?: string; signal?: AbortSignal } = {},
  ): Promise<any> {
    if (!topology.validEndpoint(endpoint))
      throw new Error(`'${String(endpoint)}' is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit.`);
    const timeoutMs = opts.timeoutMs ?? 30_000;
    if (!(timeoutMs > 0 && timeoutMs <= 3_600_000)) throw new Error("timeoutMs must be greater than 0 and at most 3600000");
    const pair = this.requestsMap.get(contractName);
    if (!pair) throw new Error(`${contractName} is not declared as a request. Call requests('${contractName}:<version>', '<response>:<version>').`);
    const rt = this.requestTransport();
    const replyAddress = rt.replyAddress;
    if (!this.isReady || !replyAddress) throw new TransportUnavailableError("Cannot request: messaging is not ready (not started, or the broker connection is down).");
    const identity = pair.request;
    const messageId = randomUUID();
    const deadline = Date.now() + timeoutMs;
    // Registered before the send: a fast reply cannot beat it.
    const response = new Promise<unknown>((resolve, reject) => this.pending.set(messageId, { resolve, reject, expected: pair.response }));
    response.catch(() => undefined);   // a send that fails first must not leave an unhandled rejection behind
    let timer: NodeJS.Timeout | undefined;
    let onAbort: (() => void) | undefined;
    try {
      const headers = {
        [H.messageKind]: "request", [H.replyTo]: replyAddress, [H.expiresAt]: new Date(deadline).toISOString(),
      };
      await telemetry.withPublishSpan(this.o.tracing, identity, telemetry.destination(this.transport, identity.name, endpoint), (span) =>
        this.publishNow(identity, payload, opts, span, endpoint, { messageId, headers, ttlMs: timeoutMs }), true, telemetry.messagingSystem(this.transport.provider));
      return await new Promise<unknown>((resolve, reject) => {
        timer = setTimeout(() => reject(new RequestTimeoutError(
          `No response for ${identity} from endpoint '${endpoint}' within ${timeoutMs / 1000}s. The request may still be processed.`,
        )), Math.max(0, deadline - Date.now()));
        if (opts.signal) {
          if (opts.signal.aborted) return reject(opts.signal.reason);
          onAbort = () => reject(opts.signal!.reason);
          opts.signal.addEventListener("abort", onAbort, { once: true });
        }
        response.then(resolve, reject);
      });
    } finally {
      clearTimeout(timer);
      if (onAbort) opts.signal?.removeEventListener("abort", onAbort);
      this.pending.delete(messageId);
    }
  }

  private onReply(msg: InboundTransportMessage): void {
    const headers = msg.headers;
    const requestId = (headers[H.inReplyTo] ?? "").toLowerCase();
    const entry = this.pending.get(requestId);
    if (!entry) {
      this.log.info(`Dropped a response for request ${requestId || "?"}: not waiting for it (late, duplicate or unknown)`);
      return;
    }
    this.pending.delete(requestId);   // the first reply wins; a duplicate finds nothing
    try {
      entry.resolve(this.readReply(entry.expected, headers, msg.body));
    } catch (ex) {
      entry.reject(ex);
    }
  }

  private readReply(expected: ContractIdentity, headers: Record<string, string>, body: Buffer): unknown {
    let payload: any, messageType: unknown;
    try {
      const env = JSON.parse(body.toString("utf8"));
      payload = env.payload;
      messageType = env.messageType;
      if (payload === undefined || typeof messageType !== "string") throw new Error("missing fields");
    } catch (ex) {
      throw new InvalidResponseError("The reply is not a well-formed envelope.", { cause: ex });
    }
    if (headers[H.replyStatus] === "error") {
      if (messageType !== ERROR_RESPONSE_TYPE || payload === null || typeof payload !== "object" || Array.isArray(payload))
        throw new InvalidResponseError("The error reply is not a polytransit.error-response.");
      const { code, message } = payload;
      if (typeof code !== "string" || typeof message !== "string" || !topology.validFailureCode(code) || codePointLength(message) > 1024)
        throw new InvalidResponseError("The error reply has a malformed code or message.");
      throw new RequestFailedError(code, message);
    }
    if (headers[H.replyStatus] !== "ok") throw new InvalidResponseError("The reply has no valid x-reply-status.");
    if (messageType !== expected.name) throw new InvalidResponseError(`Expected a response of contract ${expected.name}, got '${messageType}'.`);
    const errors = this.store.get(expected)!.validator.validate(payload);
    if (errors.length) throw new InvalidResponseError(`The response failed validation against ${expected} (${errors.length} error(s)).`);
    return payload;
  }

  private responder(resp: ContractIdentity, handler: (ctx: MessageContext) => unknown): Handler {
    return async (ctx) => {
      const replyTo = ctx.headers[H.replyTo];
      if (ctx.headers[H.messageKind] !== "request" || !this.requestTransport().isValidReplyAddress(replyTo))
        throw new InvalidMessageError("A request handler received a message without a valid reply address (sent with send() instead of request()?).");
      if (expired(ctx.headers[H.expiresAt])) {
        this.log.warn(`Skipped request ${ctx.messageId}: its caller stopped waiting (or caller and responder clocks differ by more than ${CLOCK_TOLERANCE_MS / 1000}s)`);
        return;
      }
      const correlation = ctx.correlationId || ctx.messageId.toLowerCase();
      let result: unknown;
      try {
        result = await handler(ctx);
      } catch (ex) {
        if (ex instanceof RequestFailure) {
          await this.publishReply(replyTo, ctx.messageId, correlation, undefined, { code: ex.code, message: ex.reason });
          return;
        }
        throw ex;
      }
      const json = JSON.stringify(result);
      if (json === undefined) throw new Error("the response is not JSON-serializable");
      const wire = JSON.parse(json);
      const errors = this.store.get(resp)!.validator.validate(wire);
      if (errors.length) throw new ContractValidationError(resp.toString(), errors); // a handler that answers badly has failed: retried, then the caller is told
      await this.publishReply(replyTo, ctx.messageId, correlation, resp, wire);
    };
  }

  /** Tell the caller its request ended in the invalid / error queue. Best effort: the request is already settled. */
  private async replyFailure(headers: Record<string, string>, code: string): Promise<void> {
    const replyTo = headers[H.replyTo], requestId = headers[H.messageId];
    if (!hasCapability(this.transport, TransportCapabilities.RequestReply) || !this.requestTransport().isValidReplyAddress(replyTo) || !requestId) return;
    const text = code === "invalid-request" ? "The request did not satisfy its contract." : "The request could not be processed.";
    try {
      await this.publishReply(replyTo, requestId, headers[H.correlationId] || requestId.toLowerCase(), undefined, { code, message: text });
    } catch (ex) {
      this.log.warn(`Could not send the ${code} response for request ${requestId}: ${errorText(ex)}`);
    }
  }

  /** Non-persistent, mandatory, to the default exchange: a returned reply means the caller is gone and there is nobody to tell. */
  private async publishReply(replyTo: string, requestId: string, correlation: string, response: ContractIdentity | undefined, payload: unknown): Promise<void> {
    const messageId = randomUUID();
    requestId = requestId.toLowerCase();
    const name = response ? response.name : ERROR_RESPONSE_TYPE, version = response ? response.version : "1.0";
    const envelope = {
      messageId, messageType: name, contractVersion: version, timestamp: utcNow(), correlationId: correlation, causationId: requestId,
      source: this.o.applicationName, payload,
    };
    const headers: Record<string, string> = {
      [H.messageId]: messageId, [H.messageType]: name, [H.contractVersion]: version, [H.protocol]: PROTOCOL_VERSION, [H.source]: this.o.applicationName,
      [H.correlationId]: correlation, [H.causationId]: requestId,
      [H.messageKind]: "response", [H.inReplyTo]: requestId, [H.replyStatus]: response ? "ok" : "error",
    };
    telemetry.inject(this.o.tracing, headers);
    await this.requestTransport().publishReply(replyTo, {
      contract: response ?? new ContractIdentity(ERROR_RESPONSE_TYPE, "1.0"), body: Buffer.from(JSON.stringify(envelope), "utf8"), headers, persistent: false,
    });
  }

  private async publishNow(
    identity: ContractIdentity, payload: unknown,
    opts: { correlationId?: string; causationId?: string; signal?: AbortSignal }, span: Parameters<typeof telemetry.describePublish>[0],
    endpoint?: string, extra: { messageId?: string; headers?: Record<string, string>; ttlMs?: number } = {},
  ): Promise<string> {
    const message = this.buildMessage(identity, payload, opts, span, endpoint, extra);
    const messageId = message.headers[H.messageId]!;
    opts.signal?.throwIfAborted();   // aborted before the send: nothing was sent
    await this.transport.publish(message, opts.signal ? { signal: opts.signal } : {});
    this.log.info(`${endpoint !== undefined ? `Sent command to ${endpoint}:` : "Published"} message ${messageId} for contract ${identity}`);
    return messageId;
  }

  /** Validate `payload` and build the wire message (canonical envelope and headers) exactly as `publish` / `send` send it. */
  private buildMessage(
    identity: ContractIdentity, payload: unknown, opts: { correlationId?: string; causationId?: string },
    span: Parameters<typeof telemetry.describePublish>[0] | undefined, endpoint?: string,
    extra: { messageId?: string; headers?: Record<string, string>; ttlMs?: number } = {},
  ): OutboundTransportMessage {
    // Validate exactly the JSON that will be sent.
    const payloadJson = JSON.stringify(payload);
    if (payloadJson === undefined) throw new Error("payload is not JSON-serializable");
    const parsed = JSON.parse(payloadJson);
    const errors = this.store.get(identity)!.validator.validate(parsed);
    if (errors.length) {
      this.log.warn(`Contract validation failed for ${identity} (${errors.length} error(s)); message not published`);
      throw new ContractValidationError(identity.toString(), errors);
    }

    const messageId = extra.messageId ?? randomUUID();
    const { correlationId, causationId } = telemetry.resolveCorrelation(telemetry.currentMessage(), opts.correlationId, opts.causationId);
    if (span) telemetry.describePublish(span, messageId, correlationId, causationId);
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
    if (extra.headers) Object.assign(headers, extra.headers);
    telemetry.inject(this.o.tracing, headers);

    return {
      contract: identity, body: Buffer.from(JSON.stringify(envelope), "utf8"), headers,
      ...(endpoint !== undefined ? { endpoint } : {}), ...(extra.ttlMs !== undefined ? { ttlMs: extra.ttlMs } : {}),
    };
  }

  // -- transactional outbox support (docs/outbox-typescript.md) --------------------------------------------
  /** True when the contract is declared for publishing (`command: false`) or sending (`command: true`) WITH registry validation. */
  isValidated(contractName: string, command = false): boolean {
    const id = (command ? this.sendsMap : this.pubs).get(contractName);
    return id !== undefined && this.strict.has(id.toString());
  }

  /**
   * Build the event `publish` would send, without sending it: validated, with its envelope, correlation and trace headers. For the
   * outbox writer. Needs `loadContracts()` (or `start()`) first. Does not need the broker.
   */
  prepareEvent(contractName: string, payload: unknown, opts: { correlationId?: string; causationId?: string } = {}): OutboundTransportMessage {
    const identity = this.pubs.get(contractName);
    if (!identity) throw new Error(`${contractName} is not declared for publishing. Call publishes('${contractName}:<version>').`);
    this.requireLoaded(identity);
    return this.buildMessage(identity, payload, opts, undefined);
  }

  /** The command counterpart of `prepareEvent` (declared with `sends`). */
  prepareCommand(contractName: string, endpoint: string, payload: unknown, opts: { correlationId?: string; causationId?: string } = {}): OutboundTransportMessage {
    if (!topology.validEndpoint(endpoint))
      throw new Error(`'${String(endpoint)}' is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit.`);
    const identity = this.sendsMap.get(contractName);
    if (!identity) throw new Error(`${contractName} is not declared for sending. Call sends('${contractName}:<version>').`);
    this.requireLoaded(identity);
    return this.buildMessage(identity, payload, opts, undefined, endpoint);
  }

  private requireLoaded(identity: ContractIdentity): void {
    if (!this.store.has(identity)) throw new Error(`Contract ${identity} is not loaded yet: await loadContracts() (or start()) before preparing messages.`);
  }
}

/** Thrown values are not always Errors (a handler can reject with undefined or throw null). */
function errorText(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}
