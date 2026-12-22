/**
 * The Azure Service Bus transport adapter for events (PT-933, docs/azure-service-bus-typescript.md, ADR 016).
 *
 * One **topic per event contract** (named exactly like the contract) and one **subscription per consuming application** on it (named exactly like the application), with the
 * same wire format as the .NET adapter (`PolyTransit.AzureServiceBus`): the broker `MessageId` is `x-message-id`, every header an application property, the body the canonical
 * envelope JSON. Workers of one application compete on that application's subscription; two applications each get their own copy.
 *
 * This is a separate entry point (`polytransit/azure-servicebus`) with `@azure/service-bus` as an optional peer dependency, so importing `polytransit` never loads an Azure SDK.
 * Point-to-point **commands** (PT-934) go to one queue per endpoint and contract, `<endpoint>/<contract>._command` (the .NET name), consumed by the workers of that endpoint only; a missing queue is
 * `EndpointNotFoundError` and a sender never creates one. Request/response (docs/request-response-cloud-design.md) uses one session-enabled reply queue per application, one session per process. Registry notifications (docs/contract-notifications-cloud-design.md) are heard on the topic `polytransit.contracts` through a
 * per-process subscription; native scheduling is not supported and fails deterministically (`UnsupportedTransportCapabilityError`).
 */
import { randomUUID } from "node:crypto";
import {
  ServiceBusAdministrationClient, ServiceBusClient, type ProcessErrorArgs, type ServiceBusMessage, type ServiceBusReceivedMessage, type ServiceBusReceiver, type ServiceBusSender,
  type ServiceBusSessionReceiver,
} from "@azure/service-bus";
import type { ContractIdentity } from "./contracts.js";
import * as topology from "./topology.js";
import { H } from "./envelope.js";
import { EndpointNotFoundError, PublishOutcomeUnknownError, PublishRejectedError, StartupError, TransportUnavailableError } from "./errors.js";
import { readRetryCount, type InboundResult } from "./pipeline.js";
import {
  TransportCapabilities, TransportProvisioningMode, TransportResourceMissingError, UnsupportedTransportCapabilityError, classifyPublishOutcome,
  type ConsumeSettings, type ConsumerEndpoint, type ConsumerTransport, type EventRouteTransport, type InboundTransportMessage, type MessageTransport, type OutboundTransportMessage,
  type NotificationTransport, type PublishOptions, type RequestTransport,
} from "./transport.js";

export const PROVIDER = "azure-service-bus";
export const MAX_TOPIC_LENGTH = 260;
export const MAX_SUBSCRIPTION_LENGTH = 50;
/** Addresses a redelivered copy to one application's subscription (a subscription rule uses it; the transport also enforces it on receive). */
export const TARGET_APPLICATION_PROPERTY = "x-target-application";
export const TARGET_RULE_NAME = "polytransit-target";
/** The topic the registry announces published contracts on. */
export const NOTIFICATION_TOPIC = "polytransit.contracts";
/** Milliseconds after the listener starts, or recovers, before the resync callback runs; and the shortest gap between two resyncs caused by problems. */
export const NOTIFICATION_RESYNC_DELAY_MS = 5_000;
export const NOTIFICATION_MIN_RESYNC_INTERVAL_MS = 60_000;
export const COMMAND_QUEUE_SUFFIX = "._command";
export const REPLY_QUEUE_SUFFIX = "._reply";
/** A reply to a caller that is gone expires unread after this long when the response carries no `x-expires-at` (a live caller gets it in milliseconds). */
export const REPLY_TTL_MS = 60_000;
/** Milliseconds after a connection problem during which the transport reports itself not ready (the SDK reconnects by itself and gives no positive signal; a publish in the window is "not sent"). */
export const PROBLEM_WINDOW_MS = 10_000;

const TOPIC = /^[A-Za-z0-9]([A-Za-z0-9._/-]*[A-Za-z0-9])?$/;
const SUBSCRIPTION = /^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?$/;
/** The longest dead-letter description kept (Service Bus limits it). */
const DESCRIPTION_LIMIT = 4096;

/** The topic of an event contract: its name (letters, digits, `. _ - /`, at most 260 characters, starting and ending with a letter or digit). Throws `RangeError` for a name that can never be a topic. */
export function topicFor(contractName: string): string {
  if (contractName.length > MAX_TOPIC_LENGTH || !TOPIC.test(contractName))
    throw new RangeError(`The contract name '${contractName}' cannot be a Service Bus topic name (letters, digits, '.', '_', '-', '/', at most ${MAX_TOPIC_LENGTH} characters, starting and ending with a letter or digit).`);
  return contractName;
}

/** The subscription of a consuming application: its name (letters, digits, `. _ -`, at most 50 characters, starting and ending with a letter or digit). Throws `RangeError` for a name that can never be one. */
export function subscriptionFor(applicationName: string): string {
  if (applicationName.length > MAX_SUBSCRIPTION_LENGTH || !SUBSCRIPTION.test(applicationName))
    throw new RangeError(`The application name '${applicationName}' cannot be a Service Bus subscription name (letters, digits, '.', '_', '-', at most ${MAX_SUBSCRIPTION_LENGTH} characters, starting and ending with a letter or digit). Shorten the application name.`);
  return applicationName;
}

/** The queue of the commands of a contract for an endpoint: `<endpoint>/<contract>._command` (the .NET name; `/` cannot occur in an endpoint, so two pairs never share a queue). Throws `RangeError` for names that can never be a queue. */
export function commandQueueFor(endpoint: string, contractName: string): string {
  const name = `${endpoint}/${contractName}${COMMAND_QUEUE_SUFFIX}`;
  if (name.length > MAX_TOPIC_LENGTH || !TOPIC.test(name))
    throw new RangeError(`The endpoint '${endpoint}' and contract '${contractName}' cannot be a Service Bus queue name (letters, digits, '.', '_', '-', '/', at most ${MAX_TOPIC_LENGTH} characters, starting and ending with a letter or digit).`);
  return name;
}

/** The session-enabled reply queue of an application: `<application>._reply`. Throws `RangeError` for a name that can never own one. */
export function replyQueueFor(applicationName: string): string {
  const name = `${applicationName}${REPLY_QUEUE_SUFFIX}`;
  if (name.length > MAX_TOPIC_LENGTH || !TOPIC.test(name) || !topology.validReplyAddress(topology.replyQueueName(applicationName, "0".repeat(32))))
    throw new RangeError(`The application '${applicationName}' cannot own a Service Bus reply queue (letters, digits, '.', '_', '-', at most ${MAX_TOPIC_LENGTH} characters, starting and ending with a letter or digit).`);
  return name;
}

/** The queue and session a validated reply address names (`<application>._reply.<32 hex>`): the broker entity is derived from the address, so a hostile `x-reply-to` can name nothing but the reply queue of an application. */
export function replyTargetFor(address: string): { queue: string; sessionId: string } {
  if (!topology.validReplyAddress(address)) throw new RangeError(`'${String(address)}' is not a valid reply address.`);
  const split = address.length - 33;   // '.' + 32 hex
  return { queue: replyQueueFor(address.slice(0, split - REPLY_QUEUE_SUFFIX.length)), sessionId: address.slice(split + 1) };
}

/** The SQL filter of the target rule: untargeted messages and copies addressed to this application. */
export function targetFilter(applicationName: string): string {
  return `[${TARGET_APPLICATION_PROPERTY}] IS NULL OR [${TARGET_APPLICATION_PROPERTY}] = '${applicationName.replaceAll("'", "''")}'`;
}

/** Counters the transport keeps (the .NET adapter's meter, as plain numbers): read `transport.stats`, or export them yourself. */
export interface TransportStats {
  published: number;
  /** By neutral outcome: `not-sent`, `rejected`, `unknown`. */
  publishFailed: Record<string, number>;
  /** By disposition: `ack`, `retry`, `defer`, `fault`, `invalid`, `discard`. */
  settled: Record<string, number>;
  /** Deliveries the broker accepted back after a failure or a shutdown. */
  abandoned: number;
  /** Settlements the broker refused because the lock had expired. */
  lockLost: number;
}

/** An Azure credential (anything from `@azure/identity`, such as `DefaultAzureCredential`). */
export interface TokenCredential {
  getToken(scopes: string | string[], options?: any): Promise<{ token: string; expiresOnTimestamp: number } | null>;
}

export interface AzureServiceBusOptions {
  /** Set `connectionString` (a shared access key, or the development emulator) **or** `fullyQualifiedNamespace` with a `credential` (for example `new DefaultAzureCredential()` from `@azure/identity`). */
  connectionString?: string;
  fullyQualifiedNamespace?: string;
  credential?: TokenCredential;
  /** `verify-existing` (default): create nothing, fail at startup naming anything missing; needs Send and Listen only. `create-if-missing`: create missing topics and subscriptions (needs Manage). */
  provisioningMode?: TransportProvisioningMode;
  /** Use the management API to create resources and to check a topic at startup. The development emulator has none: set false there. Default true. */
  useManagementApi?: boolean;
  /** Messages one subscription may handle at once. Default 1. */
  maxConcurrentCalls?: number;
  /** Milliseconds the message lock is renewed while a handler runs. Default 300000. */
  maxAutoLockRenewalMs?: number;
  /** Lock duration of subscriptions this transport creates, in seconds (5-300). Default 60. */
  lockDurationSeconds?: number;
  /** Deliveries before the broker dead-letters a message, on subscriptions this transport creates. Default 10. */
  maxDeliveryCount?: number;
  /** Milliseconds one send may take; past it the outcome is unknown. Default 30000. */
  operationTimeoutMs?: number;
  /** Retries of a broker operation inside the SDK before the failure is reported. Default 3. */
  maxRetries?: number;
  /** Registry notifications: the name of an existing subscription on the topic `polytransit.contracts` to listen on (Listen is enough, nothing is created). Without it every process
   *  creates its own `ntf-<32 hex>` subscription (needs `create-if-missing` and Manage on the topic), deleted at stop and removed by the broker after an hour idle. */
  notificationSubscription?: string;
  /** Milliseconds a notification receive waits for a message before polling again (also the longest a stop waits for it). Default 5000. */
  notificationReceiveWaitMs?: number;
  logger?: { info(msg: string): void; warn(msg: string): void; error(msg: string): void };
}

const silent = { info() {}, warn() {}, error() {} };

/** The code of a Service Bus SDK error (`ServiceBusError.code`), the HTTP status of a management error, or undefined. */
const codeOf = (e: unknown): string | undefined => (e as { code?: string } | null)?.code;
const statusOf = (e: unknown): number | undefined => (e as { statusCode?: number } | null)?.statusCode;
const isDenied = (e: unknown): boolean => codeOf(e) === "UnauthorizedAccess" || statusOf(e) === 401 || statusOf(e) === 403;
/** A credential could not produce a token (`@azure/identity`): often a passing problem with the token endpoint, so a publish is not sent rather than rejected. */
const isCredentialFailure = (e: unknown): boolean => ["AuthenticationError", "CredentialUnavailableError", "AggregateAuthenticationError"].includes((e as Error | null)?.name ?? "");
const isNotFound = (e: unknown): boolean => codeOf(e) === "MessagingEntityNotFound" || statusOf(e) === 404;
const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
/** Waits `ms`, or less when `signal` aborts. */
const abortableSleep = (ms: number, signal: AbortSignal) => new Promise<void>((resolve) => {
  if (signal.aborted) return resolve();
  const timer = setTimeout(done, ms);
  function done() { clearTimeout(timer); signal.removeEventListener("abort", done); resolve(); }
  signal.addEventListener("abort", done, { once: true });
});

/** The application properties as text. */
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
  return Buffer.from(JSON.stringify(b), "utf8");   // an AMQP value body that was a JSON object: re-serialised
}

/** The entity in a log line: `topic/subscription` for an event, the queue name for a command. */
const label = (entity: string, subscription: string | undefined): string => (subscription === undefined ? entity : `${entity}/${subscription}`);

const describe = (reason: string, pairs: Record<string, string>): string => {
  const text = reason + Object.entries(pairs).map(([k, v]) => `; ${k}=${v}`).join("");
  return text.length <= DESCRIPTION_LIMIT ? text : text.slice(0, DESCRIPTION_LIMIT - 1) + "…";
};

/** Events and commands over Azure Service Bus. Pass it as `new Messaging({ applicationName, transport })`; it serves one application (its subscription name). */
export class AzureServiceBusTransport implements MessageTransport, ConsumerTransport, EventRouteTransport, RequestTransport, NotificationTransport {
  readonly provider = PROVIDER;
  eventDestination(contractName: string): string { return topicFor(contractName); }
  commandDestination(endpoint: string, contractName: string): string { return commandQueueFor(endpoint, contractName); }
  readonly capabilities: number;
  readonly stats: TransportStats = { published: 0, publishFailed: {}, settled: {}, abandoned: 0, lockLost: 0 };
  private readonly o: Required<Omit<AzureServiceBusOptions, "connectionString" | "fullyQualifiedNamespace" | "credential" | "logger" | "notificationSubscription">> & Pick<AzureServiceBusOptions, "connectionString" | "fullyQualifiedNamespace" | "credential" | "notificationSubscription">;
  private readonly log: NonNullable<AzureServiceBusOptions["logger"]>;
  private readonly publishes: ContractIdentity[] = [];
  private client?: ServiceBusClient;
  private admin?: ServiceBusAdministrationClient;
  private readonly senders = new Map<string, ServiceBusSender>();
  private readonly topics = new Set<string>();
  private receivers: { receiver: ServiceBusReceiver; subscription: { close(): Promise<void> } }[] = [];
  private readonly inflight = new Set<Promise<void>>();
  private retry?: ConsumeSettings["retry"];
  private shutdownTimeoutMs = 30_000;
  private stopping = false;
  private started = false;
  private sendProblem = 0;      // Date.now() of the last sender connection problem; 0 = none
  private receiveProblem = 0;   // the same for receivers: a healthy sender must not hide a broken consumer
  private replyReceiver?: ServiceBusSessionReceiver;
  private replySubscription?: { close(): Promise<void> };
  private replySession?: string;
  private replyStop = false;
  private replyReopen?: NodeJS.Timeout;
  private notifyTask?: Promise<void>;
  private notifyStop = new AbortController();
  private notifySubscription?: string;     // the subscription this process created (and deletes), if any
  private notifyReceiver?: ServiceBusReceiver;
  private resyncTask?: Promise<void>;
  private lastResync = 0;
  private readonly reconnectCallbacks: (() => Promise<void>)[] = [];
  private receiverFailed = false;   // a receiver hit a permanent problem (a deleted subscription, a lost role)

  constructor(readonly applicationName: string, options: AzureServiceBusOptions) {
    const hasCs = !!options.connectionString?.trim(), hasNs = !!options.fullyQualifiedNamespace?.trim();
    if (hasCs === hasNs) throw new RangeError("Set either connectionString or fullyQualifiedNamespace with a credential (exactly one).");
    if (hasNs && !options.credential) throw new RangeError("fullyQualifiedNamespace needs a credential (for example new DefaultAzureCredential() from @azure/identity).");
    if (hasCs && options.credential) throw new RangeError("credential is only used with fullyQualifiedNamespace; do not set it together with connectionString.");
    if (!applicationName?.trim()) throw new RangeError("applicationName is required");
    this.o = {
      provisioningMode: options.provisioningMode ?? TransportProvisioningMode.VerifyExisting, useManagementApi: options.useManagementApi ?? true, maxConcurrentCalls: options.maxConcurrentCalls ?? 1,
      maxAutoLockRenewalMs: options.maxAutoLockRenewalMs ?? 300_000, lockDurationSeconds: options.lockDurationSeconds ?? 60,
      maxDeliveryCount: options.maxDeliveryCount ?? 10, operationTimeoutMs: options.operationTimeoutMs ?? 30_000, maxRetries: options.maxRetries ?? 3, notificationReceiveWaitMs: options.notificationReceiveWaitMs ?? 5_000,
      notificationSubscription: options.notificationSubscription, connectionString: options.connectionString, fullyQualifiedNamespace: options.fullyQualifiedNamespace, credential: options.credential,
    };
    const o = this.o;
    if (o.provisioningMode === TransportProvisioningMode.CreateIfMissing && !o.useManagementApi) throw new RangeError("create-if-missing needs the management API (useManagementApi: true); with no management API (the emulator) use verify-existing.");
    if (!Number.isInteger(o.maxConcurrentCalls) || o.maxConcurrentCalls < 1) throw new RangeError("maxConcurrentCalls must be at least 1.");
    if (o.maxAutoLockRenewalMs < 0) throw new RangeError("maxAutoLockRenewalMs must not be negative.");
    if (!(o.lockDurationSeconds >= 5 && o.lockDurationSeconds <= 300)) throw new RangeError("lockDurationSeconds must be between 5 seconds and 5 minutes (Service Bus limit).");
    if (!Number.isInteger(o.maxDeliveryCount) || o.maxDeliveryCount < 1) throw new RangeError("maxDeliveryCount must be at least 1.");
    if (!(o.operationTimeoutMs > 0)) throw new RangeError("operationTimeoutMs must be positive.");
    if (!Number.isInteger(o.maxRetries) || o.maxRetries < 0) throw new RangeError("maxRetries must not be negative.");
    if (!(o.notificationReceiveWaitMs > 0)) throw new RangeError("notificationReceiveWaitMs must be positive.");
    if (o.notificationSubscription !== undefined) subscriptionFor(o.notificationSubscription);   // RangeError for a name that can never be a subscription
    this.log = options.logger ?? silent;
    this.capabilities = TransportCapabilities.Events | TransportCapabilities.Notifications | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply | TransportCapabilities.EventRouteProvisioning | TransportCapabilities.PreprovisionedResources
      | TransportCapabilities.FailedMessageInspect | TransportCapabilities.FailedMessageCount | TransportCapabilities.FailedMessageReplay
      | (o.useManagementApi ? TransportCapabilities.CreatesResources : 0);
  }

  // -- lifecycle ------------------------------------------------------------------------------------------
  /** False before start, after stop, while a receiver reports a permanent problem, and for 10 seconds after the last connection problem a sender or receiver reported. */
  get isReady(): boolean {
    if (!this.started || !this.client || this.stopping || this.receiverFailed) return false;
    const now = Date.now();
    return (this.sendProblem === 0 || now - this.sendProblem > PROBLEM_WINDOW_MS) && (this.receiveProblem === 0 || now - this.receiveProblem > PROBLEM_WINDOW_MS);
  }

  declarePublisher(contract: ContractIdentity): void {
    if (!this.publishes.some((c) => c.equals(contract))) this.publishes.push(contract);
  }

  /** A failure that says the namespace could not be reached right now (a startup may retry it). */
  isUnreachable(error: unknown): boolean {
    const code = codeOf(error);
    if (code && ["ServiceCommunicationProblem", "ServiceTimeout", "ServerBusy", "ServiceUnavailable", "GeneralError"].includes(code)) return true;
    if (code && ["ECONNREFUSED", "ECONNRESET", "ETIMEDOUT", "ENOTFOUND", "EAI_AGAIN", "EPIPE", "ECONNABORTED"].includes(code)) return true;
    if (isCredentialFailure(error)) return true;
    const name = (error as Error | null)?.name;
    return name === "TimeoutError" || name === "OperationTimeoutError" || name === "ServiceBusError" && !isNotFound(error) && !isDenied(error) && code === undefined;
  }

  async start(): Promise<void> {
    await this.stopNotifications();
    await this.closeReply();
    await this.closeReceivers();
    await this.disposeClients();
    this.stopping = false;
    const o = this.o;
    try {
      const clientOptions = { retryOptions: { maxRetries: o.maxRetries, timeoutInMs: o.operationTimeoutMs } };
      if (o.connectionString) {
        this.client = new ServiceBusClient(o.connectionString, clientOptions);
        if (o.useManagementApi) this.admin = new ServiceBusAdministrationClient(o.connectionString);
      } else {
        this.client = new ServiceBusClient(o.fullyQualifiedNamespace!, o.credential!, clientOptions);
        if (o.useManagementApi) this.admin = new ServiceBusAdministrationClient(o.fullyQualifiedNamespace!, o.credential!);
      }
      for (const identity of this.publishes) await this.ensureEventRoute(identity);   // a publisher declares its topics when it starts
    } catch (ex) {
      await this.disposeClients();
      if (ex instanceof TransportResourceMissingError || ex instanceof RangeError) throw ex;
      throw new StartupError(`Azure Service Bus unavailable: ${(ex as Error).message}`, this.isUnreachable(ex), { cause: ex });
    }
    this.started = true;
  }

  private async disposeClients(): Promise<void> {
    this.started = false;
    this.topics.clear();
    this.receiverFailed = false;
    this.sendProblem = this.receiveProblem = 0;
    const senders = [...this.senders.values()];
    this.senders.clear();
    const { admin, client } = this;
    this.admin = this.client = undefined;
    for (const closer of [...senders.map((s) => () => s.close()), ...(client ? [() => client.close()] : [])]) await closer().catch(() => {});
    void admin;   // the management client holds no connection
  }

  async stop(): Promise<void> {
    await this.stopNotifications();
    await this.stopConsuming();
    await this.closeReply();
    await this.disposeClients();
  }

  // -- provisioning ---------------------------------------------------------------------------------------
  private unauthorized(resource: string, action: string, ex: unknown): TransportResourceMissingError {
    return new TransportResourceMissingError(resource, `Not authorized to ${action} '${resource}'. create-if-missing needs Manage rights; verify-existing needs Send and Listen (and Manage only to check topics through the management API). (${(ex as Error).message})`, { cause: ex });
  }

  /** Creates (`create-if-missing`) or verifies (`verify-existing`, with the management API) the topic of an event contract. Idempotent. */
  async ensureEventRoute(contract: ContractIdentity): Promise<void> {
    if (!this.client) throw new TransportUnavailableError("The transport is not started.");
    const topic = topicFor(contract.name);
    if (this.topics.has(topic)) return;
    if (this.admin) {
      try {
        if (this.o.provisioningMode === TransportProvisioningMode.CreateIfMissing) {
          try {
            await this.admin.createTopic(topic);
            this.log.info(`Topology created: topic ${topic}`);
          } catch (ex) {
            if (statusOf(ex) !== 409) throw ex;   // already exists
          }
        } else {
          try {
            await this.admin.getTopic(topic);
          } catch (ex) {
            if (statusOf(ex) === 404) throw new TransportResourceMissingError(topic, `The Service Bus topic '${topic}' does not exist. Create it (and a subscription per consuming application), or set provisioningMode to create-if-missing.`, { cause: ex });
            throw ex;
          }
        }
      } catch (ex) {
        if (ex instanceof TransportResourceMissingError) throw ex;
        if (!isDenied(ex)) throw ex;
        if (this.o.provisioningMode === TransportProvisioningMode.CreateIfMissing) throw this.unauthorized(topic, "create", ex);
        // A Send-only identity cannot look at the topic through the management API; the publish itself will name a missing topic.
        this.log.warn(`Not authorized to check that topic '${topic}' exists (Manage rights, or useManagementApi: false); the first publish will report it if it is missing`);
      }
    }
    this.topics.add(topic);
  }

  private async ensureSubscription(topic: string, subscription: string): Promise<void> {
    const o = this.o;
    if (o.provisioningMode === TransportProvisioningMode.CreateIfMissing) {
      const admin = this.admin!;
      try {
        try {
          await admin.createTopic(topic);
          this.log.info(`Topology created: topic ${topic}`);
        } catch (ex) {
          if (statusOf(ex) !== 409) throw ex;
        }
        try {
          await admin.createSubscription(topic, subscription, { lockDuration: `PT${o.lockDurationSeconds}S`, maxDeliveryCount: o.maxDeliveryCount });
        } catch (ex) {
          if (statusOf(ex) === 409) return;   // never altered afterwards
          throw ex;
        }
        try {
          // The target rule replaces the default match-everything rule: untargeted events and redelivery copies addressed to this application only.
          await admin.createRule(topic, subscription, TARGET_RULE_NAME, { sqlExpression: targetFilter(this.applicationName) });
          await admin.deleteRule(topic, subscription, "$Default").catch((ex) => { if (statusOf(ex) !== 404) throw ex; });
        } catch (ex) {
          // Never leave a subscription we created without its rule: the next start would find it and, never altering it, keep it that way.
          await admin.deleteSubscription(topic, subscription).catch(() => {});
          throw ex;
        }
        this.log.info(`Topology created: subscription ${topic}/${subscription}`);
      } catch (ex) {
        if (isDenied(ex)) throw this.unauthorized(`${topic}/${subscription}`, "create", ex);
        throw ex;
      }
      return;
    }
    // verify-existing: a read-only look at the subscription on the data plane (Listen is enough); nothing is created.
    const probe = this.client!.createReceiver(topic, subscription);
    try {
      await probe.peekMessages(1);
    } catch (ex) {
      if (isNotFound(ex))
        throw new TransportResourceMissingError(`${topic}/${subscription}`, `The Service Bus subscription '${subscription}' on topic '${topic}' does not exist. Create it (with the '${TARGET_RULE_NAME}' rule from docs/azure-service-bus.md), or set provisioningMode to create-if-missing.`, { cause: ex });
      if (isDenied(ex)) throw this.unauthorized(`${topic}/${subscription}`, "listen on", ex);
      throw ex;
    } finally {
      await probe.close().catch(() => {});
    }
  }

  /** Creates (`create-if-missing`, needs Manage) or verifies (`verify-existing`, a read-only look needing Listen) the command queue of this application. Never altered if it exists. */
  private async ensureQueue(queue: string, reply = false): Promise<void> {
    const o = this.o;
    if (o.provisioningMode === TransportProvisioningMode.CreateIfMissing) {
      try {
        // The longest request lives one hour; a reply to a caller that is gone expires unread, never dead-lettered (nobody would look).
        await this.admin!.createQueue(queue, reply
          ? { lockDuration: `PT${o.lockDurationSeconds}S`, maxDeliveryCount: 1, requiresSession: true, defaultMessageTimeToLive: "PT1H", deadLetteringOnMessageExpiration: false }
          : { lockDuration: `PT${o.lockDurationSeconds}S`, maxDeliveryCount: o.maxDeliveryCount });
        this.log.info(`Topology created: queue ${queue}`);
      } catch (ex) {
        if (statusOf(ex) !== 409) {
          if (isDenied(ex)) throw this.unauthorized(queue, "create", ex);
          throw ex;
        }
        // already exists: never altered afterwards
      }
      if (reply) await this.verifyReplyQueue(queue);   // an existing queue is never altered, so one without sessions must fail now, not at the first timeout
      return;
    }
    if (reply) {
      await this.verifyReplyQueue(queue);
      return;
    }
    const probe = this.client!.createReceiver(queue);
    try {
      await probe.peekMessages(1);
    } catch (ex) {
      if (isNotFound(ex)) throw new TransportResourceMissingError(queue, `The Service Bus queue '${queue}' does not exist. Create it, or set provisioningMode to create-if-missing.`, { cause: ex });
      if (isDenied(ex)) throw this.unauthorized(queue, "listen on", ex);
      throw ex;
    } finally {
      await probe.close().catch(() => {});
    }
  }

  /** Checks that the reply queue exists and requires sessions, on the data plane (Listen is enough): a session is opened on a random id. A queue without sessions refuses it, so a misconfigured queue fails startup instead of timing out every request. */
  private async verifyReplyQueue(queue: string): Promise<void> {
    const missing = (what: string) => `The Service Bus reply queue '${queue}' ${what}. Create it with requiresSession: true, or set provisioningMode to create-if-missing.`;
    try {
      const probe = await this.client!.acceptSession(queue, randomUUID().replaceAll("-", ""), { receiveMode: "receiveAndDelete", maxAutoLockRenewalDurationInMs: 0 });
      await probe.close().catch(() => {});
    } catch (ex) {
      if (isNotFound(ex)) throw new TransportResourceMissingError(queue, missing("does not exist"), { cause: ex });
      if (isDenied(ex)) throw this.unauthorized(queue, "listen on", ex);
      if (codeOf(ex) === "SessionCannotBeLocked") return;   // a session of that id is open: the queue has sessions
      if (/session/i.test((ex as Error).message ?? "") && !this.isUnreachable(ex)) throw new TransportResourceMissingError(queue, missing(`could not be opened as a session queue (${(ex as Error).message})`), { cause: ex });
      throw ex;
    }
  }

  // -- notifications (docs/contract-notifications-cloud-design.md) ----------------------------------------
  /** Run `callback` when notifications may have been missed: after the listener starts and after a receive problem (at most once a minute). */
  onReconnect(callback: () => Promise<void>): void {
    if (!this.reconnectCallbacks.includes(callback)) this.reconnectCallbacks.push(callback);
  }

  private scheduleResync(recovered = false): void {
    if (!this.reconnectCallbacks.length || this.notifyStop.signal.aborted || this.resyncTask) return;
    if (!recovered && this.lastResync && Date.now() - this.lastResync < NOTIFICATION_MIN_RESYNC_INTERVAL_MS) return;   // a recovery always reconciles
    const task = this.resync(this.notifyStop.signal).finally(() => { if (this.resyncTask === task) this.resyncTask = undefined; });
    this.resyncTask = task;
  }

  private async resync(signal: AbortSignal): Promise<void> {
    await abortableSleep(NOTIFICATION_RESYNC_DELAY_MS, signal);
    if (signal.aborted) return;
    this.lastResync = Date.now();
    for (const callback of [...this.reconnectCallbacks]) {
      try { await callback(); } catch (ex) { this.log.error(`Reconciling contracts after a notification listener problem failed: ${(ex as Error).message}`); }
    }
  }

  /** Listens for the registry's contract-published notifications on this process's own subscription of the topic `polytransit.contracts`. Best effort: received and deleted, never retried. */
  async startNotifications(onNotification: (body: Buffer) => Promise<void>): Promise<void> {
    if (!this.client || !this.started) throw new StartupError("The Azure Service Bus transport has not been started.");
    await this.stopNotifications();   // a second start replaces the first
    this.notifyStop = new AbortController();
    this.lastResync = 0;
    let subscription: string;
    try {
      subscription = await this.openNotificationSubscription();
    } catch (ex) {
      await this.stopNotifications();
      if (ex instanceof TransportResourceMissingError || ex instanceof StartupError) throw ex;
      if (this.isUnreachable(ex)) throw new StartupError(`Azure Service Bus unavailable: ${(ex as Error).message}`, true, { cause: ex });
      throw ex;
    }
    this.notifyTask = this.notificationLoop(subscription, onNotification, this.notifyStop.signal);
    this.log.info(`Listening for contract notifications on ${NOTIFICATION_TOPIC}/${subscription}`);
    this.scheduleResync();   // anything announced while no listener existed is repaired by reconciling now
  }

  /** Creates (or takes the configured) subscription and proves it can be read, so a missing entity or right fails startup naming it. */
  private async openNotificationSubscription(): Promise<string> {
    const o = this.o, topic = NOTIFICATION_TOPIC;
    let subscription: string;
    if (o.notificationSubscription) subscription = o.notificationSubscription;
    else {
      if (o.provisioningMode !== TransportProvisioningMode.CreateIfMissing || !this.admin)
        throw new TransportResourceMissingError(topic, `Contract notifications on Azure Service Bus need a subscription of their own per process: use provisioningMode create-if-missing with the management API (Manage on the topic '${topic}'), or name an existing subscription in notificationSubscription (created by your infrastructure code).`);
      subscription = `ntf-${randomUUID().replaceAll("-", "")}`;
      try {
        await this.admin.createSubscription(topic, subscription, {
          autoDeleteOnIdle: "PT1H", defaultMessageTimeToLive: "PT10M", lockDuration: "PT30S", maxDeliveryCount: 3, deadLetteringOnMessageExpiration: false, userMetadata: this.applicationName,
        });
      } catch (ex) {
        if (isNotFound(ex)) throw new TransportResourceMissingError(topic, `The Service Bus topic '${topic}' does not exist; create it in your infrastructure code (the registry announces on it, applications listen on it).`, { cause: ex });
        if (isDenied(ex)) throw new TransportResourceMissingError(topic, `Not authorized to create a notification subscription on '${topic}': the identity needs Manage on that topic (or name an existing subscription in notificationSubscription).`, { cause: ex });
        throw ex;
      }
      this.notifySubscription = subscription;
    }
    const probe = this.client!.createReceiver(topic, subscription);
    try {
      await probe.peekMessages(1);
    } catch (ex) {
      await this.deleteNotificationSubscription();
      const entity = `${topic}/${subscription}`;
      if (isNotFound(ex)) throw new TransportResourceMissingError(entity, `The Service Bus subscription '${subscription}' on topic '${topic}' does not exist.`, { cause: ex });
      if (isDenied(ex)) throw new TransportResourceMissingError(entity, `Not authorized to listen on subscription '${subscription}' of topic '${topic}': the identity needs Listen (Azure Service Bus Data Receiver).`, { cause: ex });
      if (["ServiceCommunicationProblem", "ServerBusy", "ServiceUnavailable"].includes(codeOf(ex) ?? "") || this.isUnreachable(ex) && codeOf(ex) !== "ServiceTimeout" && !(ex as Error).name.includes("Timeout"))
        throw new StartupError(`Azure Service Bus unavailable: ${(ex as Error).message}`, true, { cause: ex });
      // The emulator reports a missing subscription as a timeout, so a timeout is reported as missing or unreachable; the operator must know which entity.
      throw new TransportResourceMissingError(entity, `Could not read the notification subscription '${subscription}' on topic '${topic}' (${(ex as Error).message}). It may not exist, the identity may lack Listen, or the namespace may be unreachable.`, { cause: ex });
    } finally {
      await probe.close().catch(() => {});
    }
    return subscription;
  }

  private async deleteNotificationSubscription(): Promise<void> {
    const created = this.notifySubscription;
    this.notifySubscription = undefined;
    if (created === undefined || !this.admin) return;
    try { await this.admin.deleteSubscription(NOTIFICATION_TOPIC, created); }
    catch (ex) { this.log.warn(`Could not delete the notification subscription ${created} (the broker removes it after an hour idle): ${(ex as Error).message}`); }
  }

  private async stopNotifications(): Promise<void> {
    this.notifyStop.abort();
    const tasks = [this.notifyTask, this.resyncTask].filter((t): t is Promise<void> => t !== undefined);
    this.notifyTask = this.resyncTask = undefined;
    const receiver = this.notifyReceiver;
    this.notifyReceiver = undefined;
    await receiver?.close().catch(() => {});
    if (tasks.length) {
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([Promise.allSettled(tasks), new Promise<void>((r) => { timer = setTimeout(r, this.o.notificationReceiveWaitMs + 5_000); })]);
      clearTimeout(timer);
    }
    await this.deleteNotificationSubscription();
  }

  /** Receives announcements until stopped. A broken receiver is reopened after a growing pause; a subscription the broker removed (idle for an hour) is created again, or the process would stay deaf. */
  private async notificationLoop(first: string, onNotification: (body: Buffer) => Promise<void>, signal: AbortSignal): Promise<void> {
    let subscription = first, failures = 0;
    while (!signal.aborted) {
      const client = this.client;
      if (!client) return;
      let receiver: ServiceBusReceiver | undefined;
      try {
        receiver = client.createReceiver(NOTIFICATION_TOPIC, subscription, { receiveMode: "receiveAndDelete" });
        this.notifyReceiver = receiver;
        while (!signal.aborted) {
          const batch = await receiver.receiveMessages(10, { maxWaitTimeInMs: this.o.notificationReceiveWaitMs, abortSignal: signal });
          if (failures) { failures = 0; this.scheduleResync(true); }   // the receive works again: repair what the outage swallowed
          for (const message of batch) {
            try { await onNotification(bodyOf(message)); }
            catch (ex) { this.log.warn(`A contract notification could not be processed: ${(ex as Error).message}`); }
          }
        }
      } catch (ex) {
        if (signal.aborted) return;
        failures++;
        this.log.warn(`Contract notification listener problem on ${NOTIFICATION_TOPIC}/${subscription}: ${(ex as Error).message}`);
        this.scheduleResync();
        if (isNotFound(ex) && !this.o.notificationSubscription) {
          this.notifySubscription = undefined;   // already gone: nothing to delete
          try {
            subscription = await this.openNotificationSubscription();
            if (signal.aborted) { await this.deleteNotificationSubscription(); return; }   // stopped while it was being created: nobody else would delete it
            this.log.warn(`The notification subscription disappeared; listening on the new one ${subscription}`);
            failures = 0;
            continue;
          } catch (again) {
            if (signal.aborted) return;
            this.log.error(`Could not recreate the notification subscription: ${(again as Error).message}`);
          }
        }
        await abortableSleep(Math.min(60, 2 * 2 ** Math.min(failures, 5)) * 1000, signal);
      } finally {
        if (this.notifyReceiver === receiver) this.notifyReceiver = undefined;
        await receiver?.close().catch(() => {});
      }
    }
  }

  // -- request / response (docs/request-response-cloud-design.md) -----------------------------------------
  get replyAddress(): string | undefined {
    return this.replySession === undefined ? undefined : topology.replyQueueName(this.applicationName, this.replySession);
  }

  validateReplyOwner(applicationName: string): void {
    replyQueueFor(applicationName);
  }

  isValidReplyAddress(address: unknown): address is string {
    return topology.validReplyAddress(address);
  }

  /** Opens this process's session (new at every start) on the application's reply queue; the reply address is `<application>._reply.<session>`. */
  async startReplyConsumer(onReply: (message: InboundTransportMessage) => void): Promise<void> {
    if (!this.client || !this.started) throw new StartupError("The Azure Service Bus transport has not been started.");
    const queue = replyQueueFor(this.applicationName);
    try {
      await this.ensureQueue(queue, true);
    } catch (ex) {
      if (ex instanceof TransportResourceMissingError || ex instanceof RangeError) throw ex;
      throw new StartupError(`Azure Service Bus unavailable: ${(ex as Error).message}`, this.isUnreachable(ex), { cause: ex });
    }
    await this.closeReply();   // a second start replaces the first, it never leaks it
    this.replyStop = false;
    this.replySession = randomUUID().replaceAll("-", "");
    try {
      await this.openReplyReceiver(queue, this.replySession, onReply);
    } catch (ex) {
      this.replySession = undefined;
      throw new StartupError(`Azure Service Bus unavailable: ${(ex as Error).message}`, this.isUnreachable(ex), { cause: ex });
    }
    this.log.info(`Reply queue ${queue} session ${this.replyAddress} ready`);
  }

  /** A reply is never retried (a lost reply is a timeout), so replies are received and deleted; a session that is lost is opened again. */
  private async openReplyReceiver(queue: string, session: string, onReply: (message: InboundTransportMessage) => void): Promise<void> {
    const receiver = await this.client!.acceptSession(queue, session, { receiveMode: "receiveAndDelete", maxAutoLockRenewalDurationInMs: 0 });
    if (this.replyStop) { await receiver.close().catch(() => {}); return; }   // stopped while the session was being accepted
    this.replyReceiver = receiver;
    this.replySubscription = receiver.subscribe({
      processMessage: async (message) => {
        try { onReply({ body: bodyOf(message), headers: headersOf(message.applicationProperties), messageId: message.messageId === undefined ? undefined : String(message.messageId) }); }
        catch (ex) { this.log.warn(`Could not process a reply from ${queue}: ${(ex as Error).message}`); }
      },
      processError: async (args: ProcessErrorArgs) => {
        if (this.replyStop) return;
        this.log.warn(`Service Bus error on reply queue ${queue} (${args.errorSource}): ${args.error.message}`);
        if (codeOf(args.error) === "SessionLockLost" || codeOf(args.error) === "SessionCannotBeLocked") this.scheduleReplyReopen(queue, session, onReply);
      },
    }, { autoCompleteMessages: false });
  }

  private scheduleReplyReopen(queue: string, session: string, onReply: (message: InboundTransportMessage) => void): void {
    if (this.replyReopen || this.replyStop) return;
    this.replyReopen = setTimeout(async () => {
      this.replyReopen = undefined;
      if (this.replyStop || !this.client) return;
      await this.replySubscription?.close().catch(() => {});
      await this.replyReceiver?.close().catch(() => {});
      if (this.replyStop || this.replySession !== session) return;   // stopped, or replaced by a second start, while closing
      try { await this.openReplyReceiver(queue, session, onReply); }
      catch (ex) { this.log.warn(`Could not open the reply session again: ${(ex as Error).message}`); this.scheduleReplyReopen(queue, session, onReply); }
    }, 1000);
  }

  private async closeReply(): Promise<void> {
    this.replyStop = true;
    clearTimeout(this.replyReopen);
    this.replyReopen = undefined;
    const { replySubscription, replyReceiver } = this;
    this.replySubscription = this.replyReceiver = undefined;
    this.replySession = undefined;
    await replySubscription?.close().catch(() => {});
    await replyReceiver?.close().catch(() => {});
  }

  /** Sends a reply into the caller's session. A reply to a queue that does not exist, nobody is waiting for: dropped and logged, never created here. */
  async publishReply(replyTo: string, message: OutboundTransportMessage): Promise<void> {
    if (!this.client || !this.started) throw new TransportUnavailableError("Cannot reply: the transport is not started (or was stopped).");
    const { queue, sessionId } = replyTargetFor(replyTo);
    // A live caller receives a reply in milliseconds; the TTL only bounds one to a caller that is gone. A response carries no x-expires-at today, so one minute applies;
    // when present it bounds the reply (1 second to 1 hour).
    const at = Date.parse(message.headers[H.expiresAt] ?? "");
    const ttl = Math.min(3_600_000, Math.max(1000, Number.isNaN(at) ? REPLY_TTL_MS : at - Date.now()));
    const sb: ServiceBusMessage = {
      body: message.body, contentType: "application/json", messageId: message.headers[H.messageId], correlationId: message.headers[H.correlationId],
      applicationProperties: { ...message.headers }, sessionId, timeToLive: ttl,
    };
    try {
      await this.sender(queue, true).sendMessages(sb);
      this.sendProblem = 0;
    } catch (ex) {
      if (isNotFound(ex)) {
        await this.dropSender(queue, true);
        this.log.warn(`Dropped a reply to ${replyTo}: the reply queue ${queue} does not exist`);   // nobody is waiting; as on RabbitMQ, not an error
        return;
      }
      if (isDenied(ex)) throw new PublishRejectedError(`Not authorized to send to '${queue}': ${(ex as Error).message}`, { cause: ex });
      const code = codeOf(ex);
      if (code === "MessageSizeExceeded" || code === "MessagingEntityDisabled") throw new PublishRejectedError(`Service Bus refused the reply for '${queue}': ${(ex as Error).message}`, { cause: ex });
      if (code === "ServerBusy" || code === "QuotaExceeded" || isCredentialFailure(ex)) throw new TransportUnavailableError(`Service Bus did not accept the reply for '${queue}' (${(ex as Error).message}); try again later.`, { cause: ex });
      this.sendProblem = Date.now();
      throw new PublishOutcomeUnknownError(`Service Bus did not confirm the reply for '${queue}' (${(ex as Error).message}).`, { cause: ex });
    }
  }

  // -- publishing -----------------------------------------------------------------------------------------
  private sender(entity: string, queue = false): ServiceBusSender {
    const key = (queue ? "q:" : "t:") + entity;
    let s = this.senders.get(key);
    if (!s) this.senders.set(key, (s = this.client!.createSender(entity)));
    return s;
  }

  private async dropSender(entity: string, queue = false): Promise<void> {
    const key = (queue ? "q:" : "t:") + entity;
    const s = this.senders.get(key);
    this.senders.delete(key);
    await s?.close().catch(() => {});
  }

  async publish(message: OutboundTransportMessage, options?: PublishOptions): Promise<void> {
    try {
      await this.publishCore(message, options);
    } catch (ex) {
      try {
        const outcome = classifyPublishOutcome(ex);
        this.stats.publishFailed[outcome] = (this.stats.publishFailed[outcome] ?? 0) + 1;
      } catch { /* not a publish outcome (an abort, a bug): nothing to count */ }
      throw ex;
    }
  }

  private async publishCore(message: OutboundTransportMessage, options?: PublishOptions): Promise<void> {
    if (!this.client || !this.started) throw new TransportUnavailableError("Cannot publish: the transport is not started (or was stopped).");
    options?.signal?.throwIfAborted();
    const endpoint = message.endpoint, isCommand = endpoint !== undefined;
    let topic: string;
    try {
      topic = isCommand ? commandQueueFor(endpoint, message.contract.name) : topicFor(message.contract.name);
    } catch (ex) {   // it can never be sent: refused at once, not retried as if a resource were missing
      throw new PublishRejectedError((ex as Error).message);
    }
    const headers = { ...message.headers };
    const sb: ServiceBusMessage = {
      body: message.body, contentType: "application/json", messageId: message.headers[H.messageId], correlationId: headers[H.correlationId], applicationProperties: headers,
      ...(message.ttlMs ? { timeToLive: message.ttlMs } : {}),   // persistent=false has no Service Bus meaning: always durable
    };
    try {
      await this.sender(topic, isCommand).sendMessages(sb, { abortSignal: options?.signal });
      this.sendProblem = 0;
      this.stats.published++;
    } catch (ex) {
      if (options?.signal?.aborted) throw options.signal.reason ?? ex;   // an abort is not a neutral outcome
      const code = codeOf(ex);
      if (isNotFound(ex)) {
        await this.dropSender(topic, isCommand);   // so a queue or topic created later is found
        // A command to a queue that does not exist: reported, never dropped, never sent as an event, and never created (a typo is an error).
        if (isCommand) throw new EndpointNotFoundError(endpoint, `Service Bus has no queue '${topic}': the endpoint '${endpoint}' does not exist for this contract (no worker of it has provisioned it), so the command was not sent.`, { cause: ex });
        throw new TransportResourceMissingError(topic, `The Service Bus topic '${topic}' does not exist. Create it, or set provisioningMode to create-if-missing.`, { cause: ex });
      }
      if (isCredentialFailure(ex)) throw new TransportUnavailableError(`Could not get a token to send to '${topic}' (${(ex as Error).message}); try again later.`, { cause: ex });
      if (isDenied(ex)) throw new PublishRejectedError(`Not authorized to send to '${topic}': ${(ex as Error).message}`, { cause: ex });
      if (code === "MessageSizeExceeded" || code === "MessagingEntityDisabled") throw new PublishRejectedError(`Service Bus refused the message for '${topic}': ${(ex as Error).message}`, { cause: ex });
      if (code === "ServerBusy" || code === "QuotaExceeded") throw new TransportUnavailableError(`Service Bus did not accept the message for '${topic}' (${(ex as Error).message}); try again later.`, { cause: ex });
      this.sendProblem = Date.now();   // a timeout or a communication problem: the message may or may not have been accepted
      throw new PublishOutcomeUnknownError(`Service Bus did not confirm the message for '${topic}' (${(ex as Error).message}). It may or may not have been accepted.`, { cause: ex });
    }
  }

  // -- consuming ------------------------------------------------------------------------------------------
  /** The consumer's identity (what the inbox keys on), the same as every SDK: `<application>.<contract>` for an event, `<application>.<contract>._command` for a command. */
  consumerName(contract: ContractIdentity, command: boolean): string {
    return command ? `${this.applicationName}.${contract.name}${COMMAND_QUEUE_SUFFIX}` : `${this.applicationName}.${contract.name}`;
  }

  async startConsuming(endpoints: ConsumerEndpoint[], settings: ConsumeSettings): Promise<void> {
    if (!this.client || !this.started) throw new StartupError("The Azure Service Bus transport has not been started.");
    this.retry = settings.retry;
    this.shutdownTimeoutMs = settings.shutdownTimeoutMs;
    // A command-only application needs no subscription name.
    const subscription = endpoints.some((e) => !e.command) ? subscriptionFor(this.applicationName) : undefined;
    const entities = endpoints.map((e) => ({ endpoint: e, topic: e.command ? commandQueueFor(this.applicationName, e.contract.name) : topicFor(e.contract.name), sub: e.command ? undefined : subscription }));
    try {
      // Phase 1 verifies or creates every queue and subscription, so a missing one fails startup before any handler runs; phase 2 starts receiving.
      for (const { topic, sub } of entities) {
        if (sub === undefined) await this.ensureQueue(topic);
        else await this.ensureSubscription(topic, sub);
      }
    } catch (ex) {
      if (ex instanceof TransportResourceMissingError || ex instanceof RangeError) throw ex;
      throw new StartupError(`Azure Service Bus unavailable: ${(ex as Error).message}`, this.isUnreachable(ex), { cause: ex });
    }
    try {
      for (const { endpoint, topic, sub } of entities) {
        const receiverOptions = { receiveMode: "peekLock" as const, maxAutoLockRenewalDurationInMs: this.o.maxAutoLockRenewalMs, skipParsingBodyAsJson: true };
        const receiver = sub === undefined ? this.client.createReceiver(topic, receiverOptions) : this.client.createReceiver(topic, sub, receiverOptions);
        const handle = receiver.subscribe({
          processMessage: (message) => this.track(this.onMessage(receiver, message, endpoint, topic, sub)),
          processError: async (args: ProcessErrorArgs) => this.onError(args, topic, sub),
        }, { autoCompleteMessages: false, maxConcurrentCalls: this.o.maxConcurrentCalls });
        this.receivers.push({ receiver, subscription: handle });
        this.log.info(`${sub === undefined ? "Command consumer" : "Consumer"} started on ${label(topic, sub)} for contract ${endpoint.contract}`);
      }
    } catch (ex) {
      await this.closeReceivers();   // never leave the receivers of a failed start delivering to handlers
      throw new StartupError(`Azure Service Bus unavailable: ${(ex as Error).message}`, this.isUnreachable(ex), { cause: ex });
    }
  }

  private track(work: Promise<void>): Promise<void> {
    const tracked = work.finally(() => this.inflight.delete(tracked));
    this.inflight.add(tracked);
    return tracked;
  }

  private async onError(args: ProcessErrorArgs, topic: string, subscription: string | undefined): Promise<void> {
    if (this.stopping) return;
    this.receiveProblem = Date.now();
    const lbl = label(topic, subscription);
    if (isNotFound(args.error) || isDenied(args.error)) {
      this.receiverFailed = true;   // a deleted subscription or a lost role does not heal by itself: stay unhealthy
      this.log.error(`Cannot receive from ${lbl}: ${args.error.message}`);
    } else this.log.warn(`Service Bus receive error on ${lbl} (${args.errorSource}): ${args.error.message}`);
  }

  /** Stops taking deliveries, lets in-flight handlers finish within the shutdown timeout, then abandons the rest (their messages are delivered again). */
  async stopConsuming(): Promise<void> {
    this.stopping = true;
    await Promise.all(this.receivers.map((r) => r.subscription.close().catch(() => {})));   // stops new deliveries; the links stay open so running handlers can still settle
    if (this.inflight.size) {
      const drained = Promise.allSettled([...this.inflight]);
      let timer: NodeJS.Timeout | undefined;
      const timedOut = await Promise.race([drained.then(() => false), new Promise<boolean>((r) => { timer = setTimeout(() => r(true), this.shutdownTimeoutMs); })]);
      clearTimeout(timer);
      if (timedOut) this.log.warn(`Shutdown timeout: ${this.inflight.size} handler(s) still running; their messages will be delivered again`);
    }
    await this.closeReceivers();
  }

  private async closeReceivers(): Promise<void> {
    const receivers = this.receivers;
    this.receivers = [];
    await Promise.all(receivers.map(async (r) => { await r.subscription.close().catch(() => {}); await r.receiver.close().catch(() => {}); }));
  }

  private async onMessage(receiver: ServiceBusReceiver, message: ServiceBusReceivedMessage, endpoint: ConsumerEndpoint, topic: string, subscription: string | undefined): Promise<void> {
    this.receiveProblem = 0;
    const headers = headersOf(message.applicationProperties);
    const lbl = label(topic, subscription);
    try {
      // A redelivery copy addressed to another application (the subscription rule normally keeps these out): not ours, drop our copy.
      const target = headers[TARGET_APPLICATION_PROPERTY];
      delete headers[TARGET_APPLICATION_PROPERTY];   // routing only: never shown to the handler
      if (subscription !== undefined && target !== undefined && target !== this.applicationName) {   // a command queue belongs to one endpoint already
        await receiver.completeMessage(message);
        return;
      }
      const inbound: InboundTransportMessage = { body: bodyOf(message), headers, messageId: headers[H.messageId] ?? (message.messageId === undefined ? undefined : String(message.messageId)) };
      const result = await endpoint.handler.handle(inbound);
      await this.settle(receiver, message, headers, result, topic, subscription !== undefined, lbl);
      this.stats.settled[result.disposition] = (this.stats.settled[result.disposition] ?? 0) + 1;   // only a settlement the broker accepted
      if (["invalid", "fault", "discard"].includes(result.disposition) && endpoint.handler.notifyFailure) {
        try { await endpoint.handler.notifyFailure(inbound, result); } catch (ex) { this.log.warn(`Could not notify the handler of a failed delivery: ${(ex as Error).message}`); }
      }
    } catch (ex) {
      // Includes a lost lock or connection mid-flight: the broker delivers it again. Pause so a broken dependency cannot cause a hot redelivery loop.
      if (codeOf(ex) === "MessageLockLost") {
        this.stats.lockLost++;
        this.log.warn(`The lock on a message from ${lbl} was lost; it will be delivered again`);
      } else this.log.error(`Failed to complete a delivery from ${lbl}; it will be delivered again: ${(ex as Error).message}`);
      await receiver.abandonMessage(message).then(() => { this.stats.abandoned++; }, () => this.log.warn("Could not abandon a delivery (its lock is probably lost); the broker delivers it again"));
      if (!this.stopping) await sleep(1000);   // after the abandon, so a shutdown has already given the message back
    }
  }

  private async settle(receiver: ServiceBusReceiver, message: ServiceBusReceivedMessage, headers: Record<string, string>, result: InboundResult, topic: string, isEvent: boolean, lbl: string): Promise<void> {
    const retry = this.retry!;
    switch (result.disposition) {
      case "ack":
      case "discard":
        await receiver.completeMessage(message);
        return;
      case "retry": {
        // Wait in the broker, not here: a copy addressed to this application's subscription is scheduled for the delay, then the original is completed.
        const failed = readRetryCount(headers) + 1;
        await this.redeliver(topic, isEvent, message, headers, { [H.retryCount]: String(failed), [H.retryReason]: result.reason ?? "consumer failed", [H.retryTimestamp]: new Date().toISOString() }, retry.delayMs(failed));
        await receiver.completeMessage(message);
        return;
      }
      case "defer": {
        const delay = retry.delayMs(Math.max(1, readRetryCount(headers)));
        await this.redeliver(topic, isEvent, message, headers, { [H.retryReason]: result.reason ?? "deferred" }, delay > 0 ? delay : 1000);
        await receiver.completeMessage(message);
        return;
      }
      case "invalid": {
        const errors = JSON.stringify(result.errors.map((e) => ({ path: e.path, message: e.message })));
        const stamp = { [H.invalidErrors]: errors, [H.invalidTimestamp]: new Date().toISOString(), [H.invalidConsumer]: this.applicationName };
        await receiver.deadLetterMessage(message, { deadLetterReason: "invalid", deadLetterErrorDescription: describe(result.reason ?? "invalid message", stamp), ...stamp });
        this.log.warn(`Invalid message dead-lettered on ${lbl}: ${result.reason}`);
        return;
      }
      case "fault": {
        const stamp = { [H.errorTimestamp]: new Date().toISOString(), [H.errorConsumer]: this.applicationName };
        await receiver.deadLetterMessage(message, { deadLetterReason: "fault", deadLetterErrorDescription: describe(result.reason ?? "consumer failed", stamp), ...stamp });
        this.log.error(`Message dead-lettered on ${lbl} after repeated consumer failures: ${result.reason}`);
        return;
      }
    }
  }

  /** A copy of the delivery, addressed to this application's subscription only (a command goes back onto its queue), becoming visible after `delayMs`. */
  private async redeliver(topic: string, isEvent: boolean, original: ServiceBusReceivedMessage, headers: Record<string, string>, extra: Record<string, string>, delayMs: number): Promise<void> {
    // A fresh broker message id: a topic with duplicate detection would drop a copy that reused the original's. The PolyTransit id stays in x-message-id.
    const copy: ServiceBusMessage = {
      body: bodyOf(original), contentType: original.contentType, messageId: crypto.randomUUID().replaceAll("-", ""), correlationId: original.correlationId,
      applicationProperties: { ...headers, ...extra, ...(isEvent ? { [TARGET_APPLICATION_PROPERTY]: this.applicationName } : {}) },
      // The copy expires when the original would have, not later. A message sent without a TTL must not be given one: a real namespace has been seen to report an expiry equal
      // to the enqueue time for it (see the Go adapter, PT-957), which would make the copy expire at once.
      ...(original.expiresAtUtc && original.enqueuedTimeUtc && original.expiresAtUtc.getTime() > original.enqueuedTimeUtc.getTime() ? { timeToLive: Math.max(1, original.expiresAtUtc.getTime() - Date.now()) } : {}),
    };
    const sender = this.sender(topic, !isEvent);
    if (delayMs <= 0) await sender.sendMessages(copy);
    else await sender.scheduleMessages(copy, new Date(Date.now() + delayMs));
  }
}


export { AzureFailedMessageAdmin, type DeadLetterSource, type InspectOptions, type ReplayOptions, type ReplayReport } from "./azure-servicebus-admin.js";
