import type { ContractIdentity } from "./contracts.js";
import {
  EndpointNotFoundError, PolyTransitError, PublishOutcomeUnknownError, PublishRejectedError, TransportUnavailableError, UnroutableMessageError,
} from "./errors.js";
import type { InboundResult } from "./pipeline.js";
import type { RetrySchedule } from "./retry.js";

/**
 * The provider-neutral transport contract (docs/transports.md, ADR 015). `Messaging` owns validation, the canonical envelope, retry
 * policy, the inbox and handler dispatch; a transport owns the connection, topology, publishing, consuming, settlement, reply queues
 * and notifications. A transport implements `MessageTransport` plus the optional interfaces for what it can do and declares them in
 * `capabilities`.
 */
export const TransportCapabilities = {
  None: 0,
  Events: 1 << 0,                       // publish / subscribe events
  Consuming: 1 << 1,                    // consume events
  Commands: 1 << 2,                     // point-to-point commands to a named endpoint
  RequestReply: 1 << 3,                 // request / response
  EventRouteProvisioning: 1 << 4,       // can create an event's route on demand
  UnroutableDetection: 1 << 5,          // reports an event nobody receives
  CreatesResources: 1 << 6,             // creates queues / topics / subscriptions
  PreprovisionedResources: 1 << 7,      // can run against resources an administrator created
  DelayedDelivery: 1 << 8,              // native scheduled delivery (not used for retry delays)
  Notifications: 1 << 9,                // registry contract notifications
  FailedMessageInspect: 1 << 10,        // list failed messages as normalized records without removing them (docs/failed-messages-design.md)
  FailedMessageCount: 1 << 11,          // count failed messages per entity
  FailedMessageReplay: 1 << 12,         // re-enqueue failed messages to their source and settle the originals after the copy is accepted
} as const;
export type TransportCapability = (typeof TransportCapabilities)[Exclude<keyof typeof TransportCapabilities, "None">];

const CAPABILITY_NAMES = Object.fromEntries(Object.entries(TransportCapabilities).map(([k, v]) => [v, k])) as Record<number, string>;

/** Raised when a feature needs a capability the configured transport does not declare. Thrown when declared, not at publish time. */
export class UnsupportedTransportCapabilityError extends PolyTransitError {
  constructor(readonly provider: string, readonly capability: TransportCapability, detail = "") {
    super(`The '${provider}' transport does not support ${CAPABILITY_NAMES[capability] ?? capability}.${detail ? ` ${detail}` : ""}`);
    this.name = "UnsupportedTransportCapabilityError";
  }
}

/** What a pre-provisioned-capable adapter does about topology it needs: create what is missing, or only verify and fail at startup naming what is missing (the default). */
export const TransportProvisioningMode = { VerifyExisting: "verify-existing", CreateIfMissing: "create-if-missing" } as const;
export type TransportProvisioningMode = (typeof TransportProvisioningMode)[keyof typeof TransportProvisioningMode];

/** A resource a pre-provisioned adapter needs does not exist (nothing is created in verify-only mode), or the identity may not see it. A publish that raises it was not sent. */
export class TransportResourceMissingError extends PolyTransitError {
  constructor(readonly resource: string, message = "", options?: ErrorOptions) {
    super(message || `The resource '${resource}' does not exist.`, options);
  }
}

/** The neutral meaning of a publish result, the same for every provider. */
export type PublishOutcome = "accepted" | "not-sent" | "rejected" | "unroutable" | "unknown";

/** Map what `MessageTransport.publish` threw (or `undefined` for a normal return) onto the neutral outcome. Other errors are bugs and rethrown. */
export function classifyPublishOutcome(error?: unknown): PublishOutcome {
  if (error === undefined || error === null) return "accepted";
  if (error instanceof PublishOutcomeUnknownError) return "unknown";   // a TransportUnavailableError subclass: test it first
  if (error instanceof UnroutableMessageError || error instanceof EndpointNotFoundError) return "unroutable";
  if (error instanceof PublishRejectedError) return "rejected";
  if (error instanceof TransportUnavailableError || error instanceof TransportResourceMissingError) return "not-sent";
  throw error;
}

/** A prepared message: the canonical envelope bytes and its headers. The transport never rewrites either. */
export interface OutboundTransportMessage {
  contract: ContractIdentity;
  body: Buffer;
  headers: Record<string, string>;
  /** Set for a command (the receiving application's name); events leave it undefined. */
  endpoint?: string;
  /** How long the broker may keep it (requests). */
  ttlMs?: number;
  /** False for replies, which are worthless once their caller is gone. Default true. */
  persistent?: boolean;
}

export interface PublishOptions {
  /** Abort a publish. The adapter rejects with `signal.reason` unchanged (not a neutral outcome); after the message is on the wire it may still have been accepted. */
  signal?: AbortSignal;
}

/** What the transport hands the core: the body and the headers as text. Settling is the transport's business (it holds the delivery). */
export interface InboundTransportMessage {
  body: Buffer;
  headers: Record<string, string>;
  messageId?: string;
}

/** The core's side of a delivery: decide what happened to it. The transport settles according to the returned disposition. */
export interface InboundHandler {
  handle(message: InboundTransportMessage): Promise<InboundResult>;
  /** Told after a delivery was settled as invalid, faulted or discarded (used to answer a failed request). */
  notifyFailure?(message: InboundTransportMessage, result: InboundResult): Promise<void>;
}

export interface ConsumerEndpoint {
  contract: ContractIdentity;
  handler: InboundHandler;
  /** True for a command handler (point-to-point), false for an event consumer. */
  command: boolean;
}

/** How consuming behaves, independent of the broker: the retry policy and the bounded shutdown. */
export interface ConsumeSettings {
  retry: RetrySchedule;
  shutdownTimeoutMs: number;
}

/** Lifecycle and publishing every adapter has. */
export interface MessageTransport {
  /** The adapter's name, for diagnostics and the unsupported-capability error ("rabbitmq", ...). */
  readonly provider: string;
  /** Optional: the broker entity an event of this contract is published to (a topic), for a span's `messaging.destination.name`; without it the RabbitMQ name is reported. */
  eventDestination?(contractName: string): string;
  /** Optional: the queue a command for `endpoint` is sent to. */
  commandDestination?(endpoint: string, contractName: string): string;
  readonly capabilities: number;
  /** Whether the connection is usable right now (false before start, while recovering, after an unrecoverable topology problem). */
  readonly isReady: boolean;
  /** Called before `start` for each event contract this application publishes. */
  declarePublisher(contract: ContractIdentity): void;
  /** Connect and prepare publishing. Throws `StartupError` (`transient` says whether the startup retry window applies). */
  start(): Promise<void>;
  /** Release everything. Idempotent. */
  stop(): Promise<void>;
  /**
   * Send the message and resolve once the broker took responsibility for it. Rejects with the neutral outcomes (see
   * `classifyPublishOutcome`): `TransportUnavailableError` (not sent), `PublishRejectedError`, `UnroutableMessageError` /
   * `EndpointNotFoundError`, `PublishOutcomeUnknownError`.
   */
  publish(message: OutboundTransportMessage, options?: PublishOptions): Promise<void>;
}

export interface ConsumerTransport {
  /** The consumer's identity on this broker (a queue or subscription name). The inbox keys duplicate suppression on it. */
  consumerName(contract: ContractIdentity, command: boolean): string;
  /** Declare everything first, then start consuming. Re-applied by the adapter after a reconnect. */
  startConsuming(endpoints: ConsumerEndpoint[], settings: ConsumeSettings): Promise<void>;
  /** Stop taking deliveries; in-flight handlers finish, bounded by the shutdown timeout. */
  stopConsuming(): Promise<void>;
}

/** Creates or verifies the route of an event this application publishes, on demand and idempotently (the outbox dispatcher learns its contracts from the rows it claims). */
export interface EventRouteTransport {
  ensureEventRoute(contract: ContractIdentity): Promise<void>;
}

export interface RequestTransport {
  /** The reply address of this instance (changes when the transport reconnects); undefined until `startReplyConsumer` ran. */
  readonly replyAddress: string | undefined;
  /** Throws when `applicationName` cannot own a reply address on this broker. */
  validateReplyOwner(applicationName: string): void;
  isValidReplyAddress(address: unknown): address is string;
  startReplyConsumer(onReply: (message: InboundTransportMessage) => void): Promise<void>;
  publishReply(replyTo: string, message: OutboundTransportMessage): Promise<void>;
}

export interface NotificationTransport {
  startNotifications(onNotification: (body: Buffer) => Promise<void>): Promise<void>;
  /** Run after every reconnect (notifications may have been missed meanwhile). */
  onReconnect(callback: () => Promise<void>): void;
}

export function hasCapability(transport: MessageTransport, capability: TransportCapability): boolean {
  return (transport.capabilities & capability) !== 0;
}

/** Throw `UnsupportedTransportCapabilityError` unless the transport has `capability`. */
export function requireCapability(transport: MessageTransport, capability: TransportCapability, detail = ""): void {
  if (!hasCapability(transport, capability)) throw new UnsupportedTransportCapabilityError(transport.provider, capability, detail);
}

export const isConsumerTransport = (t: MessageTransport): t is MessageTransport & ConsumerTransport => typeof (t as Partial<ConsumerTransport>).startConsuming === "function";
export const isEventRouteTransport = (t: MessageTransport): t is MessageTransport & EventRouteTransport => typeof (t as Partial<EventRouteTransport>).ensureEventRoute === "function";
export const isRequestTransport = (t: MessageTransport): t is MessageTransport & RequestTransport => typeof (t as Partial<RequestTransport>).startReplyConsumer === "function";
export const isNotificationTransport = (t: MessageTransport): t is MessageTransport & NotificationTransport => typeof (t as Partial<NotificationTransport>).startNotifications === "function";

/** The message id of a prepared message (its `x-message-id` header). */
export function transportMessageId(message: OutboundTransportMessage): string {
  return message.headers["x-message-id"] as string;
}
