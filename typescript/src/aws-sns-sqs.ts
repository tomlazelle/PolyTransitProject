/**
 * The AWS SNS/SQS Standard transport adapter for events (PT-943, docs/aws-sns-sqs-typescript.md).
 *
 * Events over SNS topics fanned out to SQS queues, with the same names and wire format as the .NET adapter (`PolyTransit.AwsSnsSqs`) and the Python adapter: one **SNS topic per event
 * contract** and one **SQS queue per consuming application and contract**, subscribed to the topic with raw message delivery. Workers of one application share its queue; two applications
 * each get their own copy. A TypeScript producer and a .NET or Python consumer (or the reverse) exchange real messages.
 *
 * The queue message body is the canonical JSON envelope; every header travels in one message attribute (`polytransit-headers`, a JSON object, because AWS allows ten attributes per
 * message). Messages a handler gave up on are moved to the queue's parking queue (`<queue>__dlq`) with a reason attribute.
 *
 * This is a separate entry point (`polytransit/aws-sns-sqs`) with `@aws-sdk/client-sns`, `@aws-sdk/client-sqs` and `@aws-sdk/client-sts` as optional peer dependencies, so importing
 * `polytransit` never loads an AWS SDK. Point-to-point commands (PT-944) go straight to one SQS queue per endpoint and contract, never through SNS. Request/response (docs/request-response-cloud-design.md) gives every process one short-lived
 * reply queue. Registry notifications (docs/contract-notifications-cloud-design.md) are heard through a
 * queue of their own per process, subscribed to the SNS topic `pt-polytransit_pcontracts`. Native scheduling is not supported here and fails deterministically (`UnsupportedTransportCapabilityError`).
 */
import {
  ChangeMessageVisibilityCommand, CreateQueueCommand, DeleteMessageCommand, DeleteQueueCommand, GetQueueAttributesCommand, GetQueueUrlCommand, ListQueuesCommand, ReceiveMessageCommand,
  SendMessageCommand, SetQueueAttributesCommand, SQSClient, type Message,
} from "@aws-sdk/client-sqs";
import { randomUUID } from "node:crypto";
import * as topology from "./topology.js";
import {
  CreateTopicCommand, GetSubscriptionAttributesCommand, GetTopicAttributesCommand, ListSubscriptionsByTopicCommand, PublishCommand, SNSClient, SubscribeCommand, UnsubscribeCommand,
} from "@aws-sdk/client-sns";
import { GetCallerIdentityCommand, STSClient } from "@aws-sdk/client-sts";
import type { ContractIdentity } from "./contracts.js";
import { H, utcNow } from "./envelope.js";
import { EndpointNotFoundError, PublishOutcomeUnknownError, PublishRejectedError, StartupError, TransportUnavailableError } from "./errors.js";
import { readRetryCount, type InboundResult } from "./pipeline.js";
import { RetrySchedule } from "./retry.js";
import {
  TransportCapabilities, TransportProvisioningMode, TransportResourceMissingError, UnsupportedTransportCapabilityError, classifyPublishOutcome,
  type ConsumeSettings, type ConsumerEndpoint, type ConsumerTransport, type EventRouteTransport, type InboundTransportMessage, type MessageTransport, type OutboundTransportMessage,
  type NotificationTransport, type PublishOptions, type RequestTransport,
} from "./transport.js";

export const PROVIDER = "aws-sns-sqs";
export const MAX_TOPIC_LENGTH = 256;
export const MAX_QUEUE_LENGTH = 80;
export const PARKING_SUFFIX = "__dlq";
export const COMMAND_SUFFIX = "__cmd";
export const SEPARATOR = "__";
export const REPLY_INFIX = "__reply__";
export const NOTIFICATION_INFIX = "__contracts__";
/** The registry announces published contracts on the SNS topic named after this contract-like name (the .NET registry and adapters use the same). */
export const NOTIFICATION_TOPIC_NAME = "polytransit.contracts";
/** Milliseconds after the listener starts, or recovers, before the resync callback runs; and the shortest gap between two resyncs caused by problems. */
export const NOTIFICATION_RESYNC_DELAY_MS = 5_000;
export const NOTIFICATION_MIN_RESYNC_INTERVAL_MS = 60_000;
/** A reply queue of a crashed process is deleted by the next start of the same application once it is this idle (a live process touches its queue more often). */
export const REPLY_QUEUE_MAX_IDLE_MS = 15 * 60_000;
export const REPLY_QUEUE_TOUCH_EVERY_MS = 5 * 60_000;
export const HEADERS_ATTRIBUTE = "polytransit-headers";
export const PARKED_REASON_ATTRIBUTE = "polytransit-parked-reason";
export const PARKED_DETAIL_ATTRIBUTE = "polytransit-parked-detail";
/** Milliseconds after a connection problem during which the transport reports itself not ready (a publish in the window is "not sent"). */
export const PROBLEM_WINDOW_MS = 10_000;

const VALID = /^[A-Za-z0-9_-]+$/;
const ESCAPES: Record<string, string> = { _: "_u", ".": "_p", "/": "_s" };
const DENIED = new Set(["AuthorizationError", "AccessDenied", "AccessDeniedException", "KMS.AccessDeniedException", "InvalidClientTokenId", "SignatureDoesNotMatch",
  "UnrecognizedClientException", "AuthorizationErrorException", "InvalidSecurity"]);
const REFUSED = new Set(["InvalidParameter", "InvalidParameterValue", "ValidationError", "ValidationException", "EndpointDisabled", "KMSDisabled", "KMSInvalidState", "KMSNotFound",
  "InvalidParameterException"]);
const THROTTLED = new Set(["Throttled", "ThrottledException", "Throttling", "ThrottlingException", "KMSThrottling", "RequestThrottled", "RequestLimitExceeded"]);
const EXPIRED = new Set(["ExpiredToken", "ExpiredTokenException", "RequestExpired", "RequestTimeout", "RequestTimeoutException"]);
const NO_QUEUE = new Set(["AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist"]);
const NO_TOPIC = new Set(["NotFound", "NotFoundException", "NotFoundError"]);

/** The injective escape of a logical name: `_` becomes `_u`, `.` becomes `_p`, `/` becomes `_s`. Two different names never collide. */
export const escape = (name: string): string => [...name].map((c) => ESCAPES[c] ?? c).join("");

export function validatePrefix(prefix: string): void {
  if (prefix && (!VALID.test(prefix) || prefix.includes(SEPARATOR))) throw new RangeError("namePrefix may contain only letters, digits, '-' and '_' (no two underscores in a row).");
}

function check(name: string, limit: number, logical: string, kind: string): string {
  if (name.length > limit || !VALID.test(name))
    throw new RangeError(`'${logical}' cannot be ${kind} name here ('${name}': letters, digits, '-' and '_' only after escaping, at most ${limit} characters). Shorten the name or the prefix.`);
  return name;
}

/** The SNS topic of an event contract: `<prefix><escaped contract>`. Throws `RangeError` for a name that can never be a topic. */
export const topicFor = (prefix: string, contractName: string): string => check(prefix + escape(contractName), MAX_TOPIC_LENGTH, contractName, "an SNS topic");

/** The SQS queue of an application for an event contract: `<prefix><app>__<contract>` (escaped). Throws `RangeError` for names that can never be a queue. */
export const queueFor = (prefix: string, applicationName: string, contractName: string): string =>
  check(prefix + escape(applicationName) + SEPARATOR + escape(contractName), MAX_QUEUE_LENGTH - PARKING_SUFFIX.length, `${applicationName} / ${contractName}`, "an SQS queue (and its parking queue)");

/** The SQS queue of the commands of a contract for an endpoint: `<prefix><endpoint>__<contract>__cmd` (the .NET name; SNS is not involved). Throws `RangeError` for names that can never be a queue. */
export const commandQueueFor = (prefix: string, endpoint: string, contractName: string): string =>
  check(prefix + escape(endpoint) + SEPARATOR + escape(contractName) + COMMAND_SUFFIX, MAX_QUEUE_LENGTH - PARKING_SUFFIX.length, `${endpoint} / ${contractName}`, "an SQS command queue (and its parking queue)");

/** The name every reply queue of `applicationName` starts with (what the start-up sweep lists). */
export const replyQueuePrefixFor = (prefix: string, applicationName: string): string => prefix + escape(applicationName) + REPLY_INFIX;

/**
 * The queue and nothing else a validated reply address names: `<application>._reply.<32 hex>` maps to `<prefix><application>__reply__<hex>`, so a hostile `x-reply-to` can name only a
 * reply queue. Throws `RangeError` for an invalid address or a name SQS cannot take.
 */
export function replyQueueFor(prefix: string, replyAddress: string): string {
  if (!topology.validReplyAddress(replyAddress)) throw new RangeError(`'${String(replyAddress)}' is not a valid reply address.`);
  const split = replyAddress.length - 33;   // '.' + 32 hex
  const application = replyAddress.slice(0, split - "._reply".length);
  return check(replyQueuePrefixFor(prefix, application) + replyAddress.slice(split + 1), MAX_QUEUE_LENGTH, application, "an SQS reply queue");
}

/** The name every contract-notification queue of `applicationName` starts with (what the start-up sweep lists). */
export const notificationQueuePrefixFor = (prefix: string, applicationName: string): string => prefix + escape(applicationName) + NOTIFICATION_INFIX;

/** The queue one running process owns to receive the registry's announcements: `<prefix><app>__contracts__<instance>`. Throws `RangeError` for names that can never be a queue. */
export const notificationQueueFor = (prefix: string, applicationName: string, instance: string): string =>
  check(notificationQueuePrefixFor(prefix, applicationName) + instance, MAX_QUEUE_LENGTH, applicationName, "an SQS contract-notification queue");

export const parkingQueueFor = (queue: string): string => queue + PARKING_SUFFIX;

export const SUBSCRIPTION_DEAD_LETTER_SUFFIX = "__sdl";
/** The queue SNS redrives to when it cannot deliver to `queue`'s subscription (`<queue>__sdl`). The .NET adapter creates it when `SubscriptionDeadLetterQueue` is on; this adapter never creates it, but the admin can read it (docs/aws-sns-sqs.md). */
export const subscriptionDeadLetterQueueFor = (queue: string): string => queue + SUBSCRIPTION_DEAD_LETTER_SUFFIX;

/** Counters the transport keeps (the .NET adapter's meter, as plain numbers): read `transport.stats`, or export them yourself. */
export interface TransportStats {
  published: number;
  /** By neutral outcome: `not-sent`, `rejected`, `unknown`. */
  publishFailed: Record<string, number>;
  /** By disposition: `ack`, `retry`, `defer`, `fault`, `invalid`, `discard`. */
  settled: Record<string, number>;
  /** Deliveries released back to the queue after a failure or a shutdown. */
  abandoned: number;
  /** Queue messages without PolyTransit headers, parked. */
  unrecognized: number;
  /** Visibility timeouts pushed forward while a handler ran. */
  visibilityExtended: number;
}

/** An AWS credential (anything the SDK accepts: `{ accessKeyId, secretAccessKey, sessionToken? }` or a provider function from `@aws-sdk/credential-providers`). */
export type AwsCredentials = { accessKeyId: string; secretAccessKey: string; sessionToken?: string } | (() => Promise<{ accessKeyId: string; secretAccessKey: string; sessionToken?: string }>);

export interface AwsSnsSqsOptions {
  region?: string;
  /** An emulator (LocalStack) endpoint; leave unset for AWS. */
  serviceUrl?: string;
  /** Explicit credentials. Unset: the usual AWS chain (environment, shared config and `AWS_PROFILE`, container or instance role). */
  credentials?: AwsCredentials;
  /** The account that owns the command queues this application sends to, when it is not the caller's (that queue's policy must allow `sqs:GetQueueUrl` and `sqs:SendMessage`). */
  commandQueueOwnerAccountId?: string;
  /** The account that owns the topics. Unset: the caller's account (STS `GetCallerIdentity`, once). */
  accountId?: string;
  /** Prefix of every topic and queue; scopes one environment and lets an IAM policy name `arn:aws:sns:*:*:pt-*`. Empty for none. Default `pt-`. */
  namePrefix?: string;
  /** `verify-existing` (default): create nothing, fail at startup naming anything missing. `create-if-missing`: create topics, queues and subscriptions (never altered afterwards). */
  provisioningMode?: TransportProvisioningMode;
  /** Check a publisher's topic exists at startup (verify-existing; needs `sns:GetTopicAttributes`). Off: the first publish reports a missing topic. Default true. */
  verifyTopics?: boolean;
  /** Messages one queue may handle at once. Default 1. */
  maxConcurrentCalls?: number;
  /** Seconds a receive call long-polls (0-20). Default 20. */
  waitTimeSeconds?: number;
  /** Seconds a received message stays invisible to other workers; on queues this transport creates it is also the queue's default. Default 60. */
  visibilityTimeoutSeconds?: number;
  /** Longest a handler's visibility is extended, in seconds (SQS has no lock renewal; it is pushed forward at half its length). A handler running longer is delivered again. Default 1800. */
  maxVisibilityExtensionSeconds?: number;
  /** Receives before SQS moves a message to the parking queue, on queues this transport creates (infrastructure failures; handler results are settled explicitly). Default 10. */
  maxReceiveCount?: number;
  /** How long SQS keeps a message, in seconds, on queues this transport creates. Default 4 days. */
  messageRetentionSeconds?: number;
  /** Milliseconds one AWS call may take; past it a publish's outcome is unknown. Default 30000. */
  operationTimeoutMs?: number;
  /** Attempts of a call inside the SDK before the failure is reported, minus one. Default 3. */
  maxRetries?: number;
  /** Registry notifications: the name of an existing queue, subscribed to the topic `pt-polytransit_pcontracts` with raw delivery, to listen on (nothing is created). Without it every process
   *  creates its own queue `<prefix><application>__contracts__<16 hex>` with its SNS subscription, deleted at stop (needs sqs:CreateQueue and sns:Subscribe). */
  notificationQueue?: string;
  logger?: { info(msg: string): void; warn(msg: string): void; error(msg: string): void };
}

const silent = { info() {}, warn() {}, error() {} };

const codeOf = (e: unknown): string => String((e as { name?: string; Code?: string } | null)?.name ?? "");
const statusOf = (e: unknown): number => Number((e as { $metadata?: { httpStatusCode?: number } } | null)?.$metadata?.httpStatusCode ?? 0);
const isAwsError = (e: unknown): boolean => typeof (e as { $metadata?: unknown } | null)?.$metadata === "object";
const isDenied = (e: unknown): boolean => isAwsError(e) && (DENIED.has(codeOf(e)) || statusOf(e) === 401 || statusOf(e) === 403);
/** SQS refuses an empty attribute and limits it: substitute a placeholder and cut. */
const detail = (text: string): string => (!text || !text.trim() ? "(no detail)" : text.length <= 1024 ? text : text.slice(0, 1023) + "…");
const sleepMs = (ms: number, signal: AbortSignal) => new Promise<void>((resolve) => {
  if (signal.aborted) return resolve();
  const done = () => { clearTimeout(t); signal.removeEventListener("abort", done); resolve(); };
  const t = setTimeout(done, ms);   // the listener goes with the timer: a long-lived signal must not collect one per sleep
  signal.addEventListener("abort", done, { once: true });
});
const stringAttribute = (value: string) => ({ DataType: "String", StringValue: value });

interface Delivery { url: string; message: Message; released: boolean }

/** Events over AWS SNS and SQS. Pass it as `new Messaging({ applicationName, transport })`; it serves one application (the queue names). */
export class AwsSnsSqsTransport implements MessageTransport, ConsumerTransport, EventRouteTransport, RequestTransport, NotificationTransport {
  readonly provider = PROVIDER;
  eventDestination(contractName: string): string { return topicFor(this.o.namePrefix, contractName); }
  commandDestination(endpoint: string, contractName: string): string { return commandQueueFor(this.o.namePrefix, endpoint, contractName); }
  readonly capabilities: number;
  readonly stats: TransportStats = { published: 0, publishFailed: {}, settled: {}, abandoned: 0, unrecognized: 0, visibilityExtended: 0 };
  private readonly o: Required<Omit<AwsSnsSqsOptions, "serviceUrl" | "credentials" | "accountId" | "commandQueueOwnerAccountId" | "notificationQueue" | "logger">> & Pick<AwsSnsSqsOptions, "serviceUrl" | "credentials" | "accountId" | "commandQueueOwnerAccountId" | "notificationQueue">;
  private readonly log: NonNullable<AwsSnsSqsOptions["logger"]>;
  private readonly publishes: ContractIdentity[] = [];
  private sns?: SNSClient;
  private sqs?: SQSClient;
  private sts?: STSClient;
  private caller?: string;
  private readonly topicArns = new Map<string, string>();
  private readonly commandUrls = new Map<string, string>();
  private workers: Promise<void>[] = [];
  private readonly inflight = new Set<Delivery>();
  private retry: RetrySchedule = new RetrySchedule(5, 0, 0, 1, false);
  private shutdownTimeoutMs = 30_000;
  private stopping = false;
  private pollAbort = new AbortController();
  private pollerFailed = false;   // a poller ended while the transport was running
  private wake: () => void = () => {};
  private stopSignal: Promise<void> = Promise.resolve();
  private started = false;
  private replyAddr?: string;   // request/response: this process's address, its queue (created by the first request), what is awaited
  private replyQueue?: string;
  private replyUrl?: string;
  private onReplyCb?: (m: InboundTransportMessage) => void;
  private readonly pendingReplies = new Map<string, number>();   // request message id -> deadline (epoch ms)
  private readonly replyTargets = new Map<string, string>();     // reply queue name -> url (queues of callers this process answers)
  private replyLoop?: Promise<void>;
  private replyRunning = false;
  private replyTimer?: NodeJS.Timeout;
  private replyAbort = new AbortController();
  private replyCreating?: Promise<void>;
  private touchToggle = false;
  private notifyTask?: Promise<void>;
  private notifyStop = new AbortController();
  private notifyQueue?: string;               // the queue this process listens on
  private notifyOwned = false;                // this process created it (and deletes it with its subscription)
  private notifyUrl?: string;
  private notifySubscription?: string;
  private notifyTopicArn = "";
  private notifyToggle = false;
  private resyncTask?: Promise<void>;
  private lastResync = 0;
  private readonly reconnectCallbacks: (() => Promise<void>)[] = [];
  private lastProblem = 0;   // Date.now() of the last connection problem; 0 = none

  constructor(readonly applicationName: string, options: AwsSnsSqsOptions = {}) {
    if (!applicationName?.trim()) throw new RangeError("applicationName is required");
    this.o = {
      region: options.region ?? "us-east-1", namePrefix: options.namePrefix ?? "pt-", provisioningMode: options.provisioningMode ?? TransportProvisioningMode.VerifyExisting, verifyTopics: options.verifyTopics ?? true,
      maxConcurrentCalls: options.maxConcurrentCalls ?? 1, waitTimeSeconds: options.waitTimeSeconds ?? 20, visibilityTimeoutSeconds: options.visibilityTimeoutSeconds ?? 60,
      maxVisibilityExtensionSeconds: options.maxVisibilityExtensionSeconds ?? 1800, maxReceiveCount: options.maxReceiveCount ?? 10, messageRetentionSeconds: options.messageRetentionSeconds ?? 4 * 24 * 3600,
      operationTimeoutMs: options.operationTimeoutMs ?? 30_000, maxRetries: options.maxRetries ?? 3, serviceUrl: options.serviceUrl, credentials: options.credentials, accountId: options.accountId, commandQueueOwnerAccountId: options.commandQueueOwnerAccountId, notificationQueue: options.notificationQueue,
    };
    const o = this.o;
    validatePrefix(o.namePrefix);
    if (o.commandQueueOwnerAccountId !== undefined && !/^\d{12}$/.test(o.commandQueueOwnerAccountId)) throw new RangeError("commandQueueOwnerAccountId must be a 12-digit AWS account id.");
    if (!o.region.trim()) throw new RangeError("region is required.");
    if (!Number.isInteger(o.maxConcurrentCalls) || o.maxConcurrentCalls < 1) throw new RangeError("maxConcurrentCalls must be at least 1.");
    if (!(Number.isInteger(o.waitTimeSeconds) && o.waitTimeSeconds >= 0 && o.waitTimeSeconds <= 20)) throw new RangeError("waitTimeSeconds must be between 0 and 20 (SQS limit).");
    if (!(Number.isInteger(o.visibilityTimeoutSeconds) && o.visibilityTimeoutSeconds >= 1 && o.visibilityTimeoutSeconds <= 43_200)) throw new RangeError("visibilityTimeoutSeconds must be between 1 second and 12 hours (SQS limit).");
    if (o.maxVisibilityExtensionSeconds < 0) throw new RangeError("maxVisibilityExtensionSeconds must not be negative.");
    if (!Number.isInteger(o.maxReceiveCount) || o.maxReceiveCount < 1) throw new RangeError("maxReceiveCount must be at least 1.");
    if (!(o.messageRetentionSeconds >= 60 && o.messageRetentionSeconds <= 1_209_600)) throw new RangeError("messageRetentionSeconds must be between 1 minute and 14 days (SQS limit).");
    if (!(o.operationTimeoutMs > 0)) throw new RangeError("operationTimeoutMs must be positive.");
    if (!Number.isInteger(o.maxRetries) || o.maxRetries < 0) throw new RangeError("maxRetries must not be negative.");
    if (o.notificationQueue !== undefined) check(o.notificationQueue, MAX_QUEUE_LENGTH, o.notificationQueue, "an SQS queue");   // RangeError for a name that can never be a queue
    this.log = options.logger ?? silent;
    this.capabilities = TransportCapabilities.Events | TransportCapabilities.Notifications | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply | TransportCapabilities.EventRouteProvisioning | TransportCapabilities.CreatesResources | TransportCapabilities.PreprovisionedResources
      | TransportCapabilities.FailedMessageInspect | TransportCapabilities.FailedMessageCount | TransportCapabilities.FailedMessageReplay;
  }

  // -- lifecycle ------------------------------------------------------------------------------------------
  get partition(): string {
    const region = this.o.region;
    return region.startsWith("cn-") ? "aws-cn" : region.startsWith("us-gov-") ? "aws-us-gov" : "aws";
  }

  /** False before start, after stop, when a poller has died, and for 10 seconds after the last connection problem. */
  get isReady(): boolean {
    if (!this.started || !this.sns || this.stopping || this.pollerFailed) return false;
    return this.lastProblem === 0 || Date.now() - this.lastProblem > PROBLEM_WINDOW_MS;
  }

  declarePublisher(contract: ContractIdentity): void {
    if (!this.publishes.some((c) => c.equals(contract))) this.publishes.push(contract);
  }

  /** A failure that says AWS could not be reached right now (a startup may retry it). */
  isUnreachable(error: unknown): boolean {
    if (error instanceof TransportUnavailableError) return true;
    const code = (error as { code?: string } | null)?.code;   // the SDK attaches $metadata to connection failures too, so look at the network code first
    if (code && ["ECONNREFUSED", "ECONNRESET", "ETIMEDOUT", "ENOTFOUND", "EAI_AGAIN", "EPIPE", "ECONNABORTED", "UND_ERR_CONNECT_TIMEOUT"].includes(code)) return true;
    if (isAwsError(error) && (THROTTLED.has(codeOf(error)) || statusOf(error) >= 500 || ["TimeoutError", "NetworkingError", "RequestTimeout"].includes(codeOf(error)))) return true;
    const name = (error as Error | null)?.name;
    return name === "TimeoutError" || name === "AbortError" || name === "CredentialsProviderError" || name === "TypeError" && /fetch failed/i.test((error as Error).message);
  }

  async start(): Promise<void> {
    await this.stopNotifications();
    await this.disposeClients();
    this.stopping = false;
    this.stopSignal = new Promise<void>((r) => { this.wake = r; });
    this.pollAbort = new AbortController();
    this.pollerFailed = false;
    const o = this.o;
    try {
      const common = { region: o.region, ...(o.serviceUrl ? { endpoint: o.serviceUrl } : {}), ...(o.credentials ? { credentials: o.credentials } : {}), maxAttempts: o.maxRetries + 1 };
      const handler = (extraMs: number) => ({ requestHandler: { requestTimeout: o.operationTimeoutMs + extraMs, connectionTimeout: o.operationTimeoutMs, throwOnRequestTimeout: true } });
      this.sns = new SNSClient({ ...common, ...handler(0) });
      // A receive long-polls: its request timeout must outlast the wait.
      this.sqs = new SQSClient({ ...common, ...handler(o.waitTimeSeconds * 1000) });
      this.sts = new STSClient({ ...common, ...handler(0) });
      for (const identity of this.publishes) await this.ensureEventRoute(identity);   // a publisher declares its topics when it starts
    } catch (ex) {
      await this.disposeClients();
      if (ex instanceof TransportResourceMissingError || ex instanceof RangeError) throw ex;
      throw new StartupError(`AWS SNS/SQS unavailable: ${(ex as Error).message}`, this.isUnreachable(ex), { cause: ex });
    }
    this.started = true;
  }

  private async disposeClients(): Promise<void> {
    this.started = false;
    await this.cancelReplyTasks();
    this.topicArns.clear();
    this.commandUrls.clear();
    this.replyTargets.clear();
    this.caller = undefined;
    this.lastProblem = 0;
    const clients = [this.sns, this.sqs, this.sts];
    this.sns = this.sqs = this.sts = undefined;
    for (const c of clients) try { c?.destroy(); } catch { /* nothing to release */ }
  }

  async stop(): Promise<void> {
    await this.stopNotifications();
    await this.stopConsuming();
    await this.stopReplies();   // after the handlers drained: one of them may still be asking
    await this.disposeClients();
  }

  // -- provisioning ---------------------------------------------------------------------------------------
  private unauthorized(resource: string, action: string, ex: unknown): TransportResourceMissingError {
    return new TransportResourceMissingError(resource, `Not authorized to ${action} '${resource}'. create-if-missing needs sns:CreateTopic, sqs:CreateQueue, sns:Subscribe and sqs:SetQueueAttributes; verify-existing needs sqs:GetQueueUrl, sqs:GetQueueAttributes, sns:GetTopicAttributes and sns:ListSubscriptionsByTopic (docs/aws-sns-sqs-typescript.md). (${(ex as Error).message})`, { cause: ex });
  }

  /** The account of the credentials in use (STS, once): it owns the queues, whatever account owns the topics. */
  private async callerAccount(): Promise<string> {
    if (this.caller === undefined) this.caller = (await this.sts!.send(new GetCallerIdentityCommand({}))).Account!;
    return this.caller;
  }

  private async topicArn(topic: string): Promise<string> {
    return `arn:${this.partition}:sns:${this.o.region}:${this.o.accountId ?? (await this.callerAccount())}:${topic}`;
  }

  /** Creates (`create-if-missing`) or verifies (`verify-existing`, when `verifyTopics`) the SNS topic of an event contract. Idempotent. */
  async ensureEventRoute(contract: ContractIdentity): Promise<void> {
    if (!this.sns) throw new TransportUnavailableError("The transport is not started.");
    const topic = topicFor(this.o.namePrefix, contract.name);
    if (this.topicArns.has(topic)) return;
    try {
      let arn: string;
      if (this.o.provisioningMode === TransportProvisioningMode.CreateIfMissing) {
        try {
          arn = (await this.sns.send(new CreateTopicCommand({ Name: topic }))).TopicArn!;   // idempotent: returns the existing topic
          this.log.info(`Topology ensured: topic ${topic}`);
        } catch (ex) {
          if (isDenied(ex)) throw this.unauthorized(topic, "create", ex);
          throw ex;
        }
      } else {
        arn = await this.topicArn(topic);
        if (this.o.verifyTopics) {
          try {
            await this.sns.send(new GetTopicAttributesCommand({ TopicArn: arn }));
          } catch (ex) {
            if (NO_TOPIC.has(codeOf(ex))) throw new TransportResourceMissingError(topic, `The SNS topic '${topic}' (${arn}) does not exist. Create it (and a queue and subscription per consuming application), or set provisioningMode to create-if-missing.`, { cause: ex });
            if (isDenied(ex)) throw this.unauthorized(topic, "check", ex);
            throw ex;
          }
        }
      }
      this.topicArns.set(topic, arn);
    } catch (ex) {
      if (ex instanceof TransportResourceMissingError) throw ex;
      if (this.isUnreachable(ex)) throw new TransportUnavailableError(`AWS could not be reached while preparing topic '${topic}': ${(ex as Error).message}`, { cause: ex });
      throw ex;
    }
  }

  /** The queue, its URL and its parking queue's URL for one consumed event contract; created or verified according to the provisioning mode. */
  private async ensureQueues(contract: ContractIdentity): Promise<{ queue: string; url: string; parkingUrl: string }> {
    const o = this.o, sns = this.sns!;
    const topic = topicFor(o.namePrefix, contract.name);
    const queue = queueFor(o.namePrefix, this.applicationName, contract.name);
    const parking = parkingQueueFor(queue);
    try {
      if (o.provisioningMode === TransportProvisioningMode.CreateIfMissing) {
        try {
          const topicArn = (await sns.send(new CreateTopicCommand({ Name: topic }))).TopicArn!;
          this.topicArns.set(topic, topicArn);
          const parkingUrl = await this.createQueue(parking, { MessageRetentionPeriod: "1209600" });   // 14 days: time to look
          const parkingArn = await this.queueArn(parkingUrl);
          const expectedArn = `arn:${this.partition}:sqs:${o.region}:${await this.callerAccount()}:${queue}`;
          const url = await this.createQueue(queue, {
            VisibilityTimeout: String(o.visibilityTimeoutSeconds), MessageRetentionPeriod: String(Math.floor(o.messageRetentionSeconds)),
            RedrivePolicy: JSON.stringify({ deadLetterTargetArn: parkingArn, maxReceiveCount: o.maxReceiveCount }), Policy: this.queuePolicy(expectedArn, topicArn),
          });
          const queueArn = await this.queueArn(url);
          // Subscribing again with the same settings returns the existing subscription.
          await sns.send(new SubscribeCommand({ TopicArn: topicArn, Protocol: "sqs", Endpoint: queueArn, ReturnSubscriptionArn: true, Attributes: { RawMessageDelivery: "true" } }));
          this.log.info(`Topology ensured: queue ${queue} subscribed to topic ${topic}`);
          return { queue, url, parkingUrl };
        } catch (ex) {
          if (isDenied(ex)) throw this.unauthorized(queue, "create", ex);
          throw ex;
        }
      }
      // verify-existing: a read-only look; nothing is created.
      try {
        const url = await this.queueUrl(queue, "queue");
        const parkingUrl = await this.queueUrl(parking, "parking queue");
        const queueArn = await this.queueArn(url);
        const topicArn = await this.topicArn(topic);
        await this.verifySubscription(topicArn, topic, queueArn, queue);
        this.topicArns.set(topic, topicArn);
        return { queue, url, parkingUrl };
      } catch (ex) {
        if (isDenied(ex)) throw this.unauthorized(queue, "check", ex);
        throw ex;
      }
    } catch (ex) {
      if (ex instanceof TransportResourceMissingError) throw ex;
      if (this.isUnreachable(ex)) throw new TransportUnavailableError(`AWS could not be reached while preparing the queue of '${contract.name}': ${(ex as Error).message}`, { cause: ex });
      throw ex;
    }
  }

  /** The command queue of this application for a contract and its parking queue: no topic, no subscription, no queue policy for SNS. */
  private async ensureCommandQueues(endpoint: string, contract: ContractIdentity): Promise<{ queue: string; url: string; parkingUrl: string }> {
    const o = this.o;
    const queue = commandQueueFor(o.namePrefix, endpoint, contract.name);
    const parking = parkingQueueFor(queue);
    try {
      try {
        if (o.provisioningMode === TransportProvisioningMode.CreateIfMissing) {
          const parkingUrl = await this.createQueue(parking, { MessageRetentionPeriod: "1209600" });
          const parkingArn = await this.queueArn(parkingUrl);
          const url = await this.createQueue(queue, {
            VisibilityTimeout: String(o.visibilityTimeoutSeconds), MessageRetentionPeriod: String(Math.floor(o.messageRetentionSeconds)),
            RedrivePolicy: JSON.stringify({ deadLetterTargetArn: parkingArn, maxReceiveCount: o.maxReceiveCount }),
          });
          this.log.info(`Topology ensured: command queue ${queue}`);
          return { queue, url, parkingUrl };
        }
        return { queue, url: await this.queueUrl(queue, "command queue"), parkingUrl: await this.queueUrl(parking, "parking queue") };
      } catch (ex) {
        if (isDenied(ex)) throw this.unauthorized(queue, "create or check", ex);
        throw ex;
      }
    } catch (ex) {
      if (ex instanceof TransportResourceMissingError) throw ex;
      if (this.isUnreachable(ex)) throw new TransportUnavailableError(`AWS could not be reached while preparing the command queue of '${contract.name}': ${(ex as Error).message}`, { cause: ex });
      throw ex;
    }
  }

  private async createQueue(name: string, attributes: Record<string, string>): Promise<string> {
    try {
      return (await this.sqs!.send(new CreateQueueCommand({ QueueName: name, Attributes: attributes }))).QueueUrl!;
    } catch (ex) {
      if (!["QueueNameExists", "QueueAlreadyExists"].includes(codeOf(ex))) throw ex;
      // Never altered afterwards: an existing queue with other settings is used as it is.
      this.log.info(`Queue ${name} already exists with other settings; using it as it is.${name.endsWith(COMMAND_SUFFIX) || name.endsWith(COMMAND_SUFFIX + PARKING_SUFFIX) ? "" : " Its policy must allow the topic to send to it (docs/aws-sns-sqs-typescript.md)"}`);
      return (await this.sqs!.send(new GetQueueUrlCommand({ QueueName: name }))).QueueUrl!;
    }
  }

  private async queueUrl(name: string, kind: string): Promise<string> {
    try {
      return (await this.sqs!.send(new GetQueueUrlCommand({ QueueName: name }))).QueueUrl!;
    } catch (ex) {
      if (NO_QUEUE.has(codeOf(ex))) throw new TransportResourceMissingError(name, `The SQS ${kind} '${name}' does not exist. Create it (docs/aws-sns-sqs-typescript.md), or set provisioningMode to create-if-missing.`, { cause: ex });
      throw ex;
    }
  }

  private async queueArn(url: string): Promise<string> {
    return (await this.sqs!.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["QueueArn"] }))).Attributes!["QueueArn"]!;
  }

  private async verifySubscription(topicArn: string, topic: string, queueArn: string, queue: string): Promise<void> {
    let token: string | undefined;
    try {
      do {
        const page = await this.sns!.send(new ListSubscriptionsByTopicCommand({ TopicArn: topicArn, ...(token ? { NextToken: token } : {}) }));
        for (const s of page.Subscriptions ?? []) {
          if (s.Protocol !== "sqs" || s.Endpoint !== queueArn) continue;
          const attributes = (await this.sns!.send(new GetSubscriptionAttributesCommand({ SubscriptionArn: s.SubscriptionArn! }))).Attributes ?? {};
          if (String(attributes["RawMessageDelivery"] ?? "").toLowerCase() === "true") return;
          throw new TransportResourceMissingError(queue, `The SNS subscription of queue '${queue}' to topic '${topic}' does not use raw message delivery; PolyTransit needs RawMessageDelivery=true so the queue message is the canonical envelope.`);
        }
        token = page.NextToken;
      } while (token);
    } catch (ex) {
      if (NO_TOPIC.has(codeOf(ex))) throw new TransportResourceMissingError(topic, `The SNS topic '${topic}' (${topicArn}) does not exist. Create it, or set provisioningMode to create-if-missing.`, { cause: ex });
      throw ex;
    }
    throw new TransportResourceMissingError(queue, `Queue '${queue}' is not subscribed to topic '${topic}'. Subscribe it with raw message delivery (docs/aws-sns-sqs-typescript.md), or set provisioningMode to create-if-missing.`);
  }

  private queuePolicy(queueArn: string, topicArn: string): string {
    return JSON.stringify({
      Version: "2012-10-17", Statement: [{ Sid: "polytransit-sns-to-sqs", Effect: "Allow", Principal: { Service: "sns.amazonaws.com" }, Action: "sqs:SendMessage", Resource: queueArn, Condition: { ArnEquals: { "aws:SourceArn": topicArn } } }],
    });
  }

  // -- publishing -----------------------------------------------------------------------------------------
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
    if (!this.sns || !this.started) throw new TransportUnavailableError("Cannot publish: the transport is not started (or was stopped).");
    options?.signal?.throwIfAborted();
    if (message.endpoint !== undefined) return this.sendCommand(message.endpoint, message, options);
    let topic: string;
    try {
      topic = topicFor(this.o.namePrefix, message.contract.name);
    } catch (ex) {   // it can never be sent: refused at once, not retried as if a resource were missing
      throw new PublishRejectedError((ex as Error).message);
    }
    let arn = this.topicArns.get(topic);
    if (arn === undefined) {
      try {
        arn = await this.topicArn(topic);   // STS, once: nothing has been sent yet, so a failure here is "not sent"
      } catch (ex) {
        throw new TransportUnavailableError(`Could not work out the ARN of topic '${topic}' (${(ex as Error).message}); nothing was sent.`, { cause: ex });
      }
    }
    try {
      await this.sns.send(new PublishCommand({
        TopicArn: arn, Message: message.body.toString("utf8"), MessageAttributes: { [HEADERS_ATTRIBUTE]: stringAttribute(JSON.stringify(message.headers)) },
      }), { abortSignal: options?.signal });
      this.lastProblem = 0;
      this.stats.published++;
      // SNS's own MessageId is not the PolyTransit one (x-message-id in the headers), which is what consumers deduplicate on.
    } catch (ex) {
      if (options?.signal?.aborted) throw options.signal.reason ?? ex;   // an abort is not a neutral outcome
      throw this.translate(topic, ex);
    }
  }

  /** A command: straight to its endpoint's SQS queue, never through SNS and never creating the queue. A queue that does not exist is `EndpointNotFoundError`. */
  private async sendCommand(endpoint: string, message: OutboundTransportMessage, options?: PublishOptions): Promise<void> {
    let queue: string;
    try {
      queue = commandQueueFor(this.o.namePrefix, endpoint, message.contract.name);
    } catch (ex) {   // no queue of that name can exist, so no such endpoint does
      throw new EndpointNotFoundError(endpoint, (ex as Error).message, { cause: ex });
    }
    const sqs = this.sqs;
    if (!sqs) throw new TransportUnavailableError("Cannot publish: the transport is not started (or was stopped).");
    try {
      let url = this.commandUrls.get(queue);
      if (url === undefined) {   // a failed lookup sent nothing: not "unknown"
        const owner = this.o.commandQueueOwnerAccountId;
        try {
          url = (await sqs.send(new GetQueueUrlCommand({ QueueName: queue, ...(owner ? { QueueOwnerAWSAccountId: owner } : {}) }), { abortSignal: options?.signal })).QueueUrl!;
          this.commandUrls.set(queue, url);
        } catch (ex) {
          if (options?.signal?.aborted || NO_QUEUE.has(codeOf(ex))) throw ex;
          if (isDenied(ex)) throw new PublishRejectedError(`Not authorized to look up the command queue '${queue}': ${(ex as Error).message}`, { cause: ex });
          const status = statusOf(ex);
          if (isAwsError(ex) && status >= 400 && status < 500 && !THROTTLED.has(codeOf(ex)) && !EXPIRED.has(codeOf(ex)) && status !== 408)   // a definite answer, such as a malformed owner account: retrying cannot help
            throw new PublishRejectedError(`SQS refused the lookup of the command queue '${queue}': ${(ex as Error).message}`, { cause: ex });
          if (this.isUnreachable(ex)) this.lastProblem = Date.now();   // a timeout or a server error: AWS is not reachable right now
          throw new TransportUnavailableError(`AWS could not look up the command queue '${queue}' (${(ex as Error).message}); nothing was sent.`, { cause: ex });
        }
      }
      const armed = await this.armReply(message);   // a request of this process: its reply queue exists and is read before the request can be answered
      try {
        await sqs.send(new SendMessageCommand({
          QueueUrl: url, MessageBody: message.body.toString("utf8"), MessageAttributes: { [HEADERS_ATTRIBUTE]: stringAttribute(JSON.stringify(message.headers)) },
        }), { abortSignal: options?.signal });
      } catch (ex) {
        if (armed) this.pendingReplies.delete(armed);   // it never left: nothing can answer it, so nothing should be polled for it
        throw ex;
      }
      this.lastProblem = 0;
      this.stats.published++;
    } catch (ex) {
      if (options?.signal?.aborted) throw options.signal.reason ?? ex;
      if (NO_QUEUE.has(codeOf(ex))) {
        this.commandUrls.delete(queue);   // a queue created later is found
        throw new EndpointNotFoundError(endpoint, `SQS has no queue '${queue}': the endpoint '${endpoint}' does not exist for this contract (no worker of it has provisioned it, or this identity may not see it), so the command was not sent.`, { cause: ex });
      }
      if (ex instanceof TransportUnavailableError || ex instanceof PublishRejectedError) throw ex;
      throw this.translate(queue, ex, "SQS", "queue");
    }
  }

  /** Puts an AWS failure into PolyTransit's publish-outcome vocabulary. A failure that leaves it unclear whether SNS took the message is unknown. */
  private translate(topic: string, ex: unknown, service = "SNS", kind = "topic"): Error {
    if (ex instanceof TransportResourceMissingError || ex instanceof TransportUnavailableError || ex instanceof PublishRejectedError || ex instanceof PublishOutcomeUnknownError) return ex;
    const code = codeOf(ex), message = (ex as Error).message;
    if (isAwsError(ex)) {
      if (NO_TOPIC.has(code) && service === "SNS") {
        this.topicArns.delete(topic);
        return new TransportResourceMissingError(topic, `The SNS topic '${topic}' does not exist. Create it, or set provisioningMode to create-if-missing.`, { cause: ex });
      }
      if (isDenied(ex)) return new PublishRejectedError(`Not authorized to ${service === "SNS" ? "publish to" : "send to"} ${kind} '${topic}': ${message}`, { cause: ex });
      if (REFUSED.has(code)) return new PublishRejectedError(`${service} refused the message for ${kind} '${topic}': ${message}`, { cause: ex });
      if (EXPIRED.has(code) || statusOf(ex) === 408) return new TransportUnavailableError(`${service} could not accept the message for ${kind} '${topic}' (${message}); expired credentials or a slow request: try again later.`, { cause: ex });
      if (THROTTLED.has(code)) return new TransportUnavailableError(`${service} did not accept the message for ${kind} '${topic}' (${message}); try again later.`, { cause: ex });   // transient: clears with the load
      if (statusOf(ex) >= 400 && statusOf(ex) < 500) return new PublishRejectedError(`${service} refused the message for ${kind} '${topic}': ${message}`, { cause: ex });   // a definite answer: SNS did not take it
    }
    if (ex instanceof RangeError) return new PublishRejectedError(message, { cause: ex });
    if (["CredentialsProviderError"].includes(codeOf(ex))) return new TransportUnavailableError(`Could not get AWS credentials to send to ${kind} '${topic}' (${message}); try again later.`, { cause: ex });
    this.lastProblem = Date.now();   // a timeout, a connection failure or a server error: the message may or may not have been accepted
    return new PublishOutcomeUnknownError(`${service} did not confirm the message for ${kind} '${topic}' (${message}). It may or may not have been accepted.`, { cause: ex });
  }

  // -- request / response (docs/request-response-cloud-design.md) -----------------------------------------
  // SQS cannot receive "only my messages" from a shared queue, so every process owns a short-lived queue <prefix><application>__reply__<32 hex>, created when its first request
  // starts and read only while a request is pending.
  get replyAddress(): string | undefined {
    return this.replyAddr;
  }

  validateReplyOwner(applicationName: string): void {
    replyQueueFor(this.o.namePrefix, topology.replyQueueName(applicationName, "0".repeat(32)));
  }

  isValidReplyAddress(address: unknown): address is string {
    return topology.validReplyAddress(address);
  }

  /** The reply address of this process (new at every start). Its queue is created by the first request; abandoned queues of this application are swept now. */
  async startReplyConsumer(onReply: (message: InboundTransportMessage) => void): Promise<void> {
    if (!this.sqs || !this.started) throw new StartupError("The AWS SNS/SQS transport has not been started.");
    await this.stopReplies();   // a second start replaces the first
    const address = topology.replyQueueName(this.applicationName, randomUUID().replaceAll("-", ""));
    const queue = replyQueueFor(this.o.namePrefix, address);   // validates the length now, not at the first request
    this.onReplyCb = onReply;
    this.replyAddr = address;
    this.replyQueue = queue;
    this.replyUrl = undefined;
    this.replyAbort = new AbortController();
    await this.sweepAbandonedReplyQueues(queue);
    this.log.info(`Reply address ${address} ready (the queue ${queue} is created by the first request)`);
  }

  /** Called before a command leaves: when it is a request of this process, make sure its reply queue exists and is read until the request's deadline. Returns the id to forget if the send fails. */
  private async armReply(message: OutboundTransportMessage): Promise<string | undefined> {
    const h = message.headers;
    const id = h[H.messageId];
    if (this.replyAddr === undefined || h[H.messageKind] !== "request" || h[H.replyTo] !== this.replyAddr || !id) return undefined;
    let deadline = Date.now() + (message.ttlMs ?? 60_000);
    if (h[H.expiresAt]) {
      const at = Date.parse(h[H.expiresAt]!);
      if (Number.isNaN(at)) this.log.warn(`Request ${id} has an unreadable ${H.expiresAt} header; its reply is awaited for ${(message.ttlMs ?? 60_000) / 1000}s`);
      else deadline = at;
    }
    await this.ensureReplyQueue();
    const key = id.toLowerCase();
    this.pendingReplies.set(key, deadline);
    if (!this.replyRunning) {   // a flag the loop clears in the same tick it decides to stop, so a request arming now always starts a new loop
      this.replyRunning = true;
      this.replyLoop = this.runReplyLoop();
    }
    this.replyTimer ??= setInterval(() => void this.touchReplyQueue(), REPLY_QUEUE_TOUCH_EVERY_MS).unref();
    return key;
  }

  private ensureReplyQueue(): Promise<void> {
    if (this.replyUrl !== undefined) return Promise.resolve();
    this.replyCreating ??= this.createReplyQueue().finally(() => { this.replyCreating = undefined; });
    return this.replyCreating;
  }

  private async createReplyQueue(): Promise<void> {
    const sqs = this.sqs, queue = this.replyQueue;
    if (!sqs || !queue) throw new TransportUnavailableError("Cannot request: the transport is not started (or was stopped).");
    try {
      // Created even under verify-existing (the single exception, docs/request-response-cloud-design.md): a per-process queue cannot exist in infrastructure code.
      this.replyUrl = (await sqs.send(new CreateQueueCommand({
        QueueName: queue, Attributes: { MessageRetentionPeriod: "60", VisibilityTimeout: "30" }, tags: { "polytransit:owner": this.applicationName },
      }))).QueueUrl!;
      this.log.info(`Reply queue ${queue} created`);
    } catch (ex) {
      if (isDenied(ex))
        throw new TransportResourceMissingError(queue, `Not authorized to create the reply queue '${queue}' (sqs:CreateQueue and sqs:TagQueue on '${replyQueuePrefixFor(this.o.namePrefix, this.applicationName)}*'). A requesting application needs this even with verify-existing: its reply queue is private to the process and cannot be pre-created.`, { cause: ex });
      if (this.isUnreachable(ex)) throw new TransportUnavailableError(`AWS could not be reached while creating the reply queue '${queue}': ${(ex as Error).message}`, { cause: ex });
      throw ex;
    }
  }

  /** Reads the reply queue while any request is pending: long polling, so nothing is received, and nothing is billed beyond one poll per wait, once none is. */
  private async runReplyLoop(): Promise<void> {
    try {
      await this.readReplies(this.replyAbort.signal);
    } finally {
      this.replyRunning = false;
    }
  }

  private async readReplies(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      const now = Date.now();
      for (const [k, deadline] of this.pendingReplies) if (deadline < now) this.pendingReplies.delete(k);
      if (this.pendingReplies.size === 0) return;   // idle: no receive calls until the next request
      const sqs = this.sqs;
      try {
        if (!sqs) return;
        if (this.replyUrl === undefined) {   // taken from under us: create it again so the next reply can land
          await this.ensureReplyQueue();
          continue;
        }
        const url = this.replyUrl;
        const response = await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 10, WaitTimeSeconds: this.o.waitTimeSeconds, MessageAttributeNames: ["All"] }), { abortSignal: signal });
        const batch = response.Messages ?? [];
        for (const message of batch) {
          try {
            const headers = this.readHeaders(message);
            if (headers !== undefined && headers[H.messageId] !== undefined) {
              this.pendingReplies.delete((headers[H.inReplyTo] ?? "").toLowerCase());
              this.onReplyCb?.({ body: Buffer.from(message.Body ?? "", "utf8"), headers, messageId: headers[H.messageId] });
            }
          } catch (ex) {
            this.log.warn(`Could not process a reply from ${this.replyQueue}: ${(ex as Error).message}`);
          }
          // a reply is never retried: a lost reply is a timeout
          await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: message.ReceiptHandle }), { abortSignal: signal }).catch((ex) => { if (!signal.aborted) this.log.warn(`Could not delete a reply message: ${(ex as Error).message}`); });
        }
        if (batch.length === 0 && this.o.waitTimeSeconds === 0) await sleepMs(1000, signal);   // short polling returns at once: never a tight request loop
      } catch (ex) {
        if (signal.aborted) return;
        if (NO_QUEUE.has(codeOf(ex))) {
          // Taken from under us (an operator, a sweeper): create it again so the next reply can land; replies already sent to it are lost and those requests time out.
          this.log.warn(`The reply queue ${this.replyQueue} disappeared; creating it again`);
          this.replyUrl = undefined;
          try { await this.ensureReplyQueue(); }
          catch (inner) { this.log.warn(`Could not create the reply queue ${this.replyQueue} again: ${(inner as Error).message}`); await sleepMs(2000, signal); }
          continue;
        }
        this.lastProblem = Date.now();
        this.log.warn(`Receiving from the reply queue ${this.replyQueue} failed; trying again shortly (pending requests time out if it does not recover): ${(ex as Error).message}`);
        await sleepMs(2000, signal);
      }
    }
  }

  /** Touches the queue every few minutes while the transport runs, so a sibling instance starting later never takes an idle but live process's queue for an abandoned one. */
  private async touchReplyQueue(): Promise<void> {
    try {
      // A different value each time: SQS may not count an unchanged attribute as a modification.
      this.touchToggle = !this.touchToggle;
      if (this.sqs && this.replyUrl) await this.sqs.send(new SetQueueAttributesCommand({ QueueUrl: this.replyUrl, Attributes: { VisibilityTimeout: this.touchToggle ? "31" : "30" } }));
    } catch (ex) {
      if (NO_QUEUE.has(codeOf(ex))) this.replyUrl = undefined;   // taken from under us: the next request creates it again
      else this.log.warn(`Could not refresh the reply queue ${this.replyQueue} (sqs:SetQueueAttributes): a sibling instance of this application may delete it as abandoned: ${(ex as Error).message}`);
    }
  }

  /** Sends a reply to the caller's queue. A caller whose queue no longer exists is gone: nobody is waiting, so the reply is dropped (as RabbitMQ drops an unroutable one). */
  async publishReply(replyTo: string, message: OutboundTransportMessage): Promise<void> {
    const sqs = this.sqs;
    if (!sqs || !this.started) throw new TransportUnavailableError("Cannot reply: the transport is not started (or was stopped).");
    const queue = replyQueueFor(this.o.namePrefix, replyTo);   // only ever a reply queue
    try {
      let url = this.replyTargets.get(queue);
      if (url === undefined) {
        const owner = this.o.commandQueueOwnerAccountId;
        url = (await sqs.send(new GetQueueUrlCommand({ QueueName: queue, ...(owner ? { QueueOwnerAWSAccountId: owner } : {}) }))).QueueUrl!;
        if (this.replyTargets.size > 1000) this.replyTargets.clear();
        this.replyTargets.set(queue, url);
      }
      await sqs.send(new SendMessageCommand({ QueueUrl: url, MessageBody: message.body.toString("utf8"), MessageAttributes: { [HEADERS_ATTRIBUTE]: stringAttribute(JSON.stringify(message.headers)) } }));
      this.lastProblem = 0;
    } catch (ex) {
      if (NO_QUEUE.has(codeOf(ex))) {
        this.replyTargets.delete(queue);
        this.log.info(`Dropped a reply to ${replyTo}: the caller no longer exists`);   // nobody is waiting; as on RabbitMQ, not an error
        return;
      }
      throw this.translate(queue, ex, "SQS", "queue");
    }
  }

  /** Deletes this application's reply queues that nothing has touched for 15 minutes: the leftovers of crashed processes. Best effort, never a startup failure. */
  private async sweepAbandonedReplyQueues(ownQueue: string): Promise<void> {
    const sqs = this.sqs!, prefix = replyQueuePrefixFor(this.o.namePrefix, this.applicationName);
    try {
      let token: string | undefined;
      do {
        const page = await sqs.send(new ListQueuesCommand({ QueueNamePrefix: prefix, MaxResults: 100, NextToken: token }));
        for (const url of page.QueueUrls ?? []) {
          const name = url.slice(url.lastIndexOf("/") + 1);
          if (name === ownQueue || name.length !== prefix.length + 32) continue;
          try {
            const attributes = (await sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["LastModifiedTimestamp"] }))).Attributes ?? {};
            const modified = Number(attributes.LastModifiedTimestamp);
            if (!Number.isFinite(modified) || Date.now() - modified * 1000 < REPLY_QUEUE_MAX_IDLE_MS) continue;   // unknown age: never delete
            await sqs.send(new DeleteQueueCommand({ QueueUrl: url }));
            this.log.info(`Deleted the abandoned reply queue ${name}`);
          } catch (ex) {
            this.log.info(`Could not clean up reply queue ${name}: ${(ex as Error).message}`);
          }
        }
        token = page.NextToken;
      } while (token);
    } catch (ex) {
      this.log.warn(`Could not list this application's reply queues to remove abandoned ones (sqs:ListQueues, sqs:GetQueueAttributes, sqs:DeleteQueue on '${prefix}*'); they expire on their own only if deleted by hand: ${(ex as Error).message}`);
    }
  }

  private async cancelReplyTasks(): Promise<void> {
    this.replyAbort.abort();
    clearInterval(this.replyTimer);
    this.replyTimer = undefined;
    await this.replyLoop?.catch(() => {});
    this.replyLoop = undefined;
    this.pendingReplies.clear();
  }

  /** At a graceful stop: stop reading and delete this process's reply queue. */
  private async stopReplies(): Promise<void> {
    await this.cancelReplyTasks();
    const url = this.replyUrl;
    this.replyUrl = undefined;
    if (url && this.sqs) {
      try {
        await this.sqs.send(new DeleteQueueCommand({ QueueUrl: url }));
        this.log.info(`Reply queue ${this.replyQueue} deleted`);
      } catch (ex) {
        this.log.info(`Could not delete the reply queue ${this.replyQueue}; the next start of this application removes it: ${(ex as Error).message}`);
      }
    }
    this.replyAddr = undefined;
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
    await sleepMs(NOTIFICATION_RESYNC_DELAY_MS, signal);
    if (signal.aborted) return;
    this.lastResync = Date.now();
    for (const callback of [...this.reconnectCallbacks]) {
      try { await callback(); } catch (ex) { this.log.error(`Reconciling contracts after a notification listener problem failed: ${(ex as Error).message}`); }
    }
  }

  /** Listens for the registry's contract-published notifications on this process's own queue, subscribed to the SNS topic `pt-polytransit_pcontracts`. Best effort: deleted once handed on, never retried. */
  async startNotifications(onNotification: (body: Buffer) => Promise<void>): Promise<void> {
    if (!this.sqs || !this.started) throw new StartupError("The AWS SNS/SQS transport has not been started.");
    await this.stopNotifications();   // a second start replaces the first
    this.notifyStop = new AbortController();
    this.lastResync = 0;
    const o = this.o, topic = topicFor(o.namePrefix, NOTIFICATION_TOPIC_NAME);
    try {
      this.notifyTopicArn = await this.topicArn(topic);
      if (o.notificationQueue) {
        this.notifyQueue = o.notificationQueue;
        this.notifyUrl = await this.queueUrl(o.notificationQueue, "notification queue");
        await this.verifySubscription(this.notifyTopicArn, topic, await this.queueArn(this.notifyUrl), o.notificationQueue);   // subscribed, with raw delivery
      } else {
        await this.sweepAbandonedNotificationQueues();
        await this.createNotificationQueue(topic);
      }
    } catch (ex) {
      await this.stopNotifications();
      if (ex instanceof TransportResourceMissingError || ex instanceof StartupError) throw ex;
      if (isDenied(ex)) throw this.notificationDenied(this.notifyQueue ?? topic, ex);
      if (this.isUnreachable(ex)) throw new StartupError(`AWS SNS/SQS unavailable: ${(ex as Error).message}`, true, { cause: ex });
      throw ex;
    }
    this.notifyTask = this.notificationLoop(onNotification, this.notifyStop.signal);
    this.log.info(`Listening for contract notifications on ${this.notifyQueue}`);
    this.scheduleResync();   // anything announced while no listener existed is repaired by reconciling now
  }

  private notificationDenied(resource: string, ex: unknown): TransportResourceMissingError {
    const prefix = notificationQueuePrefixFor(this.o.namePrefix, this.applicationName), topic = topicFor(this.o.namePrefix, NOTIFICATION_TOPIC_NAME);
    return new TransportResourceMissingError(resource, `Not authorized for contract notifications on '${resource}': the identity needs sqs:CreateQueue, SetQueueAttributes, TagQueue, GetQueueAttributes, DeleteQueue, ListQueues on '${prefix}*' and sns:Subscribe, Unsubscribe, ListSubscriptionsByTopic on '${topic}' (or name an existing, subscribed queue in notificationQueue). (${(ex as Error).message})`, { cause: ex });
  }

  /** Created even under verify-existing (the second exception, docs/contract-notifications-cloud-design.md): a per-process queue cannot exist in infrastructure code. */
  private async createNotificationQueue(topic: string): Promise<void> {
    const sqs = this.sqs!, sns = this.sns!;
    const name = notificationQueueFor(this.o.namePrefix, this.applicationName, randomUUID().replaceAll("-", "").slice(0, 16));
    try {
      this.notifyUrl = (await sqs.send(new CreateQueueCommand({ QueueName: name, Attributes: { MessageRetentionPeriod: "600", VisibilityTimeout: "30" }, tags: { "polytransit:owner": this.applicationName } }))).QueueUrl!;
      this.notifyQueue = name;
      this.notifyOwned = true;
      const arn = await this.queueArn(this.notifyUrl);
      await sqs.send(new SetQueueAttributesCommand({ QueueUrl: this.notifyUrl, Attributes: { Policy: this.queuePolicy(arn, this.notifyTopicArn) } }));
      this.notifySubscription = (await sns.send(new SubscribeCommand({ TopicArn: this.notifyTopicArn, Protocol: "sqs", Endpoint: arn, Attributes: { RawMessageDelivery: "true" }, ReturnSubscriptionArn: true }))).SubscriptionArn;
    } catch (ex) {
      await this.deleteNotificationQueue();
      if (NO_TOPIC.has(codeOf(ex))) throw new TransportResourceMissingError(topic, `The SNS topic '${topic}' does not exist; create it in your infrastructure code (the registry publishes to it, applications subscribe to it).`, { cause: ex });
      throw ex;
    }
  }

  private async deleteNotificationQueue(): Promise<void> {
    const subscription = this.notifySubscription, url = this.notifyUrl, owned = this.notifyOwned;
    this.notifySubscription = undefined;
    this.notifyOwned = false;
    if (subscription !== undefined && this.sns) {
      try { await this.sns.send(new UnsubscribeCommand({ SubscriptionArn: subscription })); }
      catch (ex) { this.log.info(`Could not remove the notification subscription; the next start of this application removes it: ${(ex as Error).message}`); }
    }
    if (owned && url !== undefined && this.sqs) {
      try {
        await this.sqs.send(new DeleteQueueCommand({ QueueUrl: url }));
        this.log.info(`Notification queue ${this.notifyQueue} deleted`);
      } catch (ex) {
        this.log.info(`Could not delete the notification queue ${this.notifyQueue}; the next start of this application removes it: ${(ex as Error).message}`);
      }
    }
  }

  private async stopNotifications(): Promise<void> {
    this.notifyStop.abort();
    const tasks = [this.notifyTask, this.resyncTask].filter((t): t is Promise<void> => t !== undefined);
    this.notifyTask = this.resyncTask = undefined;
    if (tasks.length) {
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([Promise.allSettled(tasks), new Promise<void>((r) => { timer = setTimeout(r, 10_000); })]);
      clearTimeout(timer);
    }
    await this.deleteNotificationQueue();
    this.notifyQueue = this.notifyUrl = undefined;
  }

  /** Receives announcements until stopped. A broken receive is retried after a growing pause; a queue another instance swept as abandoned (this process was suspended for 15 minutes) is created again, or the process would stay deaf. */
  private async notificationLoop(onNotification: (body: Buffer) => Promise<void>, signal: AbortSignal): Promise<void> {
    let failures = 0, lastTouch = Date.now();
    const o = this.o;
    while (!signal.aborted) {
      try {
        const sqs = this.sqs, url = this.notifyUrl;
        if (!sqs || !url) return;
        const response = await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 10, WaitTimeSeconds: o.waitTimeSeconds }), { abortSignal: signal });
        if (failures) { failures = 0; this.scheduleResync(true); }   // the receive works again: repair what the outage swallowed
        const batch = response.Messages ?? [];
        for (const message of batch) {
          try { await onNotification(Buffer.from(message.Body ?? "", "utf8")); }
          catch (ex) { this.log.warn(`A contract notification could not be processed: ${(ex as Error).message}`); }
          await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: message.ReceiptHandle }), { abortSignal: signal }).catch((ex) => { if (!signal.aborted) this.log.info(`Could not delete a notification message: ${(ex as Error).message}`); });
        }
        if (this.notifyOwned && Date.now() - lastTouch >= REPLY_QUEUE_TOUCH_EVERY_MS) {
          lastTouch = Date.now();
          this.notifyToggle = !this.notifyToggle;   // a different value each time: SQS may not count an unchanged attribute as a modification
          try { await sqs.send(new SetQueueAttributesCommand({ QueueUrl: url, Attributes: { VisibilityTimeout: this.notifyToggle ? "31" : "30" } }), { abortSignal: signal }); }
          catch (ex) {   // not a receive problem: a missing queue is found by the next receive, anything else only risks the sweep
            if (!signal.aborted && !NO_QUEUE.has(codeOf(ex))) this.log.warn(`Could not refresh the notification queue ${this.notifyQueue} (sqs:SetQueueAttributes): a sibling instance of this application may delete it as abandoned: ${(ex as Error).message}`);
          }
        }
        if (!batch.length && o.waitTimeSeconds === 0) await sleepMs(1000, signal);   // short polling returns at once: never a tight request loop
      } catch (ex) {
        if (signal.aborted) return;
        failures++;
        let pause: number;
        if (NO_QUEUE.has(codeOf(ex))) {
          if (!o.notificationQueue) {
            this.log.warn(`The notification queue ${this.notifyQueue} disappeared; creating a new one`);
            try {
              const old = this.notifySubscription;
              this.notifySubscription = undefined;
              this.notifyOwned = false;   // the queue is gone: nothing to delete
              if (old !== undefined) await this.sns!.send(new UnsubscribeCommand({ SubscriptionArn: old })).catch(() => {});   // its subscription is not: it would stay on the topic, delivering to nothing
              await this.createNotificationQueue(topicFor(o.namePrefix, NOTIFICATION_TOPIC_NAME));
              if (signal.aborted) { await this.deleteNotificationQueue(); return; }   // stopped while it was being created: nobody else would delete it
              lastTouch = Date.now();
              failures = 0;
              this.scheduleResync();
              continue;
            } catch (again) {
              if (signal.aborted) return;
              this.log.error(`Could not recreate the notification queue: ${(again as Error).message}`);
            }
          } else this.log.warn(`The notification queue ${this.notifyQueue} does not exist`);
          pause = 30;
        } else {
          this.log.warn(`Contract notification listener problem on ${this.notifyQueue}: ${(ex as Error).message}`);
          this.scheduleResync();
          pause = Math.min(60, 2 * 2 ** Math.min(failures, 5));
        }
        await sleepMs(pause * 1000, signal);
      }
    }
  }

  /** Deletes this application's notification queues that nothing has touched for 15 minutes, and their subscriptions: the leftovers of crashed processes. Best effort. */
  private async sweepAbandonedNotificationQueues(): Promise<void> {
    const sqs = this.sqs!, prefix = notificationQueuePrefixFor(this.o.namePrefix, this.applicationName);
    try {
      let token: string | undefined;
      do {
        const page = await sqs.send(new ListQueuesCommand({ QueueNamePrefix: prefix, MaxResults: 100, NextToken: token }));
        for (const url of page.QueueUrls ?? []) {
          const name = url.slice(url.lastIndexOf("/") + 1);
          if (name.length !== prefix.length + 16) continue;
          try {
            const attributes = (await sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["LastModifiedTimestamp", "QueueArn"] }))).Attributes ?? {};
            const modified = Number(attributes.LastModifiedTimestamp);
            if (!Number.isFinite(modified) || Date.now() - modified * 1000 < REPLY_QUEUE_MAX_IDLE_MS) continue;   // unknown age: never delete
            await this.unsubscribeEndpoint(attributes.QueueArn!);
            await sqs.send(new DeleteQueueCommand({ QueueUrl: url }));
            this.log.info(`Deleted the abandoned notification queue ${name}`);
          } catch (ex) {
            this.log.info(`Could not clean up notification queue ${name}: ${(ex as Error).message}`);
          }
        }
        token = page.NextToken;
      } while (token);
    } catch (ex) {
      this.log.warn(`Could not list this application's notification queues to remove abandoned ones (sqs:ListQueues, sqs:GetQueueAttributes, sqs:DeleteQueue on '${prefix}*', sns:ListSubscriptionsByTopic, sns:Unsubscribe): ${(ex as Error).message}`);
    }
  }

  private async unsubscribeEndpoint(queueArn: string): Promise<void> {
    let token: string | undefined;
    do {
      const page = await this.sns!.send(new ListSubscriptionsByTopicCommand({ TopicArn: this.notifyTopicArn, ...(token ? { NextToken: token } : {}) }));
      for (const subscription of page.Subscriptions ?? []) if (subscription.Endpoint === queueArn) await this.sns!.send(new UnsubscribeCommand({ SubscriptionArn: subscription.SubscriptionArn! }));
      token = page.NextToken;
    } while (token);
  }

  // -- consuming ------------------------------------------------------------------------------------------
  /** The consumer's identity (what the inbox keys on), the same as every SDK: `<application>.<contract>` for an event, `<application>.<contract>._command` for a command. */
  consumerName(contract: ContractIdentity, command: boolean): string {
    return command ? `${this.applicationName}.${contract.name}._command` : `${this.applicationName}.${contract.name}`;
  }

  async startConsuming(endpoints: ConsumerEndpoint[], settings: ConsumeSettings): Promise<void> {
    if (!this.sqs || !this.started) throw new StartupError("The AWS SNS/SQS transport has not been started.");
    this.retry = settings.retry;
    this.shutdownTimeoutMs = settings.shutdownTimeoutMs;
    const prepared: { endpoint: ConsumerEndpoint; queue: string; url: string; parkingUrl: string }[] = [];
    try {
      // Phase 1 verifies or creates every queue, so a missing one fails startup before any handler runs; phase 2 starts receiving.
      for (const endpoint of endpoints) prepared.push({ endpoint, ...(endpoint.command ? await this.ensureCommandQueues(this.applicationName, endpoint.contract) : await this.ensureQueues(endpoint.contract)) });
    } catch (ex) {
      if (ex instanceof TransportResourceMissingError || ex instanceof RangeError) throw ex;
      throw new StartupError(`AWS SNS/SQS unavailable: ${(ex as Error).message}`, this.isUnreachable(ex), { cause: ex });
    }
    for (const p of prepared) {
      this.workers.push(this.poll(p.endpoint, p.queue, p.url, p.parkingUrl));
      this.log.info(`Consumer started on queue ${p.queue} for contract ${p.endpoint.contract}`);
    }
  }

  /** Stops taking deliveries, lets in-flight handlers finish within the shutdown timeout, then gives the rest back to the queue (they are delivered again). */
  async stopConsuming(): Promise<void> {
    this.stopping = true;
    this.wake();
    this.pollAbort.abort();   // ends a long poll in progress; a message that response held becomes visible again when its visibility timeout ends
    const workers = this.workers;
    this.workers = [];
    if (workers.length) await Promise.allSettled(workers);   // a last long poll, then the drain within the shutdown timeout
  }

  /** One queue's poller. It lives until the transport stops: a failed receive is retried after a pause. */
  private async poll(endpoint: ConsumerEndpoint, queue: string, url: string, parkingUrl: string): Promise<void> {
    const o = this.o;
    const running = new Set<Promise<void>>();
    try {
      while (!this.stopping) {
        const free = o.maxConcurrentCalls - running.size;   // never fetch more than can be handled now
        if (free <= 0) { await Promise.race([...running, this.stopSignal]); continue; }
        const sqs = this.sqs;
        if (!sqs) { this.pollerFailed = true; break; }
        let batch: Message[];
        try {
          const response = await sqs.send(new ReceiveMessageCommand({
            QueueUrl: url, MaxNumberOfMessages: Math.min(10, free), WaitTimeSeconds: o.waitTimeSeconds, VisibilityTimeout: o.visibilityTimeoutSeconds,
            MessageAttributeNames: ["All"], MessageSystemAttributeNames: ["ApproximateReceiveCount"],
          }), { abortSignal: this.pollAbort.signal });
          batch = response.Messages ?? [];
          if (this.stopping) {   // received as the stop began: give them back untouched rather than start new work
            for (const message of batch) await this.abandon({ url, message, released: false });
            break;
          }
          this.lastProblem = 0;
          if (!batch.length && o.waitTimeSeconds === 0) await this.pause(1000);   // short polling returns at once: never a tight request loop
        } catch (ex) {
          if (this.stopping) break;
          this.lastProblem = Date.now();
          if (isDenied(ex) || NO_QUEUE.has(codeOf(ex))) this.log.error(`Cannot receive from ${queue}: ${(ex as Error).message}`);
          else this.log.warn(`Receiving from SQS queue ${queue} failed; trying again shortly: ${(ex as Error).message}`);
          await this.pause(2000);   // never a hot loop
          continue;
        }
        for (const message of batch) {
          const task: Promise<void> = this.onMessage(endpoint, queue, url, parkingUrl, message).finally(() => running.delete(task));
          running.add(task);
        }
      }
    } catch (ex) {
      if (!this.stopping) { this.pollerFailed = true; this.log.error(`The poller of ${queue} stopped: ${(ex as Error).message}`); }
    } finally {
      // Receiving has stopped: let the running handlers finish within the shutdown timeout, then give their messages back.
      if (running.size) {
        let timer: NodeJS.Timeout | undefined;
        const timedOut = await Promise.race([Promise.allSettled([...running]).then(() => false), new Promise<boolean>((r) => { timer = setTimeout(() => r(true), this.shutdownTimeoutMs); })]);
        clearTimeout(timer);
        if (timedOut) {
          this.log.warn(`Shutdown timeout: ${running.size} handler(s) still running on ${queue}; their messages are released to be delivered again`);
          for (const d of [...this.inflight].filter((x) => x.url === url)) await this.abandon(d);
        }
      }
    }
  }

  private async pause(ms: number): Promise<void> {
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([this.stopSignal, new Promise<void>((r) => { timer = setTimeout(r, ms); })]);
    clearTimeout(timer);
  }

  private readHeaders(message: Message): Record<string, string> | undefined {
    const text = message.MessageAttributes?.[HEADERS_ATTRIBUTE]?.StringValue;
    if (!text) return undefined;
    let data: unknown;
    try { data = JSON.parse(text); } catch { return undefined; }
    if (typeof data !== "object" || data === null || Array.isArray(data)) return undefined;
    const out: Record<string, string> = {};
    for (const [k, v] of Object.entries(data)) if (v !== null && v !== undefined) out[k] = String(v);
    return out;
  }

  private async onMessage(endpoint: ConsumerEndpoint, queue: string, url: string, parkingUrl: string, message: Message): Promise<void> {
    const delivery: Delivery = { url, message, released: false };
    let done = false;
    let finish: () => void = () => {};
    const finished = new Promise<void>((r) => { finish = r; });
    let extender: Promise<void> | undefined;
    try {
      const headers = this.readHeaders(message);
      if (headers === undefined || headers[H.messageId] === undefined) {
        // Not a PolyTransit message (raw delivery off, or someone wrote to the queue): never handled, never lost, never looped.
        this.stats.unrecognized++;
        this.log.warn(`SQS message ${message.MessageId} on ${queue} has no PolyTransit headers; parking it`);
        await this.park(url, parkingUrl, message, {}, "unrecognized", "no polytransit-headers attribute (is RawMessageDelivery on?)");
        return;
      }
      this.inflight.add(delivery);
      extender = this.extendVisibility(delivery, () => done, finished);
      const inbound: InboundTransportMessage = { body: Buffer.from(message.Body ?? "", "utf8"), headers, messageId: headers[H.messageId] };
      const result = await endpoint.handler.handle(inbound);
      done = true;
      finish();
      if (delivery.released) return;   // the shutdown timeout gave this message back; another worker has it now
      await this.settle(url, parkingUrl, message, headers, result, queue);
      this.stats.settled[result.disposition] = (this.stats.settled[result.disposition] ?? 0) + 1;   // only a settlement SQS accepted
      if (["invalid", "fault", "discard"].includes(result.disposition) && endpoint.handler.notifyFailure) {
        try { await endpoint.handler.notifyFailure(inbound, result); } catch (ex) { this.log.warn(`Could not notify the handler of a failed delivery: ${(ex as Error).message}`); }
      }
    } catch (ex) {
      // Includes a lost connection mid-flight: SQS delivers it again. Pause so a broken dependency cannot cause a hot redelivery loop.
      this.log.error(`Failed to complete a delivery from ${queue}; it will be delivered again: ${(ex as Error).message}`);
      done = true;
      finish();
      if (!delivery.released) await this.abandon(delivery);
      await this.pause(1000);
    } finally {
      done = true;
      finish();
      this.inflight.delete(delivery);
      await extender;
    }
  }

  /** SQS has no lock renewal: while the handler runs, the visibility timeout is pushed forward at half its length, up to `maxVisibilityExtensionSeconds`. */
  private async extendVisibility(delivery: Delivery, isDone: () => boolean, finished: Promise<void>): Promise<void> {
    const o = this.o;
    const every = Math.max(1000, o.visibilityTimeoutSeconds * 500);
    const startedAt = Date.now();
    for (;;) {
      let timer: NodeJS.Timeout | undefined;
      await Promise.race([finished, new Promise<void>((r) => { timer = setTimeout(r, every); })]);   // wakes the moment the handler finishes
      clearTimeout(timer);
      if (isDone() || delivery.released || Date.now() - startedAt >= o.maxVisibilityExtensionSeconds * 1000) return;   // finished, or the handler outlived the allowance: the message becomes visible and is delivered again
      try {
        await this.sqs!.send(new ChangeMessageVisibilityCommand({ QueueUrl: delivery.url, ReceiptHandle: delivery.message.ReceiptHandle!, VisibilityTimeout: o.visibilityTimeoutSeconds }));
        this.stats.visibilityExtended++;
      } catch (ex) {   // a throttle or a blip must not end the extension: the next tick tries again
        if (["ReceiptHandleIsInvalid", "MessageNotInflight", "InvalidParameterValue"].includes(codeOf(ex))) {
          this.log.warn(`The visibility of a message on ${delivery.url} can no longer be extended (it was already released or deleted): ${(ex as Error).message}`);
          return;
        }
        this.log.warn(`Could not extend the visibility of a message on ${delivery.url}; trying again: ${(ex as Error).message}`);
      }
    }
  }

  private async delete(url: string, message: Message): Promise<void> {
    await this.sqs!.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: message.ReceiptHandle! }));
  }

  /** Makes the message visible now, so another worker gets it now, not when the visibility timeout ends. */
  private async abandon(delivery: Delivery): Promise<void> {
    delivery.released = true;
    try {
      await this.sqs!.send(new ChangeMessageVisibilityCommand({ QueueUrl: delivery.url, ReceiptHandle: delivery.message.ReceiptHandle!, VisibilityTimeout: 0 }));
      this.stats.abandoned++;
    } catch {
      this.log.info("Could not release a delivery (its visibility has probably ended); SQS delivers it again");
    }
  }

  private async settle(url: string, parkingUrl: string, message: Message, headers: Record<string, string>, result: InboundResult, queue: string): Promise<void> {
    switch (result.disposition) {
      case "ack":
      case "discard":
        await this.delete(url, message);
        return;
      case "retry": {
        // Wait in SQS, not here: a copy with the new attempt count becomes visible after the delay, then the original is deleted.
        const failed = readRetryCount(headers) + 1;
        await this.redeliver(url, message, { ...headers, [H.retryCount]: String(failed), [H.retryReason]: result.reason ?? "consumer failed", [H.retryTimestamp]: utcNow() }, this.retry.delayMs(failed) / 1000);
        await this.delete(url, message);
        return;
      }
      case "defer": {
        const delay = this.retry.delayMs(Math.max(1, readRetryCount(headers))) / 1000;
        await this.redeliver(url, message, { ...headers, [H.retryReason]: result.reason ?? "deferred" }, delay > 0 ? delay : 1);
        await this.delete(url, message);
        return;
      }
      case "invalid": {
        const errors = JSON.stringify(result.errors.map((e) => ({ path: e.path, message: e.message })));
        await this.park(url, parkingUrl, message, { ...headers, [H.invalidErrors]: errors, [H.invalidTimestamp]: utcNow(), [H.invalidConsumer]: this.applicationName }, "invalid", result.reason ?? "invalid message");
        this.log.warn(`Invalid message parked on ${queue}: ${result.reason}`);
        return;
      }
      case "fault":
        await this.park(url, parkingUrl, message, { ...headers, [H.errorTimestamp]: utcNow(), [H.errorConsumer]: this.applicationName }, "fault", result.reason ?? "consumer failed");
        this.log.error(`Message parked on ${queue} after repeated consumer failures: ${result.reason}`);
        return;
    }
  }

  /** A copy of the delivery that becomes visible after `delaySeconds` (SQS allows at most 15 minutes of delivery delay; a longer delay is shortened to it). */
  private async redeliver(url: string, original: Message, headers: Record<string, string>, delaySeconds: number): Promise<void> {
    await this.sqs!.send(new SendMessageCommand({
      QueueUrl: url, MessageBody: original.Body!, DelaySeconds: Math.min(Math.max(Math.ceil(delaySeconds), 0), 900), MessageAttributes: { [HEADERS_ATTRIBUTE]: stringAttribute(JSON.stringify(headers)) },
    }));
  }

  /** Moves the message to the parking queue with the reason and diagnostics, then deletes it: written first, so a crash in between duplicates it rather than losing it. */
  private async park(url: string, parkingUrl: string, original: Message, headers: Record<string, string>, reason: string, why: string): Promise<void> {
    const attributes: Record<string, { DataType: string; StringValue: string }> = { [PARKED_REASON_ATTRIBUTE]: stringAttribute(reason), [PARKED_DETAIL_ATTRIBUTE]: stringAttribute(detail(why)) };
    const kept = original.MessageAttributes?.[HEADERS_ATTRIBUTE]?.StringValue;   // a foreign writer's binary or empty attribute is not carried over
    if (Object.keys(headers).length) attributes[HEADERS_ATTRIBUTE] = stringAttribute(JSON.stringify(headers));
    else if (kept) attributes[HEADERS_ATTRIBUTE] = stringAttribute(kept);
    await this.sqs!.send(new SendMessageCommand({ QueueUrl: parkingUrl, MessageBody: original.Body!, MessageAttributes: attributes }));
    await this.delete(url, original);
  }
}

export { AwsFailedMessageAdmin, type InspectOptions, type ReplayOptions, type ReplayReport } from "./aws-sns-sqs-admin.js";
