import { randomUUID } from "node:crypto";
import amqp from "amqplib";
import type { ConfirmChannel, ConsumeMessage, RecoveringChannelModel } from "amqplib";
import { ContractIdentity, SchemaValidator, type Contract } from "./contracts.js";
import { H, PROTOCOL_VERSION } from "./envelope.js";
import { ContractValidationError, StartupError, TransportUnavailableError } from "./errors.js";
import { ConsumerPipeline, readRetryCount, type Handler } from "./pipeline.js";
import { RegistryClient } from "./registry.js";
import * as topology from "./topology.js";

export interface MessagingOptions {
  applicationName: string;
  registryUrl: string;
  amqpUrl: string;
  /** Unacknowledged deliveries per channel. Default 16. */
  prefetch?: number;
  /** Total delivery attempts before the error queue. Default 5. */
  maxConsumerAttempts?: number;
  /** Drop failing messages instead of retrying them. Default false. */
  discardOnFailure?: boolean;
  /** Window (ms) in which an unreachable registry or broker is retried at startup. Default 0 (fail fast). */
  startupRetryTimeoutMs?: number;
  /** How long stop() waits for in-flight handlers (ms). Default 30000. */
  shutdownTimeoutMs?: number;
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
  private readonly o: Required<Omit<MessagingOptions, "logger">>;
  private readonly log: Logger;
  private readonly pubs = new Map<string, ContractIdentity>();
  private readonly cons: { identity: ContractIdentity; handler: Handler }[] = [];
  private readonly contracts = new Map<string, Contract>();
  private connection?: RecoveringChannelModel;
  private channel?: ConfirmChannel;
  private connected = false;
  private stopping = false;
  private started = false;
  private readonly inflight = new Set<Promise<void>>();
  private readonly consumerTags: string[] = [];

  constructor(options: MessagingOptions) {
    if (!options.applicationName?.trim()) throw new Error("applicationName is required");
    this.applicationName = options.applicationName;
    this.log = options.logger ?? silent;
    this.o = {
      applicationName: options.applicationName,
      registryUrl: options.registryUrl,
      amqpUrl: options.amqpUrl,
      prefetch: options.prefetch ?? 16,
      maxConsumerAttempts: options.maxConsumerAttempts ?? 5,
      discardOnFailure: options.discardOnFailure ?? false,
      startupRetryTimeoutMs: options.startupRetryTimeoutMs ?? 0,
      shutdownTimeoutMs: options.shutdownTimeoutMs ?? 30_000,
      networkRecoveryIntervalMs: options.networkRecoveryIntervalMs ?? 1_000,
    };
  }

  // -- declaration -----------------------------------------------------------------------------------------
  publishes(contract: string): void {
    const id = ContractIdentity.parse(contract);
    const existing = this.pubs.get(id.name);
    if (existing && !existing.equals(id)) throw new Error(`${id.name} is already registered for publishing as version ${existing.version}.`);
    this.pubs.set(id.name, id);
  }

  consumes(contract: string, handler: Handler): void {
    const id = ContractIdentity.parse(contract);
    if (this.cons.some((c) => c.identity.name === id.name)) throw new Error(`${id.name} already has a consumer in this application.`);
    this.cons.push({ identity: id, handler });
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
    const wanted = new Map<string, ContractIdentity>();
    for (const id of [...this.pubs.values(), ...this.cons.map((c) => c.identity)]) wanted.set(id.toString(), id);

    const registry = new RegistryClient(this.o.registryUrl);
    const problems: string[] = [];
    let transient = false;
    for (const [key, id] of [...wanted].sort(([a], [b]) => a.localeCompare(b))) {
      if (this.contracts.has(key)) continue;
      try {
        const body = await registry.get(id);
        this.contracts.set(key, { identity: id, hash: body.hash, validator: new SchemaValidator(body.schema) });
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
    this.log.info(`Messaging runtime ready (${this.contracts.size} contract(s))`);
  }

  /** Runs after every successful (re)connect: recreate the channel, topology and consumers. */
  private async setup(model: { createConfirmChannel(): Promise<ConfirmChannel> }): Promise<void> {
    const ch = await model.createConfirmChannel();
    ch.on("error", (e: Error) => this.log.warn(`RabbitMQ channel error: ${e.message}`));
    await ch.prefetch(this.o.prefetch);
    for (const id of this.pubs.values()) await ch.assertExchange(topology.exchangeName(id.name), "fanout", { durable: true });
    this.consumerTags.length = 0;
    for (const { identity, handler } of this.cons) await this.startConsumer(ch, identity, handler);
    this.channel = ch;
    this.connected = true;
  }

  private async startConsumer(ch: ConfirmChannel, identity: ContractIdentity, handler: Handler): Promise<void> {
    const exchange = topology.exchangeName(identity.name);
    const queue = topology.queueName(this.o.applicationName, identity.name);
    await ch.assertExchange(exchange, "fanout", { durable: true });
    for (const q of [queue, topology.invalidQueueName(queue), topology.errorQueueName(queue)]) await ch.assertQueue(q, { durable: true });
    await ch.bindQueue(queue, exchange, "");

    const pipeline = new ConsumerPipeline(
      this.contracts.get(identity.toString())!, handler, this.o.maxConsumerAttempts, this.o.discardOnFailure,
      (level, msg) => this.log[level](msg),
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
          await this.republish(ch, topology.invalidQueueName(queue), msg, {
            [H.invalidReason]: result.reason ?? "invalid message",
            [H.invalidErrors]: JSON.stringify(result.errors.map((e) => ({ path: e.path, message: e.message }))),
            [H.invalidTimestamp]: utcNow(),
            [H.invalidConsumer]: this.o.applicationName,
          });
          ch.ack(msg);
          break;
        case "retry":
          await this.republish(ch, queue, msg, { [H.retryCount]: String(readRetryCount(headers) + 1) });
          ch.ack(msg);
          break;
        case "fault":
          await this.republish(ch, topology.errorQueueName(queue), msg, {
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
      try {
        ch.nack(msg, false, true);
      } catch {
        /* channel closed */
      }
    }
  }

  private republish(ch: ConfirmChannel, queue: string, original: ConsumeMessage, extra: Record<string, string>): Promise<void> {
    const p = original.properties;
    return new Promise((resolve, reject) => {
      ch.sendToQueue(
        queue, original.content,
        { contentType: p.contentType, messageId: p.messageId, persistent: true, headers: { ...p.headers, ...extra } },
        (err) => (err ? reject(err) : resolve()),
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
  async publish(contractName: string, payload: unknown, opts: { correlationId?: string; causationId?: string } = {}): Promise<string> {
    const ch = this.channel;
    if (!this.isReady || !ch) throw new TransportUnavailableError("Cannot publish: messaging is not ready (not started, or the broker connection is down).");
    const identity = this.pubs.get(contractName);
    if (!identity) throw new Error(`${contractName} is not declared for publishing. Call publishes('${contractName}:<version>').`);

    // Validate exactly the JSON that will be sent.
    const payloadJson = JSON.stringify(payload);
    if (payloadJson === undefined) throw new Error("payload is not JSON-serializable");
    const parsed = JSON.parse(payloadJson);
    const errors = this.contracts.get(identity.toString())!.validator.validate(parsed);
    if (errors.length) {
      this.log.warn(`Contract validation failed for ${identity} (${errors.length} error(s)); message not published`);
      throw new ContractValidationError(identity.toString(), errors);
    }

    const messageId = randomUUID();
    const envelope = {
      messageId, messageType: identity.name, contractVersion: identity.version, timestamp: utcNow(),
      correlationId: opts.correlationId ?? null, causationId: opts.causationId ?? null,
      source: this.o.applicationName, payload: parsed,
    };
    const headers: Record<string, string> = {
      [H.messageId]: messageId, [H.messageType]: identity.name, [H.contractVersion]: identity.version,
      [H.protocol]: PROTOCOL_VERSION, [H.source]: this.o.applicationName,
    };
    if (opts.correlationId) headers[H.correlationId] = opts.correlationId;
    if (opts.causationId) headers[H.causationId] = opts.causationId;

    try {
      await new Promise<void>((resolve, reject) => {
        ch.publish(
          topology.exchangeName(identity.name), "", Buffer.from(JSON.stringify(envelope), "utf8"),
          { contentType: "application/json", messageId, persistent: true, headers },
          (err) => (err ? reject(err) : resolve()),
        );
      });
    } catch (ex) {
      throw new TransportUnavailableError(`Publish failed: ${(ex as Error).message}`, { cause: ex });
    }
    this.log.info(`Published message ${messageId} for contract ${identity}`);
    return messageId;
  }
}
