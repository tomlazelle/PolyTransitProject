import type { Contract } from "./contracts.js";
import type { ContractIdentity } from "./contracts.js";
import { H, readEnvelope } from "./envelope.js";
import { InvalidMessageError, type ValidationError } from "./errors.js";
import type { InboxGuard } from "./inbox.js";
import * as telemetry from "./telemetry.js";

/** "defer": another worker holds the message; wait and redeliver without counting an attempt. */
export type Disposition = "ack" | "invalid" | "retry" | "defer" | "discard" | "fault";

export interface InboundResult {
  disposition: Disposition;
  reason?: string;
  errors: ValidationError[];
}

/** What a handler receives. `payload` is the validated JSON payload. */
export interface MessageContext<T = any> {
  payload: T;
  messageId: string;
  contract: ContractIdentity;
  timestamp: Date;
  source: string;
  correlationId: string | null;
  causationId: string | null;
  /** The transport headers of the inbound message. */
  headers: Record<string, string>;
}

export type Handler<T = any> = (ctx: MessageContext<T>) => Promise<void> | void;

export function readRetryCount(headers: Record<string, string>): number {
  const raw = headers[H.retryCount];
  if (raw === undefined || !/^[+-]?\d+$/.test(raw.trim())) return 0;
  const n = Number.parseInt(raw, 10);
  return n >= 0 ? n : 0;
}

/** Other versions of the consumed contract this consumer was explicitly configured to accept (docs/contract-refresh.md). */
export interface AcceptedVersions {
  /** The loaded contract, or undefined. */
  lookup(identity: ContractIdentity): Contract | undefined;
  /** True when `identity` was configured but may not be loaded yet. */
  isConfigured(identity: ContractIdentity): boolean;
  /** Ask for a background refresh of a configured contract that is not loaded. */
  nudge(identity: ContractIdentity): void;
}

/** Protocol -> envelope -> contract identity -> payload validation -> handler (protocol section 6). */
export class ConsumerPipeline {
  constructor(
    private readonly contract: Contract,
    private readonly handler: Handler,
    private readonly maxAttempts = 5,
    private readonly discardOnFailure = false,
    private readonly log: (level: "warn" | "error", msg: string) => void = () => {},
    private readonly inbox?: InboxGuard,
    private readonly consumerKey = "",
    private readonly accepted?: AcceptedVersions,
    private readonly tracing = true,
    private readonly messagingSystem = "rabbitmq",
  ) {}

  async handle(body: Uint8Array, headers: Record<string, string>): Promise<InboundResult> {
    return telemetry.withProcessSpan(this.tracing, headers, async (span) => {
      const result = await this.process(body, headers, span);
      telemetry.setOutcome(span, result.disposition);
      return result;
    }, this.messagingSystem);
  }

  private async process(body: Uint8Array, headers: Record<string, string>, span: Parameters<typeof telemetry.describeProcess>[0]): Promise<InboundResult> {
    const read = readEnvelope(body, headers);
    if (!read.envelope) return this.invalid(read.reason ?? "invalid envelope", read.errors);
    const env = read.envelope;
    telemetry.describeProcess(span, env.contract, this.consumerKey, env.messageId, env.correlationId, env.causationId, readRetryCount(headers) + 1);
    let contract = this.contract;
    if (!env.contract.equals(contract.identity)) {
      const other = this.accepted?.lookup(env.contract);
      if (!other) {
        if (this.accepted?.isConfigured(env.contract)) {
          // Expected but not loaded yet: not the sender's fault, so it must not be dropped as invalid. It is retried (and ends in
          // the error queue, not lost, if the contract never arrives).
          this.accepted.nudge(env.contract);
          this.log("warn", `Contract ${env.contract} is configured but not loaded yet; message ${env.messageId} will be retried`);
          const attempt = readRetryCount(headers) + 1;
          return { disposition: attempt >= this.maxAttempts ? "fault" : "retry", reason: `Contract ${env.contract} is not loaded yet.`, errors: [] };
        }
        return this.invalid(`Unknown contract ${env.contract}; this consumer handles ${this.contract.identity}.`);
      }
      contract = other;
    }
    const errors = contract.validator.validate(env.payload);
    if (errors.length) return this.invalid(`Payload failed validation against ${contract.identity}.`, errors);

    let token: string | undefined;
    const key = env.messageId.toLowerCase();   // one spelling per message id
    try {
      if (this.inbox) {
        await this.inbox.purgeIfDue();
        this.inbox.register(this.consumerKey);
        const claim = await this.inbox.store.tryBegin(this.consumerKey, key, this.inbox.leaseMs);
        if (claim.result === "duplicate") {
          this.log("warn", `Message ${key} (${env.contract}) was already processed by ${this.consumerKey}; acknowledged without running the handler`);
          return { disposition: "ack", errors: [] };
        }
        // Another worker holds it. Look again later without spending an attempt: a crashed worker's lease can outlast the whole
        // retry budget, and the message must not reach the error queue for that.
        if (claim.result === "in-progress") return { disposition: "defer", reason: "Being processed by another worker.", errors: [] };
        token = claim.token;
      }
      await telemetry.runInMessageScope({ messageId: env.messageId, correlationId: env.correlationId, causationId: env.causationId }, () =>
        telemetry.withHandlerSpan(this.tracing, env.contract, async () => {
          await this.handler({
            payload: env.payload, messageId: env.messageId, contract: env.contract, timestamp: env.timestamp,
            source: env.source, correlationId: env.correlationId, causationId: env.causationId, headers,
          });
        }));
      if (token) await this.inbox!.store.complete(this.consumerKey, key);
      return { disposition: "ack", errors: [] };
    } catch (ex) {
      if (token) await this.inbox!.store.abandon(this.consumerKey, key, token).catch(() => this.log("warn", `Could not release the inbox claim for ${key}; it expires with the lease`));
      if (ex instanceof InvalidMessageError) return this.invalid(ex.message);   // unusable and always will be: no retries
      const attempt = readRetryCount(headers) + 1;
      const disposition: Disposition = this.discardOnFailure ? "discard" : attempt >= this.maxAttempts ? "fault" : "retry";
      this.log("error", `Consumer failed for message ${env.messageId} (${env.contract}), attempt ${attempt} of ${this.maxAttempts}: ${disposition}`);
      return { disposition, reason: `Consumer threw ${(ex as Error)?.name ?? "Error"} on attempt ${attempt}.`, errors: [] };
    }
  }

  private invalid(reason: string, errors?: ValidationError[]): InboundResult {
    this.log("warn", `Invalid message received for ${this.contract.identity}: ${reason}`);
    return { disposition: "invalid", reason, errors: errors?.length ? errors : [{ path: "$", message: reason }] };
  }
}
