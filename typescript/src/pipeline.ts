import type { Contract } from "./contracts.js";
import type { ContractIdentity } from "./contracts.js";
import { H, readEnvelope } from "./envelope.js";
import type { ValidationError } from "./errors.js";

export type Disposition = "ack" | "invalid" | "retry" | "discard" | "fault";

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
}

export type Handler<T = any> = (ctx: MessageContext<T>) => Promise<void> | void;

export function readRetryCount(headers: Record<string, string>): number {
  const raw = headers[H.retryCount];
  if (raw === undefined || !/^[+-]?\d+$/.test(raw.trim())) return 0;
  const n = Number.parseInt(raw, 10);
  return n >= 0 ? n : 0;
}

/** Protocol -> envelope -> contract identity -> payload validation -> handler (protocol section 6). */
export class ConsumerPipeline {
  constructor(
    private readonly contract: Contract,
    private readonly handler: Handler,
    private readonly maxAttempts = 5,
    private readonly discardOnFailure = false,
    private readonly log: (level: "warn" | "error", msg: string) => void = () => {},
  ) {}

  async handle(body: Uint8Array, headers: Record<string, string>): Promise<InboundResult> {
    const read = readEnvelope(body, headers);
    if (!read.envelope) return this.invalid(read.reason ?? "invalid envelope", read.errors);
    const env = read.envelope;
    if (!env.contract.equals(this.contract.identity))
      return this.invalid(`Unknown contract ${env.contract}; this consumer handles ${this.contract.identity}.`);
    const errors = this.contract.validator.validate(env.payload);
    if (errors.length) return this.invalid(`Payload failed validation against ${this.contract.identity}.`, errors);

    try {
      await this.handler({
        payload: env.payload, messageId: env.messageId, contract: env.contract, timestamp: env.timestamp,
        source: env.source, correlationId: env.correlationId, causationId: env.causationId,
      });
      return { disposition: "ack", errors: [] };
    } catch (ex) {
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
