export interface ValidationError {
  path: string;
  message: string;
}

export class PolyTransitError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** A payload did not satisfy its contract; nothing was published. */
export class ContractValidationError extends PolyTransitError {
  constructor(public readonly contract: string, public readonly errors: ValidationError[]) {
    super(`Payload failed validation against ${contract}: ${errors.map((e) => `${e.path}: ${e.message}`).join("; ")}`);
  }
}

/** Startup failed (missing contract, registry or broker unavailable, invalid schema). */
export class StartupError extends PolyTransitError {
  constructor(message: string, public readonly transient = false, options?: { cause?: unknown }) {
    super(message, options);
  }
}

/** The broker is not reachable right now. */
export class TransportUnavailableError extends PolyTransitError {}

// What publish() can tell you (docs/delivery-semantics.md). Resolving means the broker CONFIRMED the message: it holds it
// durably. That is not the same as a consumer having processed it.
//
//   resolves                        confirmed
//   ContractValidationError         not sent (payload failed the contract)
//   TransportUnavailableError       not sent (broker connection is down); safe to retry, no duplicate risk
//   PublishRejectedError            sent, broker refused it (nack); not confirmed
//   UnroutableMessageError          confirmed, but no queue was bound (only with failOnUnroutable: true)
//   PublishOutcomeUnknownError      sent, but no confirm arrived (timeout / connection lost); may or may not exist
//   AbortError (AbortSignal)        before the send: not sent. While waiting for the confirm: outcome unknown.

/** The broker negatively acknowledged the message (it could not take responsibility for it). */
export class PublishRejectedError extends PolyTransitError {}

/** The broker confirmed the message but routed it to no queue (nobody is subscribed), and failOnUnroutable is on. */
export class UnroutableMessageError extends PolyTransitError {}

/**
 * A command was sent to an endpoint whose command queue does not exist (no worker of that application has ever started). Always thrown
 * for commands; nothing was delivered (docs/commands.md).
 */
export class EndpointNotFoundError extends UnroutableMessageError {
  constructor(readonly endpoint: string, message: string, options?: ErrorOptions) {
    super(message, options);
  }
}

/**
 * The message was sent but the broker's answer never arrived. It may or may not be on the broker. Retrying can produce a
 * duplicate, so consumers must tolerate redelivery (deduplicate on the envelope's messageId). Extends
 * TransportUnavailableError so existing handling for an unavailable broker keeps working.
 */
export class PublishOutcomeUnknownError extends TransportUnavailableError {}
