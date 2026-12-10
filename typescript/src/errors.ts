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

/**
 * A queue already exists with settings that differ from the configured queue policy. The SDK never deletes or alters a queue (docs/topology.md).
 * Not transient: startup does not retry it.
 */
export class TopologyConflictError extends StartupError {
  constructor(readonly queue: string, readonly requested: string, detail = "", waitQueue = false, options?: { cause?: unknown }) {
    const suffix = detail ? ` (${detail})` : "";
    super(
      waitQueue
        ? `Retry wait queue '${queue}' already exists with different settings than PolyTransit declares${suffix}. PolyTransit never deletes or changes an existing queue; ` +
            "once the wait queue is empty, delete it yourself and restart (see docs/topology.md)."
        : `Queue '${queue}' already exists with settings that differ from what the configured '${requested}' queue policy declares (a different queue type or other arguments)${suffix}. ` +
            "PolyTransit never deletes or changes an existing queue. Either configure the queue type it already has, or migrate the queue yourself " +
            "(create a new queue, shovel the messages across, then delete the old one); see docs/topology.md.",
      false,
      options,
    );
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

/** No response arrived within the timeout. Says nothing about whether the handler ran (docs/request-response.md). */
export class RequestTimeoutError extends PolyTransitError {}

/** The responder answered with an error: `code` is `handler-failed`, `invalid-request` or an application code. */
export class RequestFailedError extends PolyTransitError {
  constructor(readonly code: string, readonly reason: string, options?: ErrorOptions) {
    super(`Request failed (${code}): ${reason}`, options);
  }
}

/** A reply for this request arrived but is not a valid response (not well formed, wrong contract, or failed its schema). */
export class InvalidResponseError extends PolyTransitError {}

/** Thrown by a handler wrapper when the message itself is unusable and would fail identically on every attempt: it goes straight to the invalid queue. */
export class InvalidMessageError extends PolyTransitError {}

/** Length in Unicode code points, the unit of the 1024-character failure message limit in every SDK (not UTF-16 units). */
export const codePointLength = (s: string): number => { let n = 0; for (const _ of s) n++; return n; };

const FAILURE_CODE = /^[a-z][a-z0-9-]{0,63}$/;
export const RESERVED_FAILURE_CODES = ["handler-failed", "invalid-request"] as const;

/**
 * Throw from a request handler to reject the request on purpose: the caller gets a failed response with this `code` and `message` at
 * once, and nothing is retried. `code` is lower-case words joined by '-'; `handler-failed` and `invalid-request` are reserved.
 */
export class RequestFailure extends PolyTransitError {
  readonly reason: string;
  constructor(readonly code: string, message = "") {
    if (!FAILURE_CODE.test(code ?? "") || (RESERVED_FAILURE_CODES as readonly string[]).includes(code))
      throw new Error(`'${code}' is not a usable failure code: lower-case letters, digits and '-', starting with a letter, up to 64; ${RESERVED_FAILURE_CODES.join(" and ")} are reserved.`);
    if (codePointLength(message) > 1024) throw new Error("message is longer than 1024 characters");
    super(message || code);
    this.reason = message || code;
  }
}
