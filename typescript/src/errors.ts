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
