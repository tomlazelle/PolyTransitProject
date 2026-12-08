/** Retry schedule (docs/adr/001-delayed-retry-topology.md). Pure and identical across SDKs; see conformance/retry. */
export class RetrySchedule {
  constructor(
    readonly maxAttempts: number,
    readonly initialDelaySeconds: number,
    readonly maxDelaySeconds: number,
    readonly backoffFactor: number,
    readonly jitter: boolean,
  ) {
    if (!(maxAttempts >= 1)) throw new RangeError("maxAttempts must be at least 1");
    if (initialDelaySeconds < 0) throw new RangeError("initialDelaySeconds must not be negative");
    if (initialDelaySeconds > 0 && maxDelaySeconds < initialDelaySeconds) throw new RangeError("maxDelaySeconds must be at least the initial delay");
    if (!(backoffFactor >= 1)) throw new RangeError("backoffFactor must be at least 1");
  }

  get isImmediate(): boolean {
    return this.initialDelaySeconds === 0;
  }

  /** delay(n) = min(max, round(initial * factor^(n-1))) ms, n = failed attempt (1-based); rounding is half-up. */
  baseDelayMs(failedAttempt: number): number {
    if (this.isImmediate) return 0;
    const raw = this.initialDelaySeconds * 1000 * this.backoffFactor ** (failedAttempt - 1);
    return Math.max(1, Math.floor(Math.min(raw, this.maxDelaySeconds * 1000) + 0.5));
  }

  /** With jitter, the delay or half of it (random < 0.5 picks the full delay). */
  delayMs(failedAttempt: number, random: () => number = Math.random): number {
    const base = this.baseDelayMs(failedAttempt);
    if (!this.jitter || this.isImmediate) return base;
    return random() < 0.5 ? base : Math.max(1, Math.floor(base / 2));
  }

  /** Every delay this schedule can produce: the wait queues a consumer must declare. */
  tiers(): number[] {
    if (this.isImmediate) return [];
    const out = new Set<number>();
    for (let a = 1; a < this.maxAttempts; a++) {
      const d = this.baseDelayMs(a);
      out.add(d);
      if (this.jitter) out.add(Math.max(1, Math.floor(d / 2)));
    }
    return [...out].sort((x, y) => x - y);
  }
}
