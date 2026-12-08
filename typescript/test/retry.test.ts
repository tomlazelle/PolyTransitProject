// Runs conformance/retry against this SDK's RetrySchedule.
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { RetrySchedule } from "../src/retry.js";

const dir = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "conformance", "retry");
const files = readdirSync(dir).filter((f) => f.endsWith(".json")).sort();

describe("conformance: retry", () => {
  it("suite is not empty", () => expect(files.length).toBeGreaterThanOrEqual(5));

  it.each(files)("%s", (file) => {
    const c = JSON.parse(readFileSync(join(dir, file), "utf8"));
    const g = c.config;
    const s = new RetrySchedule(g.maxAttempts, g.initialDelaySeconds, g.maxDelaySeconds, g.backoffFactor, g.jitter);
    for (const step of c.plan) {
      if (step.action === "error-queue") continue;
      expect(s.baseDelayMs(step.failedAttempt)).toBe(step.delayMs);
      if (step.jitteredDelayMs) {
        expect(s.delayMs(step.failedAttempt, () => 0.1)).toBe(step.jitteredDelayMs["random<0.5"]);
        expect(s.delayMs(step.failedAttempt, () => 0.9)).toBe(step.jitteredDelayMs["random>=0.5"]);
      }
    }
    expect(s.tiers()).toEqual(c.tiersMs);
  });

  it("rejects invalid settings", () => {
    expect(() => new RetrySchedule(0, 1, 2, 2, false)).toThrow(RangeError);
    expect(() => new RetrySchedule(5, 2, 1, 2, false)).toThrow(RangeError);
  });
});
