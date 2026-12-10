// PT-404: the generated TypeScript models (conformance/codegen/golden/typescript) against the shared fixtures. The interfaces
// erase at runtime, so the compiler does the checking: this file only type-checks when the generated types have the right
// names, optionality, nullability and enum values, and the test then proves the typed literals equal the shared payloads.
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { type AllConstructs, AllConstructsContract } from "../../conformance/codegen/golden/typescript/all-constructs.js";
import { type MultiVersionV2_0, MultiVersionV2_0Contract } from "../../conformance/codegen/golden/typescript/multi-version-v2-0.js";
import type { OpenObject } from "../../conformance/codegen/golden/typescript/open-object.js";

const fixture = (name: string) =>
  JSON.parse(readFileSync(fileURLToPath(new URL(`../../conformance/codegen/roundtrip/${name}.json`, import.meta.url)), "utf8"));

describe("generated TypeScript models", () => {
  it("a typed literal equals the shared payload (every property, in its generated type)", () => {
    const full: AllConstructs = {
      id: "6f1c2b0e-3b0a-4d57-9d51-0f3a1c2b3d4e", name: "Full", count: 7, bigCount: 9007199254740991, amount: 12.5, active: true,
      status: "in-progress", createdAt: "2026-03-04T05:06:07Z", deletedAt: "2026-03-05T05:06:07.5Z", tags: ["a", "b"],
      lines: [{ sku: "A-1", quantity: 2, unitPrice: 3.25 }, { sku: "B-2", quantity: 1 }],
      grid: [[1, 2], [3]], note: "hello", score: 0.5, priority: "high", "order-ref": "R-9", class: "x", snake_case_name: "y",
    };
    const minimal: AllConstructs = {
      id: "6f1c2b0e-3b0a-4d57-9d51-0f3a1c2b3d4f", name: "Minimal", count: 0,
      bigCount: -1, amount: 0, active: false, status: "pending", createdAt: "2026-03-04T05:06:07+02:00", deletedAt: null,
      tags: [], lines: [{ sku: "C-3", quantity: 1 }],
    };
    expect([full, minimal]).toEqual(fixture("all-constructs").payloads);
  });

  it("optionality, nullability, enums and unknown properties are enforced by the compiler", () => {
    const base = { id: "i", name: "n", count: 0, bigCount: 0, amount: 0, active: true, createdAt: "t", tags: [], lines: [] } as const;
    // @ts-expect-error a required property is missing (deletedAt)
    const missing: AllConstructs = { ...base, status: "done" };
    // @ts-expect-error "cancelled" is not in the enum
    const badEnum: AllConstructs = { ...base, status: "cancelled", deletedAt: null };
    // @ts-expect-error deletedAt is required and may be null, but not undefined
    const undef: AllConstructs = { ...base, status: "done", deletedAt: undefined };
    // @ts-expect-error additionalProperties is false
    const extra: AllConstructs = { ...base, status: "done", deletedAt: null, surprise: 1 };
    const ok: AllConstructs = { ...base, status: "done", deletedAt: null, score: null };
    expect([missing, badEnum, undef, extra].length).toBe(4);
    expect(ok.score).toBeNull();
  });

  it("open objects allow other properties and carry the contract identity", () => {
    const open: OpenObject = { id: "i", detail: { source: "s" } };
    expect(open.detail?.source).toBe("s");
    expect(AllConstructsContract).toEqual({ name: "codegen.all-constructs", version: "1.0" });
    const v2: MultiVersionV2_0 = fixture("multi-version-2.0").payloads[0];
    expect(MultiVersionV2_0Contract.version).toBe("2.0");
    expect(v2.label).toBe("two");
  });
});
