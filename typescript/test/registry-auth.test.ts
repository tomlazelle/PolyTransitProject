// Registry bearer tokens (docs/registry-security.md): sent on every request, rotated by a function, 401/403 are clear errors.
import { afterEach, describe, expect, it, vi } from "vitest";
import { RegistryClient } from "../src/registry.js";
import { ContractIdentity } from "../src/contracts.js";
import { StartupError } from "../src/errors.js";

const id = ContractIdentity.parse("orders.order-submitted:1.0");
const ok = { name: "orders.order-submitted", version: "1.0", schemaType: "json-schema", schemaVersion: "2020-12", schema: { type: "object" }, hash: "sha256:abc" };

function stubFetch(respond: (headers: Headers) => Response): Array<string | null> {
  const seen: Array<string | null> = [];
  vi.stubGlobal("fetch", async (_url: string, init?: RequestInit) => {
    const headers = new Headers(init?.headers);
    seen.push(headers.get("authorization"));
    return respond(headers);
  });
  return seen;
}

afterEach(() => vi.unstubAllGlobals());

describe("registry token", () => {
  it("sends a static token as a bearer", async () => {
    const seen = stubFetch(() => Response.json(ok));
    await new RegistryClient("http://registry", 1000, "static-token").get(id);
    expect(seen).toEqual(["Bearer static-token"]);
  });

  it("sends no header without a token", async () => {
    const seen = stubFetch(() => Response.json(ok));
    await new RegistryClient("http://registry").get(id);
    expect(seen).toEqual([null]);
  });

  it("asks a token function before every request, sync or async", async () => {
    const seen = stubFetch(() => Response.json(ok));
    const tokens = ["one", "two", "three"];
    const sync = new RegistryClient("http://registry", 1000, () => tokens.shift());
    await sync.get(id);
    await sync.get(id);
    await new RegistryClient("http://registry", 1000, async () => tokens.shift()).get(id);
    expect(seen).toEqual(["Bearer one", "Bearer two", "Bearer three"]);
  });

  it.each([[401, "rejected the credentials"], [403, "refused access"]])("status %i is a clear, non-transient error that never leaks the token", async (status, expected) => {
    stubFetch(() => new Response("{}", { status }));
    const err = await new RegistryClient("http://registry", 1000, "secret-token-value").get(id).catch((e) => e);
    expect(err).toBeInstanceOf(StartupError);
    expect(err.message).toContain(expected);
    expect(err.message).not.toContain("secret-token-value");
    expect(err.transient).toBe(false);
  });

  it("trims surrounding whitespace but rejects unsafe tokens without leaking them", async () => {
    const seen = stubFetch(() => Response.json(ok));
    await new RegistryClient("http://registry", 1000, "abc.def.ghi\n").get(id);
    expect(seen).toEqual(["Bearer abc.def.ghi"]);
    for (const bad of ["abc\r\nX-Evil: 1", "has space", "tøken"]) {
      const err = await new RegistryClient("http://registry", 1000, bad).get(id).catch((e) => e);
      expect(err).toBeInstanceOf(StartupError);
      expect(err.message).not.toContain("X-Evil");
      expect(err.message).not.toContain(bad);
      expect(err.transient).toBe(false);
    }
    expect(seen).toHaveLength(1);
  });
});
