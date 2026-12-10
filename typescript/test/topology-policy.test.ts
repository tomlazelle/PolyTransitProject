// PT-401: queue-type policies (docs/topology.md, ADR 005). Vectors need no broker; the live tests need the Compose stack.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { Messaging, TopologyConflictError } from "../src/index.js";
import * as topology from "../src/topology.js";

const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const fixture = JSON.parse(readFileSync(join(root, "conformance", "topology", "queue-policy.json"), "utf8"));
const make = (extra: Record<string, unknown> = {}) => new Messaging({ applicationName: "app", registryUrl: "http://x", amqpUrl: "amqp://x", ...extra });

describe("conformance: queue-type policy", () => {
  it.each(fixture.queueTypes as { name: string; queueType: string; valid: boolean; arguments?: Record<string, string> }[])("$name", (c) => {
    expect(topology.validQueueType(c.queueType)).toBe(c.valid);
    if (c.valid) expect(topology.queueArguments(c.queueType as topology.QueueType)).toEqual(c.arguments);
    else expect(() => make({ queueType: c.queueType })).toThrow(/queueType/);
  });

  it.each(fixture.prefetch as { name: string; value: number; valid: boolean }[])("prefetch: $name", (c) => {
    expect(topology.validPrefetch(c.value)).toBe(c.valid);
    if (!c.valid) expect(() => make({ prefetch: c.value })).toThrow(/prefetch/);
  });

  it("prefetch must be an integer", () => {
    expect(topology.validPrefetch(1.5)).toBe(false);
    expect(topology.validPrefetch("16")).toBe(false);
  });

  it("an override key must be the lower-case contract name", () =>
    expect(() => make({ contractQueueTypes: { "Orders.Order-Submitted": "quorum" } })).toThrow(/lower-case/));

  it("a bad contract override is refused", () => expect(() => make({ contractQueueTypes: { "a.b": "stream" } })).toThrow(/contractQueueTypes/));
});

const amqpUrl = process.env.POLYTRANSIT_AMQP_URL;
const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL;
const mgmtUrl = process.env.POLYTRANSIT_MGMT_URL;
const SCHEMA = { $schema: "https://json-schema.org/draft/2020-12/schema", type: "object", additionalProperties: false, required: ["id"], properties: { id: { type: "string", format: "uuid" } } };

describe.skipIf(!(amqpUrl && registryUrl && mgmtUrl))("live", () => {
  const contract = async () => {
    const name = "tests.topo-" + randomUUID().replaceAll("-", "").slice(0, 10);
    const r = await fetch(`${registryUrl}/contracts`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ name, version: "1.0", schemaType: "json-schema", schemaVersion: "2020-12", schema: SCHEMA }),
    });
    expect([200, 201]).toContain(r.status);
    return name;
  };
  const typeOf = async (queue: string) => {
    const r = await fetch(`${mgmtUrl}/api/queues/%2F/${queue}`, { headers: { authorization: "Basic " + Buffer.from("guest:guest").toString("base64") } });
    expect(r.status).toBe(200);
    return ((await r.json()) as { type: string }).type;
  };
  const start = async (app: string, name: string, extra: Record<string, unknown> = {}) => {
    const m = new Messaging({ applicationName: app, registryUrl: registryUrl!, amqpUrl: amqpUrl!, ...extra });
    m.consumes(`${name}:1.0`, async () => {});
    await m.start();
    return m;
  };
  const id = () => randomUUID().slice(0, 8);

  it("quorum policy declares quorum queues; the default declares classic", async () => {
    const name = await contract();
    const q = `topo-q-${id()}`, c = `topo-c-${id()}`;
    const m1 = await start(q, name, { queueType: "quorum" });
    try {
      const m2 = await start(c, name);
      try {
        for (const suffix of ["", "._invalid", "._error"]) expect(await typeOf(`${q}.${name}${suffix}`)).toBe("quorum");
        expect(await typeOf(`${c}.${name}`)).toBe("classic");
      } finally {
        await m2.stop();
      }
    } finally {
      await m1.stop();
    }
  });

  it("a contract override applies to that contract only", async () => {
    const name = await contract();
    const app = `topo-o-${id()}`;
    const m = await start(app, name, { contractQueueTypes: { [name]: "quorum" } });
    try { expect(await typeOf(`${app}.${name}`)).toBe("quorum"); } finally { await m.stop(); }
  });

  it("changing the type of an existing queue fails startup and leaves it alone", async () => {
    const name = await contract();
    const app = `topo-x-${id()}`;
    await (await start(app, name)).stop();
    const t0 = Date.now();
    const err = await start(app, name, { queueType: "quorum", startupRetryTimeoutMs: 30_000 }).then(() => undefined, (e: unknown) => e);
    expect(err).toBeInstanceOf(TopologyConflictError);
    expect(Date.now() - t0).toBeLessThan(10_000);   // a conflict is not retried like an outage
    expect((err as TopologyConflictError).queue).toBe(`${app}.${name}`);
    expect((err as TopologyConflictError).message).toContain("never deletes");
    expect(await typeOf(`${app}.${name}`)).toBe("classic");
  });
});
