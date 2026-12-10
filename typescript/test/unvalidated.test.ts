// PT-512: a contract declared `validate: false` is used without a registered schema and without validation (explicit opt-in).
import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import { Messaging, StartupError } from "../src/index.js";

const amqpUrl = process.env.POLYTRANSIT_AMQP_URL;
const registryUrl = process.env.POLYTRANSIT_REGISTRY_URL;
const live = amqpUrl && registryUrl ? describe : describe.skip;

describe("validate: false", () => {
  it("acceptVersions cannot be combined with it, and reconcile needs no registry when nothing comes from one", async () => {
    const m = new Messaging({ applicationName: "app", amqpUrl: "amqp://x/" });
    expect(() => m.consumes("a.b:1.0", async () => {}, { acceptVersions: ["1.1"], validate: false })).toThrow(/acceptVersions/);
    m.publishes("a.b:1.0", { validate: false });
    expect(await m.reconcileContracts()).toEqual([]);
  });

  it("a validated contract without a registry fails startup and names the opt-in", async () => {
    const m = new Messaging({ applicationName: "app", amqpUrl: "amqp://127.0.0.1:1/" });
    m.publishes("scratch.note:1.0");
    const err = await m.start().catch((e) => e);
    expect(err).toBeInstanceOf(StartupError);
    expect(String(err.message)).toContain("validate: false");
    expect(String(err.message)).toContain("scratch.note:1.0");
  });

  it("declaring a contract both ways keeps it validated", async () => {
    const m = new Messaging({ applicationName: "app", amqpUrl: "amqp://127.0.0.1:1/" });
    m.publishes("scratch.note:1.0", { validate: false });
    m.sends("scratch.note:1.0");
    await expect(m.start()).rejects.toBeInstanceOf(StartupError);
  });
});

live("validate: false (live)", () => {
  it("pub/sub works with no registered contract and no registry", async () => {
    const got: unknown[] = [];
    const name = `scratch.note-${randomUUID().slice(0, 6)}`;
    const m = new Messaging({ applicationName: `vt-${randomUUID().slice(0, 8)}`, amqpUrl: amqpUrl! });   // no registryUrl at all
    m.publishes(`${name}:1.0`, { validate: false });
    m.consumes(`${name}:1.0`, async (ctx) => { got.push(ctx.payload); }, { validate: false });
    await m.start();
    try {
      await m.publish(name, { free: "form", n: [1, 2] });
      for (let i = 0; i < 300 && got.length === 0; i++) await new Promise((r) => setTimeout(r, 50));
    } finally {
      await m.stop();
    }
    expect(got).toEqual([{ free: "form", n: [1, 2] }]);
  });

  it("a validated declaration of an unregistered contract still fails startup", async () => {
    const m = new Messaging({ applicationName: `vt-${randomUUID().slice(0, 8)}`, registryUrl: registryUrl!, amqpUrl: amqpUrl! });
    m.publishes("scratch.never-registered:1.0");
    const err = await m.start().catch((e) => e);
    expect(err).toBeInstanceOf(StartupError);
    expect(String(err.message)).toContain("scratch.never-registered:1.0");
  });
});
