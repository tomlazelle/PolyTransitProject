// Contract notifications on Azure Service Bus (docs/contract-notifications-cloud-design.md).
// The listener tests need an emulator of their own, because the shared one is at its 50-entity limit:
// `POLYTRANSIT_ASB_CONFIG=./conformance/servicebus/notifications-emulator-config.json POLYTRANSIT_ASB_AMQP_PORT=5674 docker compose -p ptnotify -f docker-compose.servicebus.yml up -d --wait`
// and POLYTRANSIT_ASB_NOTIFICATIONS_CONNECTION_STRING with that port. The emulator has no management API, so only a named subscription is exercised;
// creating a subscription per process needs a real namespace (#295).
import { randomUUID } from "node:crypto";
import { ServiceBusClient } from "@azure/service-bus";
import { describe, expect, it } from "vitest";
import { StartupError, TransportCapabilities, TransportResourceMissingError, parseNotification } from "../src/index.js";
import { AzureServiceBusTransport, NOTIFICATION_TOPIC, type AzureServiceBusOptions } from "../src/azure-servicebus.js";

const CONNECTION = process.env.POLYTRANSIT_ASB_NOTIFICATIONS_CONNECTION_STRING;
const emulator = CONNECTION ? describe : describe.skip;
const SUBSCRIPTION = "listener1";
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await wait(100);
  }
}

const body = (version = "1.1") => Buffer.from(JSON.stringify({ eventId: randomUUID(), type: "contract.published", name: "orders.order-submitted", version, hash: `sha256:${"a".repeat(64)}`, publishedAt: "2026-12-20T10:00:00Z" }));
const transport = (extra: Partial<AzureServiceBusOptions> = {}) => new AzureServiceBusTransport("notifyapp", {
  connectionString: CONNECTION ?? "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;UseDevelopmentEmulator=true;", useManagementApi: false, notificationReceiveWaitMs: 1000, operationTimeoutMs: 10_000, maxRetries: 1, ...extra,
});

async function announce(payload: Buffer): Promise<void> {
  const client = new ServiceBusClient(CONNECTION!);
  try {
    const sender = client.createSender(NOTIFICATION_TOPIC);
    await sender.sendMessages({ body: payload, messageId: JSON.parse(payload.toString()).eventId });
    await sender.close();
  } finally { await client.close(); }
}

describe("Azure Service Bus contract notifications (no broker)", () => {
  it("declares notifications and validates the subscription name", () => {
    expect(transport().capabilities & TransportCapabilities.Notifications).toBe(TransportCapabilities.Notifications);
    expect(() => transport({ notificationSubscription: "x".repeat(51) })).toThrow(RangeError);
    expect(() => transport({ notificationSubscription: "bad name" })).toThrow(RangeError);
  });
});

emulator("Azure Service Bus contract notifications (emulator)", () => {
  it("says what is needed when nothing may be created and no subscription is named", async () => {
    const t = transport();   // verify-existing, no management API
    await t.start();
    try {
      await expect(t.startNotifications(async () => {})).rejects.toThrow(/notificationSubscription/);
      await expect(t.startNotifications(async () => {})).rejects.toBeInstanceOf(TransportResourceMissingError);
    } finally { await t.stop(); }
  });

  it("delivers an announcement to the handler and runs the resync after the listener starts", async () => {
    const t = transport({ notificationSubscription: SUBSCRIPTION });
    const received: Buffer[] = [];
    let resynced = 0;
    t.onReconnect(async () => { resynced++; });
    await t.start();
    try {
      await t.startNotifications(async (b) => { received.push(b); });
      const payload = body();
      await announce(payload);
      await until(() => received.some((r) => r.equals(payload)));
      const parsed = parseNotification(received[0]!);
      expect(parsed.result === "event" && parsed.event.version).toBe("1.1");
      await until(() => resynced > 0);   // anything announced while no listener existed is repaired by reconciling
    } finally { await t.stop(); }
  }, 60_000);

  it("fails startup naming a subscription that does not exist", async () => {
    const t = transport({ notificationSubscription: "nosuchsubscription" });
    await t.start();
    try {
      const failure = await t.startNotifications(async () => {}).then(() => undefined, (e) => e);
      expect(failure).toBeInstanceOf(TransportResourceMissingError);
      expect((failure as Error).message).toContain("nosuchsubscription");
    } finally { await t.stop(); }
  }, 60_000);

  it("listens again after a stop and a start", async () => {
    const t = transport({ notificationSubscription: SUBSCRIPTION });
    const received: Buffer[] = [];
    const handler = async (b: Buffer) => { received.push(b); };
    await t.start();
    await t.startNotifications(handler);
    await t.stop();
    await t.start();
    try {
      await t.startNotifications(handler);
      const payload = body("1.2");
      await announce(payload);
      await until(() => received.some((r) => r.equals(payload)));
    } finally { await t.stop(); }
  }, 60_000);

  it("refuses to listen before the transport started", async () => {
    await expect(transport({ notificationSubscription: SUBSCRIPTION }).startNotifications(async () => {})).rejects.toBeInstanceOf(StartupError);
  });
});
