// A TypeScript scheduling client against a gateway that dispatches to Azure Service Bus (Gateway:Transport=azureservicebus).
//
//   POLYTRANSIT_ASB_CONFIG=./conformance/servicebus/gateway-emulator-config.json POLYTRANSIT_ASB_AMQP_PORT=5673 \
//     docker compose -f docker-compose.servicebus.yml up -d --wait
//   # then the registry and the gateway (docs/scheduling-gateway.md, "Try it on Azure Service Bus"), and:
//   POLYTRANSIT_SCHEDULING_GATEWAY_URL=http://localhost:5052 POLYTRANSIT_REGISTRY_URL=http://localhost:5050 \
//     POLYTRANSIT_ASB_CONNECTION_STRING="Endpoint=sb://localhost:5673;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;" \
//     node node_modules/vitest/vitest.mjs run test/scheduling-azure-live.test.ts
//
// The gateway fronts the entities of conformance/servicebus/gateway-emulator-config.json. Without the variables these tests are skipped.
import { randomUUID } from "node:crypto";
import { ServiceBusClient, type ServiceBusReceivedMessage } from "@azure/service-bus";
import { describe, expect, it } from "vitest";
import { Scheduler, SchedulerTransportMismatchError, createProvider } from "../src/index.js";

const GATEWAY = process.env["POLYTRANSIT_SCHEDULING_GATEWAY_URL"];
const REGISTRY = process.env["POLYTRANSIT_REGISTRY_URL"];
const CONNECTION = process.env["POLYTRANSIT_ASB_CONNECTION_STRING"];
const TOKEN = process.env["POLYTRANSIT_SCHEDULING_TOKEN"];
const PROVIDER = process.env["POLYTRANSIT_SCHEDULING_PROVIDER"] ?? "native";
const live = GATEWAY && REGISTRY && CONNECTION ? describe : describe.skip;

const TOPIC = "orders.order-cancelled";
const SUBSCRIPTION = "gwapp1";
const order = () => ({ orderId: randomUUID(), reason: "payment window expired", cancelledAt: "2031-01-01T00:00:00Z" });
const scheduler = (expectedTransport = "azureservicebus") => {
  const s = new Scheduler({ provider: createProvider(PROVIDER, { baseUrl: GATEWAY, token: TOKEN, expectedTransport }), registryUrl: REGISTRY! });
  s.events(`${TOPIC}:1.0`);
  return s;
};

async function receive(orderId: string, ms: number): Promise<ServiceBusReceivedMessage | undefined> {
  const client = new ServiceBusClient(CONNECTION!);
  const receiver = client.createReceiver(TOPIC, SUBSCRIPTION);
  try {
    const end = Date.now() + ms;
    while (Date.now() < end) {
      for (const message of await receiver.receiveMessages(10, { maxWaitTimeInMs: 2000 })) {
        await receiver.completeMessage(message);
        if (JSON.stringify(message.body).includes(orderId)) return message;
      }
    }
    return undefined;
  } finally {
    await receiver.close();
    await client.close();
  }
}

live("scheduling gateway on Azure Service Bus, end to end", () => {
  it("a scheduled event arrives on the topic with the scheduled message id", async () => {
    const s = scheduler();
    await s.start();
    try {
      expect(s.capabilities.cancel && s.capabilities.reschedule).toBe(true);
      const payload = order();
      const result = await s.scheduleEvent(TOPIC, payload, new Date(Date.now() + 3000), { idempotencyKey: randomUUID(), correlationId: "corr-azure" });
      expect(result.outcome).toBe("created");
      const message = await receive(payload.orderId, 60_000);
      expect(message).toBeDefined();
      expect(message!.messageId).toBe(result.messageId);
      expect(message!.applicationProperties?.["x-correlation-id"]).toBe("corr-azure");
    } finally {
      await s.close();
    }
  }, 90_000);

  it("a cancel before the due time publishes nothing", async () => {
    const s = scheduler();
    await s.start();
    try {
      const payload = order();
      const result = await s.scheduleEvent(TOPIC, payload, new Date(Date.now() + 15_000));
      expect(await s.cancel(result.id)).toBe("cancelled");
      expect(await receive(payload.orderId, 20_000)).toBeUndefined();
    } finally {
      await s.close();
    }
  }, 60_000);

  it("a client expecting another transport refuses to start", async () => {
    const s = scheduler("rabbitmq");
    try {
      await expect(s.start()).rejects.toBeInstanceOf(SchedulerTransportMismatchError);
    } finally {
      await s.close();
    }
  });
});
