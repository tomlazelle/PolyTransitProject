// First-use sample: a validated publish and consume with the published polytransit package.
// Needs the shared first-use fixture (RabbitMQ and the Contract Registry); REGISTRY_URL and AMQP_URL point at it.
import { randomUUID } from "node:crypto";
import { ContractValidationError, Messaging } from "polytransit";

const registryUrl = process.env.REGISTRY_URL ?? "http://127.0.0.1:5050";
const amqpUrl = process.env.AMQP_URL ?? "amqp://guest:guest@127.0.0.1:5672/";

const consumed = new Set<string>();
const consumer = new Messaging({ applicationName: "first-use-ts-consumer", registryUrl, amqpUrl });
consumer.consumes("orders.order-submitted:1.0", async (ctx) => {
  consumed.add((ctx.payload as { orderId: string }).orderId);
});
const producer = new Messaging({ applicationName: "first-use-ts-producer", registryUrl, amqpUrl });
producer.publishes("orders.order-submitted:1.0");

let failed = false;
await consumer.start();
await producer.start();
try {
  // 1. A valid message. publish() resolves once the BROKER has confirmed it, which is not the same as "a consumer processed it".
  const orderId = randomUUID();
  await producer.publish("orders.order-submitted", { orderId, total: 42.5, submittedAt: new Date().toISOString() });
  console.log(`PUBLISHED order ${orderId} (the broker confirmed the publish)`);

  for (let i = 0; i < 300 && !consumed.has(orderId); i++) await new Promise((r) => setTimeout(r, 100)); // up to 30 s
  if (consumed.has(orderId)) console.log(`CONSUMED order ${orderId} (the consumer processed it)`);
  else {
    console.log("FAIL: the consumer did not process the message");
    failed = true;
  }

  // 2. A message that breaks the contract is refused BEFORE anything is sent. Only the contract refusal counts; a transport error fails the run.
  try {
    await producer.publish("orders.order-submitted", { orderId: "not-a-uuid", total: -5, submittedAt: "nope" });
    console.log("FAIL: an invalid message was accepted");
    failed = true;
  } catch (e) {
    if (!(e instanceof ContractValidationError)) throw e;
    console.log(`REFUSED invalid message before sending: ${e.constructor.name}`);
  }
} finally {
  await producer.stop();
  await consumer.stop();
}
process.exit(failed ? 1 : 0);
