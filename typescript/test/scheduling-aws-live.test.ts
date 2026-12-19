// A TypeScript scheduling client against a gateway that dispatches to AWS SNS/SQS (Gateway:Transport=awssnssqs), here on LocalStack.
//
//   docker run -d --name localstack -p 4566:4566 -e SERVICES=sns,sqs,sts localstack/localstack:4.4
//   # then the registry and the gateway (docs/scheduling-gateway.md, "Try it on AWS SNS/SQS"), and:
//   POLYTRANSIT_SCHEDULING_GATEWAY_URL=http://localhost:5052 POLYTRANSIT_REGISTRY_URL=http://localhost:5050 POLYTRANSIT_AWS_ENDPOINT_URL=http://localhost:4566 \
//     node node_modules/vitest/vitest.mjs run test/scheduling-aws-live.test.ts
//
// The test creates the topic and a subscribed queue itself (infrastructure code does that in production). Without the variables these tests are skipped.
import { randomUUID } from "node:crypto";
import { CreateTopicCommand, SNSClient, SubscribeCommand } from "@aws-sdk/client-sns";
import { CreateQueueCommand, DeleteMessageCommand, GetQueueAttributesCommand, ReceiveMessageCommand, SQSClient } from "@aws-sdk/client-sqs";
import { describe, expect, it } from "vitest";
import { Scheduler, SchedulerTransportMismatchError, createProvider } from "../src/index.js";

const GATEWAY = process.env["POLYTRANSIT_SCHEDULING_GATEWAY_URL"];
const REGISTRY = process.env["POLYTRANSIT_REGISTRY_URL"];
const ENDPOINT = process.env["POLYTRANSIT_AWS_ENDPOINT_URL"];
const TOKEN = process.env["POLYTRANSIT_SCHEDULING_TOKEN"];
const PROVIDER = process.env["POLYTRANSIT_SCHEDULING_PROVIDER"] ?? "native";
const live = GATEWAY && REGISTRY && ENDPOINT ? describe : describe.skip;

const CONTRACT = "orders.order-cancelled";
const TOPIC = "pt-orders_porder-cancelled";
const QUEUE = "pt-gwapp1__orders_porder-cancelled";
const order = () => ({ orderId: randomUUID(), reason: "payment window expired", cancelledAt: "2031-01-01T00:00:00Z" });
const scheduler = (expectedTransport = "awssnssqs") => {
  const s = new Scheduler({ provider: createProvider(PROVIDER, { baseUrl: GATEWAY, token: TOKEN, expectedTransport }), registryUrl: REGISTRY! });
  s.events(`${CONTRACT}:1.0`);
  return s;
};
const aws = { endpoint: ENDPOINT, region: "us-east-1", credentials: { accessKeyId: "test", secretAccessKey: "test" } };

async function provision(sqs: SQSClient): Promise<string> {
  const sns = new SNSClient(aws);
  const topic = (await sns.send(new CreateTopicCommand({ Name: TOPIC }))).TopicArn!;
  const url = (await sqs.send(new CreateQueueCommand({ QueueName: QUEUE }))).QueueUrl!;
  const arn = (await sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["QueueArn"] }))).Attributes!["QueueArn"]!;
  await sns.send(new SubscribeCommand({ TopicArn: topic, Protocol: "sqs", Endpoint: arn, Attributes: { RawMessageDelivery: "true" } }));
  sns.destroy();
  return url;
}

async function receive(sqs: SQSClient, url: string, orderId: string, ms: number): Promise<Record<string, string> | undefined> {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    const out = await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 10, WaitTimeSeconds: 2, MessageAttributeNames: ["All"] }));
    for (const m of out.Messages ?? []) {
      await sqs.send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: m.ReceiptHandle! }));
      if (m.Body?.includes(orderId)) return JSON.parse(m.MessageAttributes!["polytransit-headers"]!.StringValue!) as Record<string, string>;
    }
  }
  return undefined;
}

live("scheduling gateway on AWS SNS/SQS, end to end", () => {
  it("a scheduled event arrives on the subscribed queue with the scheduled message id", async () => {
    const sqs = new SQSClient(aws);
    const url = await provision(sqs);
    const s = scheduler();
    await s.start();
    try {
      expect(s.capabilities.cancel && s.capabilities.reschedule).toBe(true);
      const payload = order();
      const result = await s.scheduleEvent(CONTRACT, payload, new Date(Date.now() + 3000), { idempotencyKey: randomUUID(), correlationId: "corr-aws" });
      expect(result.outcome).toBe("created");
      const headers = await receive(sqs, url, payload.orderId, 60_000);
      expect(headers).toBeDefined();
      expect(headers!["x-message-id"]).toBe(result.messageId);
      expect(headers!["x-correlation-id"]).toBe("corr-aws");
    } finally {
      await s.close();
      sqs.destroy();
    }
  }, 90_000);

  it("a cancel before the due time publishes nothing", async () => {
    const sqs = new SQSClient(aws);
    const url = await provision(sqs);
    const s = scheduler();
    await s.start();
    try {
      const payload = order();
      const result = await s.scheduleEvent(CONTRACT, payload, new Date(Date.now() + 15_000));
      expect(await s.cancel(result.id)).toBe("cancelled");
      expect(await receive(sqs, url, payload.orderId, 20_000)).toBeUndefined();
    } finally {
      await s.close();
      sqs.destroy();
    }
  }, 60_000);

  it("a client expecting another transport refuses to start", async () => {
    const s = scheduler("azureservicebus");
    try {
      await expect(s.start()).rejects.toBeInstanceOf(SchedulerTransportMismatchError);
    } finally {
      await s.close();
    }
  });
});
