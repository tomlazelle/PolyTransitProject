// Contract notifications on AWS SNS/SQS (docs/contract-notifications-cloud-design.md) against LocalStack (POLYTRANSIT_AWS_ENDPOINT_URL).
// LocalStack does not enforce IAM, so the refusal of a missing right is not exercised here; nothing runs on a real account yet (#295).
import { randomUUID } from "node:crypto";
import { CreateTopicCommand, ListSubscriptionsByTopicCommand, PublishCommand, SNSClient, SubscribeCommand } from "@aws-sdk/client-sns";
import { CreateQueueCommand, DeleteQueueCommand, GetQueueAttributesCommand, ListQueuesCommand, SetQueueAttributesCommand, SQSClient } from "@aws-sdk/client-sqs";
import { describe, expect, it } from "vitest";
import { Messaging, TransportCapabilities, TransportResourceMissingError, type ContractPublished } from "../src/index.js";
import { AwsSnsSqsTransport, NOTIFICATION_TOPIC_NAME, notificationQueuePrefixFor, topicFor, type AwsSnsSqsOptions } from "../src/aws-sns-sqs.js";

const ENDPOINT = process.env.POLYTRANSIT_AWS_ENDPOINT_URL;
const localstack = ENDPOINT ? describe : describe.skip;
const CREDENTIALS = { accessKeyId: "test", secretAccessKey: "test" };
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean, timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await wait(100);
  }
}

/** A prefix per test: the topic and queues of one test never meet those of another. */
const prefix = () => `n${randomUUID().replaceAll("-", "").slice(0, 8)}-`;
const transport = (app: string, namePrefix: string, extra: Partial<AwsSnsSqsOptions> = {}) =>
  new AwsSnsSqsTransport(app, { region: "us-east-1", serviceUrl: ENDPOINT, namePrefix, waitTimeSeconds: 1, operationTimeoutMs: 10_000, maxRetries: 1, credentials: CREDENTIALS, ...extra });
const body = (version = "1.1") => JSON.stringify({ eventId: randomUUID(), type: "contract.published", name: "orders.order-submitted", version, hash: `sha256:${"a".repeat(64)}`, publishedAt: "2026-12-20T10:00:00Z" });

function raw() {
  const common = { region: "us-east-1", endpoint: ENDPOINT, credentials: CREDENTIALS };
  const sns = new SNSClient(common), sqs = new SQSClient(common);
  return {
    sns, sqs,
    topic: async (p: string) => (await sns.send(new CreateTopicCommand({ Name: topicFor(p, NOTIFICATION_TOPIC_NAME) }))).TopicArn!,
    queues: async (p: string) => (await sqs.send(new ListQueuesCommand({ QueueNamePrefix: p }))).QueueUrls ?? [],
    subscriptions: async (arn: string) => (await sns.send(new ListSubscriptionsByTopicCommand({ TopicArn: arn }))).Subscriptions ?? [],
    publish: (arn: string, message: string) => sns.send(new PublishCommand({ TopicArn: arn, Message: message })),
    close: () => { sns.destroy(); sqs.destroy(); },
  };
}

describe("AWS contract notifications (no broker)", () => {
  it("declares notifications and names follow the .NET adapter", () => {
    expect(new AwsSnsSqsTransport("app").capabilities & TransportCapabilities.Notifications).toBe(TransportCapabilities.Notifications);
    expect(topicFor("pt-", NOTIFICATION_TOPIC_NAME)).toBe("pt-polytransit_pcontracts");
    expect(notificationQueuePrefixFor("pt-", "my.app")).toBe("pt-my_papp__contracts__");
    expect(() => new AwsSnsSqsTransport("app", { notificationQueue: "bad name" })).toThrow(RangeError);
  });
});

localstack("AWS contract notifications (LocalStack)", () => {
  it("gives every process every announcement on its own queue and removes it at stop", async () => {
    const p = prefix(), r = raw();
    try {
      const arn = await r.topic(p);
      const first = transport("notifyapp", p), second = transport("notifyapp", p);
      const got: Record<string, string[]> = { a: [], b: [] };
      let resynced = 0;
      first.onReconnect(async () => { resynced++; });
      await first.start();
      await second.start();
      try {
        await first.startNotifications(async (b) => { got.a!.push(b.toString()); });
        await second.startNotifications(async (b) => { got.b!.push(b.toString()); });
        expect(await r.queues(notificationQueuePrefixFor(p, "notifyapp"))).toHaveLength(2);
        expect(await r.subscriptions(arn)).toHaveLength(2);
        const message = body();
        await r.publish(arn, message);
        await until(() => got.a!.includes(message) && got.b!.includes(message));
        await until(() => resynced > 0);
      } finally {
        await first.stop();
        await second.stop();
      }
      expect(await r.queues(notificationQueuePrefixFor(p, "notifyapp"))).toEqual([]);
      expect(await r.subscriptions(arn)).toEqual([]);
    } finally { r.close(); }
  }, 60_000);

  it("hands an announcement to Messaging.onContractPublished and drops a repeated event id", async () => {
    const p = prefix(), r = raw();
    try {
      const arn = await r.topic(p), seen: ContractPublished[] = [];
      const m = new Messaging({ applicationName: "notifyapp", transport: transport("notifyapp", p) });
      m.onContractPublished((event) => { seen.push(event); });
      await m.start();
      try {
        const message = body("1.4");
        await r.publish(arn, message);
        await r.publish(arn, message);   // the same event id twice (at-least-once delivery)
        await until(() => seen.length > 0);
        await wait(2500);
        expect(seen.map((e) => e.version)).toEqual(["1.4"]);
      } finally { await m.stop(); }
    } finally { r.close(); }
  }, 60_000);

  it("listens on a named queue and creates or deletes nothing", async () => {
    const p = prefix(), r = raw();
    try {
      const arn = await r.topic(p), name = `${p}mine`;
      const url = (await r.sqs.send(new CreateQueueCommand({ QueueName: name }))).QueueUrl!;
      const queueArn = (await r.sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["QueueArn"] }))).Attributes!.QueueArn!;
      const policy = (transport("x", p) as unknown as { queuePolicy(a: string, b: string): string }).queuePolicy(queueArn, arn);
      await r.sqs.send(new SetQueueAttributesCommand({ QueueUrl: url, Attributes: { Policy: policy } }));
      await r.sns.send(new SubscribeCommand({ TopicArn: arn, Protocol: "sqs", Endpoint: queueArn, Attributes: { RawMessageDelivery: "true" } }));
      const t = transport("notifyapp", p, { notificationQueue: name }), got: string[] = [];
      await t.start();
      try {
        await t.startNotifications(async (b) => { got.push(b.toString()); });
        const message = body();
        await r.publish(arn, message);
        await until(() => got.includes(message));
        expect(await r.queues(notificationQueuePrefixFor(p, "notifyapp"))).toEqual([]);
      } finally { await t.stop(); }
      expect(await r.queues(name)).toHaveLength(1);
      expect(await r.subscriptions(arn)).toHaveLength(1);
    } finally { r.close(); }
  }, 60_000);

  it("fails startup naming a missing topic or queue", async () => {
    const p = prefix();
    const t = transport("notifyapp", p);
    await t.start();
    try { await expect(t.startNotifications(async () => {})).rejects.toThrow(/polytransit_pcontracts/); }
    finally { await t.stop(); }
    const named = transport("notifyapp", p, { notificationQueue: `${p}absent` });
    await named.start();
    try {
      const failure = await named.startNotifications(async () => {}).then(() => undefined, (e) => e);
      expect(failure).toBeInstanceOf(TransportResourceMissingError);
      expect((failure as Error).message).toContain("absent");
    } finally { await named.stop(); }
  }, 60_000);

  it("creates the queue again when another instance removed it", async () => {
    const p = prefix(), r = raw();
    try {
      const arn = await r.topic(p), t = transport("notifyapp", p), got: string[] = [];
      await t.start();
      try {
        await t.startNotifications(async (b) => { got.push(b.toString()); });
        const [url] = await r.queues(notificationQueuePrefixFor(p, "notifyapp"));
        await r.sqs.send(new DeleteQueueCommand({ QueueUrl: url! }));   // swept as abandoned by a sibling
        const message = body("1.3"), deadline = Date.now() + 40_000;
        while (!got.includes(message)) {
          expect(Date.now()).toBeLessThan(deadline);   // the listener never recovered
          await r.publish(arn, message).catch(() => {});
          await wait(1500);
        }
      } finally { await t.stop(); }
    } finally { r.close(); }
  }, 90_000);

  it("fails startup for a named queue that is not subscribed", async () => {
    const p = prefix(), r = raw();
    try {
      await r.topic(p);
      const name = `${p}lonely`;
      await r.sqs.send(new CreateQueueCommand({ QueueName: name }));
      const t = transport("notifyapp", p, { notificationQueue: name });
      await t.start();
      try { await expect(t.startNotifications(async () => {})).rejects.toThrow(/not subscribed/); }
      finally { await t.stop(); }
    } finally { r.close(); }
  }, 60_000);
});
