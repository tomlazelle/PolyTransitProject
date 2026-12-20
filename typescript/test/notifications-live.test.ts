// Contract notifications on a real Service Bus namespace and a real AWS account (#295, docs/live-cloud.md): a subscription per process (Manage on the topic) and a queue per
// process with its SNS subscription, which the emulators cannot prove. Gated by POLYTRANSIT_ASB_REAL_CONNECTION_STRING and POLYTRANSIT_AWS_REAL=1.
import { randomUUID } from "node:crypto";
import { ServiceBusAdministrationClient, ServiceBusClient } from "@azure/service-bus";
import { CreateTopicCommand, DeleteTopicCommand, ListSubscriptionsByTopicCommand, PublishCommand, SNSClient } from "@aws-sdk/client-sns";
import { ListQueuesCommand, SQSClient } from "@aws-sdk/client-sqs";
import { describe, expect, it } from "vitest";
import { TransportProvisioningMode } from "../src/index.js";
import { AzureServiceBusTransport, NOTIFICATION_TOPIC } from "../src/azure-servicebus.js";
import { AwsSnsSqsTransport, NOTIFICATION_TOPIC_NAME, notificationQueuePrefixFor, topicFor } from "../src/aws-sns-sqs.js";

const AZURE = process.env.POLYTRANSIT_ASB_REAL_CONNECTION_STRING;
const AWS = process.env.POLYTRANSIT_AWS_REAL;
const azureReal = AZURE ? describe : describe.skip;
const awsReal = AWS ? describe : describe.skip;
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean, timeoutMs = 60_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("timed out waiting");
    await wait(250);
  }
}
const body = () => JSON.stringify({ eventId: randomUUID(), type: "contract.published", name: "smoke.orders.order-submitted", version: "1.1", hash: `sha256:${"a".repeat(64)}`, publishedAt: "2026-12-20T10:00:00Z" });

azureReal("Azure Service Bus contract notifications against a real namespace", () => {
  it("gives every process its own subscription and removes it at stop", async () => {
    const app = `smoke-notify-ts-${randomUUID().slice(0, 8)}`;   // jobs of every SDK share the topic: count only the subscriptions carrying this application name
    const make = () => new AzureServiceBusTransport(app, { connectionString: AZURE!, provisioningMode: TransportProvisioningMode.CreateIfMissing, useManagementApi: true });
    const first = make(), second = make();
    const got: Record<string, string[]> = { a: [], b: [] };
    let resynced = 0;
    first.onReconnect(async () => { resynced++; });
    const admin = new ServiceBusAdministrationClient(AZURE!);
    const subscriptions = async () => { const names: string[] = []; for await (const s of admin.listSubscriptions(NOTIFICATION_TOPIC)) if (s.subscriptionName.startsWith("ntf-") && s.userMetadata === app) names.push(s.subscriptionName); return names; };
    try { await admin.createTopic(NOTIFICATION_TOPIC); } catch (e) { if (!/already exists|409/i.test(String(e))) throw e; }   // infrastructure creates it; shared with other jobs, so never deleted here (it goes with the namespace)
    try {
      await first.start(); await second.start();
      await first.startNotifications(async (b) => { got.a!.push(b.toString()); });
      await second.startNotifications(async (b) => { got.b!.push(b.toString()); });
      expect(await subscriptions()).toHaveLength(2);
      const payload = body();
      const client = new ServiceBusClient(AZURE!);
      try { const sender = client.createSender(NOTIFICATION_TOPIC); await sender.sendMessages({ body: payload, messageId: JSON.parse(payload).eventId }); await sender.close(); } finally { await client.close(); }
      await until(() => got.a!.includes(payload) && got.b!.includes(payload));
      await until(() => resynced > 0);
    } finally {
      for (const t of [first, second]) { try { await t.stop(); } catch { /* keep going */ } }
    }
    expect(await subscriptions()).toEqual([]);
  }, 150_000);
});

awsReal("AWS SNS/SQS contract notifications against a real account", () => {
  it("gives every process its own queue and removes it at stop", async () => {
    const prefix = `ptsmoke-ts${randomUUID().slice(0, 6)}-`;   // its own topic and queues: jobs of every SDK run side by side, and the sweep prefix still matches
    const region = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-2";
    const make = () => new AwsSnsSqsTransport("smoke-notify", { region, namePrefix: prefix, provisioningMode: TransportProvisioningMode.CreateIfMissing, waitTimeSeconds: 2 });
    const first = make(), second = make();
    const sns = new SNSClient({ region }), sqs = new SQSClient({ region });
    const arn = (await sns.send(new CreateTopicCommand({ Name: topicFor(prefix, NOTIFICATION_TOPIC_NAME) }))).TopicArn!;
    const queuePrefix = notificationQueuePrefixFor(prefix, "smoke-notify");
    const queues = async () => (await sqs.send(new ListQueuesCommand({ QueueNamePrefix: queuePrefix }))).QueueUrls ?? [];
    const got: Record<string, string[]> = { a: [], b: [] };
    let resynced = 0;
    first.onReconnect(async () => { resynced++; });
    let leftoverQueues: string[] = ["?"], leftoverSubs: unknown[] = ["?"];
    try {
      await first.start(); await second.start();
      await first.startNotifications(async (b) => { got.a!.push(b.toString()); });
      await second.startNotifications(async (b) => { got.b!.push(b.toString()); });
      for (let i = 0; i < 40 && (await queues()).length !== 2; i++) await wait(1000);   // a just-created queue can take a moment to be listed
      expect(await queues()).toHaveLength(2);
      expect((await sns.send(new ListSubscriptionsByTopicCommand({ TopicArn: arn }))).Subscriptions).toHaveLength(2);
      const payload = body();
      await sns.send(new PublishCommand({ TopicArn: arn, Message: payload }));
      await until(() => got.a!.includes(payload) && got.b!.includes(payload));
      await until(() => resynced > 0);
    } finally {
      for (const t of [first, second]) { try { await t.stop(); } catch { /* keep going */ } }
      for (let i = 0; i < 40; i++) {   // SQS keeps listing a deleted queue for up to a minute
        leftoverQueues = await queues();
        if (leftoverQueues.length === 0) break;
        await wait(3000);
      }
      leftoverSubs = (await sns.send(new ListSubscriptionsByTopicCommand({ TopicArn: arn }))).Subscriptions ?? [];
      try { await sns.send(new DeleteTopicCommand({ TopicArn: arn })); } catch { /* the sweep removes it */ }
    }
    expect(leftoverQueues).toEqual([]);
    expect(leftoverSubs).toEqual([]);
  }, 200_000);
});
