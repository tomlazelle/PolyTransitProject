// Failed-message scenarios on a real Service Bus namespace and a real AWS account (#404, #295, docs/live-cloud.md, docs/failed-messages-design.md): the TypeScript twin of
// python/tests/test_failed_messages_live.py. Gated by POLYTRANSIT_ASB_REAL_CONNECTION_STRING and POLYTRANSIT_AWS_REAL=1; names are smoke.*/smoke-* (Azure) and ptsmoke- (AWS),
// removed in `finally`.
import { randomUUID } from "node:crypto";
import { ServiceBusAdministrationClient, ServiceBusClient } from "@azure/service-bus";
import { CreateTopicCommand, DeleteTopicCommand, PublishCommand, SNSClient, SubscribeCommand } from "@aws-sdk/client-sns";
import { CreateQueueCommand, DeleteQueueCommand, GetQueueAttributesCommand, GetQueueUrlCommand, ReceiveMessageCommand, SQSClient, SetQueueAttributesCommand } from "@aws-sdk/client-sqs";
import { describe, expect, it } from "vitest";
import { EndpointNotFoundError, Messaging, TransportProvisioningMode } from "../src/index.js";
import { AzureServiceBusTransport, type AzureServiceBusOptions } from "../src/azure-servicebus.js";
import { AzureFailedMessageAdmin } from "../src/azure-servicebus-admin.js";
import { AwsSnsSqsTransport, commandQueueFor, parkingQueueFor, queueFor, subscriptionDeadLetterQueueFor, topicFor, type AwsSnsSqsOptions } from "../src/aws-sns-sqs.js";
import { AwsFailedMessageAdmin } from "../src/aws-sns-sqs-admin.js";

const AZURE = process.env.POLYTRANSIT_ASB_REAL_CONNECTION_STRING;
const AWS = process.env.POLYTRANSIT_AWS_REAL;
const azureReal = AZURE ? describe : describe.skip;
const awsReal = AWS ? describe : describe.skip;
const wait = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(predicate: () => boolean, timeoutMs = 60_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) { if (Date.now() > deadline) throw new Error("timed out waiting"); await wait(500); }
}
/** Management counts and SQS depths lag behind a settle by a moment on a real service. */
async function eventually<T>(read: () => Promise<T>, ok: (v: T) => boolean, timeoutMs = 60_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) { const v = await read(); if (ok(v) || Date.now() > deadline) return v; await wait(2000); }
}
const run = () => randomUUID().replaceAll("-", "").slice(0, 8);
const letters = (r: string) => [...r].map((c) => String.fromCharCode(97 + Number.parseInt(c, 16))).join("");   // a contract segment may not start with a digit
const bounded = { maxConsumerAttempts: 1, retryInitialDelayMs: 0, retryJitter: false } as any;

azureReal("failed messages against a real namespace", () => {
  const opts = { connectionString: AZURE!, provisioningMode: TransportProvisioningMode.CreateIfMissing, useManagementApi: true } as AzureServiceBusOptions;
  const bus = (app: string) => new Messaging({ applicationName: app, transport: new AzureServiceBusTransport(app, opts), ...bounded });

  it("a faulting event is dead-lettered, counted, inspected and replayed to the failing application", async () => {
    const r = run(), topic = `smoke.dlq.${letters(r)}`, app = `smoke-dlq-${r}`;
    const calls: string[] = [];
    const consumer = bus(app);
    consumer.consumes(`${topic}:1.0`, (ctx) => { calls.push(ctx.payload.text); if (calls.length === 1) throw new Error("first delivery fails"); }, { validate: false });
    const producer = bus("smoke-dlq-producer");
    producer.publishes(`${topic}:1.0`, { validate: false });
    const admin = new AzureFailedMessageAdmin(opts);
    const management = new ServiceBusAdministrationClient(AZURE!);
    try {
      await consumer.start(); await producer.start();
      const sent = String(await producer.publish(topic, { text: "doomed" }));
      const count = await eventually(() => admin.countEvents(topic, app), (c) => c.count === 1);
      expect([count.count, count.exact, count.method]).toEqual([1, true, "management-api"]);
      const [record] = await admin.inspectEvents(topic, app);
      expect(record).toMatchObject({ messageId: sent, nativeReason: "fault", failureStage: "consumer-processing", consumerApplication: app, originalDestination: `${topic}/Subscriptions/${app}` });
      const report = await admin.replayEvents(topic, app, { messageIds: [sent] });
      expect(report.messageIds).toEqual([sent]); expect(report.failure).toBeNull();
      await until(() => calls.length === 2);
      expect((await eventually(() => admin.countEvents(topic, app), (c) => c.count === 0)).count).toBe(0);
    } finally {
      await producer.stop().catch(() => {}); await consumer.stop().catch(() => {}); await admin.close();
      await management.deleteTopic(topic).catch(() => {});
    }
  }, 240_000);

  it("a faulting command is dead-lettered and replayed, and a broker dead-letter keeps its own reason", async () => {
    const r = run(), contract = `smoke.cmddlq.${letters(r)}`, rawContract = `smoke.rawdlq.${letters(r)}`, app = `smoke-cmddlq-${r}`;
    const queue = `${app}/${contract}._command`, rawQueue = `${app}/${rawContract}._command`;
    const calls: string[] = [];
    const receiver = bus(app);
    receiver.handles(`${contract}:1.0`, (ctx) => { calls.push(ctx.payload.text); if (calls.length === 1) throw new Error("first delivery fails"); }, { validate: false });
    const sender = bus("smoke-cmddlq-sender");
    sender.sends(`${contract}:1.0`, { validate: false });
    const admin = new AzureFailedMessageAdmin(opts);
    const management = new ServiceBusAdministrationClient(AZURE!);
    const client = new ServiceBusClient(AZURE!);
    try {
      await receiver.start(); await sender.start();
      let sent = "";
      const t0 = Date.now();
      for (;;) {   // a just-created queue is not immediately sendable on a real namespace
        try { sent = String(await sender.send(contract, app, { text: "doomed" })); break; } catch (ex) { if (!(ex instanceof EndpointNotFoundError) || Date.now() - t0 > 60_000) throw ex; await wait(1000); }
      }
      const count = await eventually(() => admin.countCommands(app, contract), (c) => c.count === 1);
      expect([count.count, count.exact, count.method]).toEqual([1, true, "management-api"]);
      const [record] = await admin.inspectCommands(app, contract);
      expect(record).toMatchObject({ messageId: sent, nativeReason: "fault", originalDestination: queue });
      const report = await admin.replayCommands(app, contract, { messageIds: [sent] });
      expect(report.messageIds).toEqual([sent]); expect(report.failure).toBeNull();
      await until(() => calls.length === 2);

      // A broker dead-letter: the queue allows one delivery, so one abandoned receive moves the message with the broker's own reason.
      await management.createQueue(rawQueue, { maxDeliveryCount: 1 });
      const raw = client.createSender(rawQueue);
      await raw.sendMessages({ body: Buffer.from('{"text":"raw"}'), applicationProperties: { "x-message-id": "raw-1", "x-message-type": rawContract, "x-contract-version": "1.0" } });
      await raw.close();
      const recv = client.createReceiver(rawQueue, { receiveMode: "peekLock" });
      const [message] = await recv.receiveMessages(1, { maxWaitTimeInMs: 30_000 });
      expect(message).toBeDefined();
      await recv.abandonMessage(message!);
      await recv.close();
      const parked = await eventually(() => admin.inspectCommands(app, rawContract), (rs) => rs.length === 1);
      expect(parked).toHaveLength(1);
      expect(parked[0]!.nativeReason).toBe("MaxDeliveryCountExceeded");
      expect(parked[0]!.failureStage).toBeNull();
    } finally {
      await sender.stop().catch(() => {}); await receiver.stop().catch(() => {}); await admin.close(); await client.close().catch(() => {});
      await management.deleteQueue(queue).catch(() => {}); await management.deleteQueue(rawQueue).catch(() => {});
    }
  }, 300_000);
});

awsReal("failed messages against a real account", () => {
  const region = process.env.AWS_REGION ?? process.env.AWS_DEFAULT_REGION ?? "us-east-2";
  const PREFIX = "ptsmoke-";
  const options = (extra: Partial<AwsSnsSqsOptions> = {}) => ({ region, namePrefix: PREFIX, provisioningMode: TransportProvisioningMode.CreateIfMissing, waitTimeSeconds: 2, visibilityTimeoutSeconds: 30, ...extra }) as AwsSnsSqsOptions;
  const bus = (app: string, extra: Partial<AwsSnsSqsOptions> = {}) => new Messaging({ applicationName: app, transport: new AwsSnsSqsTransport(app, options(extra)), ...bounded });
  const sqs = new SQSClient({ region }), sns = new SNSClient({ region });
  const dropQueues = async (names: string[]) => { for (const n of names) { try { await sqs.send(new DeleteQueueCommand({ QueueUrl: (await sqs.send(new GetQueueUrlCommand({ QueueName: n }))).QueueUrl! })); } catch { /* gone */ } } };
  const dropTopic = async (name: string) => { try { await sns.send(new DeleteTopicCommand({ TopicArn: (await sns.send(new CreateTopicCommand({ Name: name }))).TopicArn! })); } catch { /* gone */ } };
  const depth = async (name: string) => {
    const url = (await sqs.send(new GetQueueUrlCommand({ QueueName: name }))).QueueUrl!;
    const a = (await sqs.send(new GetQueueAttributesCommand({ QueueUrl: url, AttributeNames: ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"] }))).Attributes!;
    return Number(a.ApproximateNumberOfMessages) + Number(a.ApproximateNumberOfMessagesNotVisible);
  };

  it("a faulting command is parked, counted, inspected and replayed", async () => {
    const r = run(), contract = `smoke.park.${letters(r)}`, endpoint = `tsrecv${r}`;
    const queue = commandQueueFor(PREFIX, endpoint, contract);
    const calls: string[] = [];
    const receiver = bus(endpoint);
    receiver.handles(`${contract}:1.0`, (ctx) => { calls.push(ctx.payload.text); if (calls.length === 1) throw new Error("first delivery fails"); }, { validate: false });
    const sender = bus("tssender");
    sender.sends(`${contract}:1.0`, { validate: false });
    const admin = new AwsFailedMessageAdmin(options());
    try {
      await receiver.start(); await sender.start();
      let sent = "";
      const t0 = Date.now();
      for (;;) { try { sent = String(await sender.send(contract, endpoint, { text: "doomed" })); break; } catch (ex) { if (!(ex instanceof EndpointNotFoundError) || Date.now() - t0 > 60_000) throw ex; await wait(1000); } }
      const count = await eventually(() => admin.countCommands(endpoint, contract), (c) => c.count === 1, 90_000);
      expect([count.count, count.method]).toEqual([1, "sqs-approximate"]);
      const [record] = await eventually(() => admin.inspectCommands(endpoint, contract), (rs) => rs.length === 1, 90_000);
      expect(record).toMatchObject({ messageId: sent, nativeReason: "fault", failureStage: "consumer-processing", attempts: null });
      let report = await admin.replayCommands(endpoint, contract, { messageIds: [sent] });
      for (let i = 0; i < 30 && report.messageIds.length === 0; i++) { await wait(3000); report = await admin.replayCommands(endpoint, contract, { messageIds: [sent] }); }   // the inspect released it: invisible until its visibility timeout ends
      expect(report.messageIds).toEqual([sent]); expect(report.failure).toBeNull();
      await until(() => calls.length === 2, 90_000);
    } finally {
      await sender.stop().catch(() => {}); await receiver.stop().catch(() => {}); admin.close();
      await dropQueues([queue, parkingQueueFor(queue)]);
    }
  }, 300_000);

  it("SQS redrives a message received maxReceiveCount times and the admin sees it with no reason", async () => {
    const r = run(), topic = `smoke.redrive.${letters(r)}`, app = `tsredrive${r}`;
    const queue = queueFor(PREFIX, app, topic), parking = parkingQueueFor(queue);
    const admin = new AwsFailedMessageAdmin(options());
    const consumer = bus(app, { maxReceiveCount: 2 });
    consumer.consumes(`${topic}:1.0`, () => {}, { validate: false });
    try {
      await consumer.start(); await consumer.stop();   // creates the topic, the queue (redrive after 2 receives), the parking queue and the subscription
      const url = (await sqs.send(new GetQueueUrlCommand({ QueueName: queue }))).QueueUrl!;
      const arn = (await sns.send(new CreateTopicCommand({ Name: topicFor(PREFIX, topic) }))).TopicArn!;
      await sns.send(new PublishCommand({ TopicArn: arn, Message: JSON.stringify({ payload: { text: "x" } }), MessageAttributes: { "polytransit-headers": { DataType: "String", StringValue: JSON.stringify({ "x-message-id": "redrive-1", "x-message-type": topic, "x-contract-version": "1.0" }) } } }));
      for (let i = 0; i < 2; i++) {   // received twice and never deleted
        let got: unknown[] = [];
        const t0 = Date.now();
        while (got.length === 0 && Date.now() - t0 < 60_000) got = (await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 1, WaitTimeSeconds: 5, VisibilityTimeout: 1 }))).Messages ?? [];
        expect(got.length).toBeGreaterThan(0);
        await wait(2000);
      }
      expect((await sqs.send(new ReceiveMessageCommand({ QueueUrl: url, MaxNumberOfMessages: 1, WaitTimeSeconds: 2, VisibilityTimeout: 1 }))).Messages ?? []).toHaveLength(0);   // the receive past the limit moves it
      expect(await eventually(() => depth(parking), (d) => d === 1, 120_000)).toBe(1);
      const [record] = await eventually(() => admin.inspectEvents(topic, app), (rs) => rs.length === 1, 60_000);
      expect(record!.nativeReason).toBeNull();
      expect(record!.messageId).toBe("redrive-1");
      expect(record!.provider).toBe("aws-sns-sqs");
    } finally {
      await consumer.stop().catch(() => {}); admin.close();
      await dropQueues([queue, parking]); await dropTopic(topicFor(PREFIX, topic));
    }
  }, 300_000);

  it("SNS delivers an undeliverable message to the subscription dead-letter queue", async () => {
    const r = run(), topic = `smoke.sdl.${letters(r)}`, app = `tssdl${r}`;
    const queue = queueFor(PREFIX, app, topic), sdl = subscriptionDeadLetterQueueFor(queue), topicName = topicFor(PREFIX, topic);
    const admin = new AwsFailedMessageAdmin(options());
    try {
      const arn = (await sns.send(new CreateTopicCommand({ Name: topicName }))).TopicArn!;
      const sdlUrl = (await sqs.send(new CreateQueueCommand({ QueueName: sdl }))).QueueUrl!;
      const sdlArn = (await sqs.send(new GetQueueAttributesCommand({ QueueUrl: sdlUrl, AttributeNames: ["QueueArn"] }))).Attributes!.QueueArn!;
      // Let SNS write to the dead-letter queue, but leave the consumer queue without any policy: SNS may not deliver to it.
      await sqs.send(new SetQueueAttributesCommand({ QueueUrl: sdlUrl, Attributes: { Policy: JSON.stringify({ Version: "2012-10-17", Statement: [{ Effect: "Allow", Principal: { Service: "sns.amazonaws.com" }, Action: "sqs:SendMessage", Resource: sdlArn, Condition: { ArnEquals: { "aws:SourceArn": arn } } }] }) } }));
      const badUrl = (await sqs.send(new CreateQueueCommand({ QueueName: queue }))).QueueUrl!;
      const badArn = (await sqs.send(new GetQueueAttributesCommand({ QueueUrl: badUrl, AttributeNames: ["QueueArn"] }))).Attributes!.QueueArn!;
      await sns.send(new SubscribeCommand({ TopicArn: arn, Protocol: "sqs", Endpoint: badArn, ReturnSubscriptionArn: true, Attributes: { RawMessageDelivery: "true", RedrivePolicy: JSON.stringify({ deadLetterTargetArn: sdlArn }) } }));
      const mid = randomUUID();
      await sns.send(new PublishCommand({ TopicArn: arn, Message: '{"payload":{"text":"x"}}', MessageAttributes: { "polytransit-headers": { DataType: "String", StringValue: JSON.stringify({ "x-message-id": mid, "x-message-type": topic, "x-contract-version": "1.0" }) } } }));
      const records = await eventually(() => admin.inspectSubscriptionFailures(topic, app), (rs) => rs.length === 1, 180_000);
      expect(records).toHaveLength(1);
      // A real SNS gives no reason: it adds no ERROR_CODE/ERROR_MESSAGE (an emulator does), so the record says nothing rather than inventing one.
      expect(records[0]).toMatchObject({ failureStage: "publish-to-subscription", messageId: mid, nativeAddress: sdl, nativeReason: null, nativeDescription: null });
      expect((await admin.countSubscriptionFailures(topic, app)).count).toBe(1);
    } finally {
      admin.close();
      await dropQueues([queue, sdl]); await dropTopic(topicName);
    }
  }, 300_000);
});
