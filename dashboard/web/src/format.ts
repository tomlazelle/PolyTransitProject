import type { CountQuality, FailureSource, InspectionEffect, ReplayOutcome, StageName } from './api/schemas';

const knownProviders: Record<string, string> = {
  rabbitmq: 'RabbitMQ',
  'azure-service-bus': 'Azure Service Bus',
  'aws-sns-sqs': 'AWS SNS/SQS',
};

export const providerName = (id: string): string => knownProviders[id] ?? id;

export const stageName: Record<FailureSource, string> = {
  consumerParking: 'Consumer parking queues',
  transferDeadLetter: 'Azure transfer dead letters',
  subscriptionDeliveryDeadLetter: 'SNS subscription-delivery DLQs',
};

export const stageHelp: Record<FailureSource, string> = {
  consumerParking: 'Where PolyTransit parks what a consumer could not process or what broke its contract.',
  transferDeadLetter: 'Messages Azure Service Bus could not forward between entities.',
  subscriptionDeliveryDeadLetter: 'Messages SNS could not deliver to a subscribed queue.',
};

export const qualityLabel: Record<CountQuality, string> = {
  exact: 'Exact',
  approximate: 'Approximate',
  boundedScan: 'Bounded scan (at least)',
};

/** A number is never shown without its caveat: a bounded scan is a floor, an approximate count a broker estimate. */
export const countText = (value: number, quality: CountQuality): string =>
  quality === 'boundedScan' ? `at least ${value.toLocaleString()}` : value.toLocaleString();

export const formatTime = (iso: string): string =>
  new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' }).format(new Date(iso));

/** The failure stage in words. `unknown` is a message whose stage could not be told: it is never guessed. */
export const failureStageName: Record<StageName, string> = {
  publishToSubscription: 'Delivery to a subscription',
  consumerProcessing: 'Consumer processing',
  validation: 'Contract validation',
  forwarding: 'Forwarding between entities',
  unknown: 'Unknown',
};

/** What looking at a message does on each broker. Shown (and acknowledged) before the first look in a session when it is anything but nothing. */
export const effectNotice: Record<Exclude<InspectionEffect, 'none'>, { title: string; text: string }> = {
  receiveAndRelease: {
    title: 'AWS SNS/SQS: looking receives and releases messages',
    text: 'SQS has no way to peek. To show these messages the dashboard receives them and releases them straight away. That raises each message\'s receive count and hides it from other readers for a short time. Nothing is deleted or settled.',
  },
  getAndRequeue: {
    title: 'RabbitMQ: looking takes messages and puts them back',
    text: 'RabbitMQ has no way to peek. To show these messages the dashboard takes them from the queue and puts them back straight away. They may change place in the queue and are briefly unavailable. Nothing is deleted or settled.',
  },
};

/** What happened to one message in a replay, in words. `unknown` is a send whose outcome is not known: it is never shown as a failure or as a success. */
export const replayOutcomeName: Record<ReplayOutcome, string> = {
  wouldReplay: 'Would be replayed',
  replayed: 'Replayed',
  skippedLocked: 'Skipped: held by someone else',
  notFound: 'Not found',
  unreplayable: 'Cannot be replayed',
  failed: 'Failed',
  incomplete: 'Not done',
  unknown: 'Unknown: it may have been sent',
};
