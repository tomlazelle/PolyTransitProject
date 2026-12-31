import type { CountQuality, FailureSource } from './api/schemas';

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
