import { QueryClient } from '@tanstack/react-query';
import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { vi } from 'vitest';
import { App } from '../App';

export type Handler = (request: { path: string; init: RequestInit | undefined }) => Response | Promise<Response>;

export const json = (body: unknown, status = 200): Response =>
  new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });

export const session = (names: string[] = ['prod', 'staging'], roles: string[] = ['viewer'], registryIn: string[] = names) => ({
  user: { subject: 'user-1', name: 'Ada Operator' },
  roles,
  environments: names.map((name) => ({ name, registryConfigured: registryIn.includes(name), providers: [] })),
  csrfToken: 'csrf-token-1',
});

const hash = (n: number) => `sha256:${n.toString(16).padStart(64, '0')}`;
const version = (v: string, n: number) => ({ version: v, schemaType: 'json-schema', schemaVersion: '2020-12', hash: hash(n) });

export const catalog = () => ({
  contracts: [
    { name: 'orders.order-submitted', namespace: 'orders', latest: '1.10', versions: [version('1.0', 1), version('1.9', 2), version('1.10', 3)] },
    { name: 'payments.invoice-paid', namespace: 'payments', latest: '1.0', versions: [version('1.0', 4)] },
  ],
  namespaces: ['orders', 'payments'],
  total: 2,
  truncated: false,
});

const compatible = (against: string) => ({ mode: 'full', against, verdict: 'compatible', findings: [] });

export const contractDetail = (name = 'orders.order-submitted', v = '1.9', schema: unknown = { type: 'object', properties: { orderId: { type: 'string' } } }) => ({
  contract: { name, version: v, schemaType: 'json-schema', schemaVersion: '2020-12', hash: hash(2), schema },
  example: { example: { orderId: 'text' }, source: 'schema', verified: true },
  exampleAvailable: true,
});

export const changes = (name = 'orders.order-submitted') => ({
  name,
  versions: [
    { version: '1.0', hash: hash(1), previous: null, summary: null, compatibility: null },
    { version: '1.9', hash: hash(2), previous: '1.0', summary: { propertiesAdded: ['note'], propertiesRemoved: [], requiredAdded: [], requiredRemoved: [] }, compatibility: compatible('1.0') },
    { version: '1.10', hash: hash(3), previous: '1.9', summary: { propertiesAdded: ['channel'], propertiesRemoved: [], requiredAdded: [], requiredRemoved: [] }, compatibility: compatible('1.9') },
  ],
});

export const previewed = (outcome: 'created' | 'alreadyRegistered' = 'created') => ({
  name: 'orders.order-submitted', version: '1.11', outcome, hash: hash(9), comparedWithPrevious: true, compatibility: compatible('1.10'),
});

const sampledAt = '2026-12-31T10:00:00+00:00';
const count = (value: number, quality: 'exact' | 'approximate' | 'boundedScan', method: string) => ({ value, quality, method, sampledAt });

export const overview = (environment = 'prod') => ({
  environment,
  generatedAt: '2026-12-31T10:00:05+00:00',
  providers: [
    {
      provider: 'rabbitmq', health: 'ok',
      stages: [
        { source: 'consumerParking', status: 'ok', destinationCount: 2, failed: count(7, 'exact', 'management-api') },
        { source: 'transferDeadLetter', status: 'unsupported', destinationCount: 0, failed: null, reason: 'Transfer dead-letter queues are an Azure Service Bus concept.' },
        { source: 'subscriptionDeliveryDeadLetter', status: 'unsupported', destinationCount: 0, failed: null, reason: 'Subscription-delivery dead-letter queues are an AWS SNS/SQS concept.' },
      ],
    },
    {
      provider: 'aws-sns-sqs', health: 'degraded',
      stages: [
        { source: 'consumerParking', status: 'ok', destinationCount: 1, failed: count(12, 'approximate', 'sqs-queue-attributes') },
        { source: 'transferDeadLetter', status: 'unsupported', destinationCount: 0, failed: null, reason: 'Transfer dead-letter queues are an Azure Service Bus concept.' },
        { source: 'subscriptionDeliveryDeadLetter', status: 'error', destinationCount: 1, failed: null, error: { kind: 'timeout', message: 'The provider did not answer in time.' } },
      ],
    },
    {
      provider: 'azure-service-bus', health: 'ok',
      stages: [
        { source: 'consumerParking', status: 'ok', destinationCount: 1, failed: count(9, 'boundedScan', 'peek') },
        { source: 'transferDeadLetter', status: 'notConfigured', destinationCount: 0, failed: null, reason: 'No destination of this kind is configured for this provider.' },
        { source: 'subscriptionDeliveryDeadLetter', status: 'unsupported', destinationCount: 0, failed: null, reason: 'Subscription-delivery dead-letter queues are an AWS SNS/SQS concept.' },
      ],
    },
  ],
});

export type Effect = 'none' | 'getAndRequeue' | 'receiveAndRelease';

/** The configured destinations. Default: one Azure destination, which peeks and so needs no disclosure. */
export const destinations = (list: [provider: string, id: string, effect: Effect][] = [['azure-service-bus', 'billing-dlq', 'none']]) => ({
  environment: 'prod',
  destinations: list.map(([provider, id, effect]) => ({
    provider, id, kind: 'event', source: 'consumerParking', contract: null, application: null, inspectionEffect: effect,
    capabilities: { inspect: { allowed: true, reason: null }, count: { allowed: true, reason: null }, replay: { allowed: true, reason: null }, repairAndSend: { allowed: true, reason: null } },
  })),
});

export const failedRow = (over: Record<string, unknown> = {}) => ({
  provider: 'azure-service-bus', destination: 'billing-dlq', nativeAddress: 'orders.order-submitted/billing/$deadletterqueue', kind: 'event', source: 'consumerParking',
  messageId: 'm-1', contract: 'orders.order-submitted', contractVersion: '1.0', stage: 'consumerProcessing', consumerApplication: 'billing', sourceApplication: 'orders',
  reason: 'handler threw', lastFailedAt: '2026-12-31T09:00:00+00:00', attempts: 3, replayCount: 0, payloadRetrievable: true, sizeBytes: 120, effect: 'none', ...over,
});

export const failedList = (items: unknown[] = [failedRow()], over: Record<string, unknown> = {}, scan: Record<string, unknown> = {}) => ({
  environment: 'prod',
  items,
  nextToken: null,
  total: items.length,
  textWithheld: false,
  scan: {
    takenAt: '2026-12-31T10:00:00+00:00', examined: items.length, incomplete: false, limit: 500,
    destinations: [{ provider: 'azure-service-bus', destination: 'billing-dlq', nativeAddress: 'x', effect: 'none', examined: items.length, incomplete: false, notExamined: false, errorKind: null, error: null }],
    ...scan,
  },
  ...over,
});

export const failedDetail = (over: Record<string, unknown> = {}, registration: Record<string, unknown> = { state: 'registered', contract: 'orders.order-submitted', version: '1.0' }) => ({
  item: {
    provider: 'azure-service-bus', destination: 'billing-dlq', nativeAddress: 'orders.order-submitted/billing/$deadletterqueue', originalDestination: 'orders.order-submitted',
    messageId: 'm-1', contract: 'orders.order-submitted', contractVersion: '1.0', kind: 'event', source: 'consumerParking', stage: 'consumerProcessing',
    sourceApplication: 'orders', consumerApplication: 'billing', textWithheld: false, reason: 'handler threw', description: 'NullReferenceException in the handler', diagnostics: null,
    firstFailedAt: '2026-12-31T08:00:00+00:00', lastFailedAt: '2026-12-31T09:00:00+00:00', attempts: 3, correlationId: 'corr-1', causationId: null, traceParent: null,
    replayCount: 0, lastReplayedAt: null, replayedFrom: null, payloadRetrievable: true, sizeBytes: 120, inspectionEffect: 'none', ...over,
  },
  registration,
  incomplete: false,
});

export const revealed = (payload = '{"orderId":"o-1"}', over: Record<string, unknown> = {}) => ({
  messageId: 'm-1', payload, sizeBytes: payload.length, redactions: 1, redactionConfigured: true, diagnostics: null, ...over,
});

const pathOf = (input: RequestInfo | URL): string => (typeof input === 'string' ? input : input instanceof URL ? input.pathname : input.url);

export interface Harness {
  fetch: ReturnType<typeof vi.fn<(input: RequestInfo | URL, init?: RequestInit) => Promise<Response>>>;
  goToSignIn: ReturnType<typeof vi.fn<(returnPath: string) => void>>;
  queryClient: QueryClient;
  calls: () => string[];
  routes: Record<string, Handler>;
}

/** Renders the app against a scripted API. `routes` maps "METHOD path" to the answer; anything else fails the test loudly. */
export function renderApp(path: string, routes: Record<string, Handler>): Harness {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: 0 } } });
  const harness: Harness = {
    routes,
    queryClient,
    goToSignIn: vi.fn<(returnPath: string) => void>(),
    fetch: vi.fn<(input: RequestInfo | URL, init?: RequestInit) => Promise<Response>>((input, init) => {
      const path = pathOf(input);
      const key = `${init?.method ?? 'GET'} ${path}`;
      const handler = harness.routes[key];
      if (!handler) return Promise.reject(new Error(`Unexpected request: ${key}`));
      return Promise.resolve(handler({ path, init }));
    }),
    calls: () => harness.fetch.mock.calls.map(([input, init]) => `${init?.method ?? 'GET'} ${pathOf(input)}`),
  };
  render(
    <MemoryRouter initialEntries={[path]}>
      <App fetch={harness.fetch} goToSignIn={harness.goToSignIn} queryClient={queryClient} />
    </MemoryRouter>,
  );
  return harness;
}

export const replayItem = (over: Record<string, unknown> = {}) => ({
  messageId: 'm-1', outcome: 'wouldReplay', target: 'application billing', detail: 'Would be replayed. Nothing has changed.', stage: 'consumerProcessing', warnings: [], ...over,
});

export const replayPreview = (items: unknown[] = [replayItem()], over: Record<string, unknown> = {}) => ({
  dryRun: true, items, incomplete: false, requiresAcknowledgement: false, validationIds: [], batchLimit: 50, ...over,
});

export const RUN_ID = 'AbCdEfGhIjKlMnOpQrStUvWx';

export const replayStarted = () => ({ runId: RUN_ID, state: 'running', startedAt: '2026-12-31T10:00:00+00:00' });

export const replayRun = (over: Record<string, unknown> = {}) => ({
  runId: RUN_ID, state: 'finished', cancelRequested: false, provider: 'azure-service-bus', destination: 'billing-dlq', startedAt: '2026-12-31T10:00:00+00:00', messageCount: 1,
  finishedAt: '2026-12-31T10:00:05+00:00', items: [replayItem({ outcome: 'replayed', detail: 'Replayed.' })], incomplete: false, cancelled: false, auditRecorded: true, duplicateWarning: null, ...over,
});

// ---- repair (US-014) -----------------------------------------------------------------------------------------------------------------------

export const repairCheck = (over: Record<string, unknown> = {}) => ({
  valid: true, errors: [], errorsTruncated: false, changed: true,
  diff: [{ path: '$.note', kind: 'changed', before: '"old"', after: '"new"' }], diffTruncated: false,
  contract: { name: 'orders.order-submitted', version: '1.9' }, target: 'application billing', destination: 'orders.order-submitted/billing/$deadletterqueue',
  originalMessageId: 'm-1', ...over,
});

export const repairResult = (over: Record<string, unknown> = {}) => ({
  outcome: 'accepted', originalMessageId: 'm-1', newMessageId: '0b1d1c76-6f63-4a3e-a0a9-0d6b7b7f2c11', target: 'application billing',
  detail: 'The repaired message was accepted and the original was removed.', originalSettled: true, duplicateWarning: null, auditRecorded: true, ...over,
});

// ---- queue metrics (US-015) -------------------------------------------------------------------------------------------------------------------

export const queueMetric = (over: Record<string, unknown> = {}) => ({
  provider: 'rabbitmq', destination: 'orders-error', entity: 'billing.OrderPlaced._error', depth: 12, inFlight: 2, ratePerSecond: 1.5, asOf: '2026-12-31T10:00:00+00:00', stale: false, ...over,
});

export const metricSource = (over: Record<string, unknown> = {}) => ({
  name: 'rabbit-mgmt', type: 'rabbitmqmanagement', status: 'ok', freshnessLimitSeconds: 60, asOf: '2026-12-31T10:00:00+00:00', error: null, metrics: [queueMetric()], ...over,
});

export const metrics = (sources: unknown[] = [metricSource()]) => ({ environment: 'prod', generatedAt: '2026-12-31T10:00:05+00:00', sources });
