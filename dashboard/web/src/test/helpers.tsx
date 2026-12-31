import { QueryClient } from '@tanstack/react-query';
import { render } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { vi } from 'vitest';
import { App } from '../App';

export type Handler = (request: { path: string; init: RequestInit | undefined }) => Response | Promise<Response>;

export const json = (body: unknown, status = 200): Response =>
  new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });

export const session = (names: string[] = ['prod', 'staging']) => ({
  user: { subject: 'user-1', name: 'Ada Operator' },
  roles: ['viewer'],
  environments: names.map((name) => ({ name, providers: [] })),
  csrfToken: 'csrf-token-1',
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
