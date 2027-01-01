import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import axe from 'axe-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { json, metricSource, metrics, overview, queueMetric, renderApp, session, type Handler } from '../test/helpers';

const METRICS = 'GET /api/environments/prod/metrics';

const signedIn = (extra: Record<string, Handler> = {}): Record<string, Handler> => ({
  'GET /api/session': () => json(session(['prod', 'staging'], ['viewer'], ['prod'])),
  'GET /api/environments/prod/overview': () => json(overview()),
  ...extra,
});

afterEach(() => { vi.restoreAllMocks(); });

const panel = async () => within(await screen.findByRole('region', { name: /Queue metrics/ }));

describe('queue metrics on the Overview (US-015)', () => {
  it('shows each figure with its source, the time of the figure and the freshness limit', async () => {
    renderApp('/e/prod/overview', signedIn({ [METRICS]: () => json(metrics()) }));
    const p = await panel();
    expect(await p.findByRole('heading', { name: /rabbit-mgmt/ })).toHaveTextContent('RabbitMQ management API; stale after 1 min');
    const table = p.getByRole('table', { name: 'Queue metrics from rabbit-mgmt' });
    expect(within(table).getByText('12')).toBeInTheDocument();
    expect(within(table).getByText('1.5 /s')).toBeInTheDocument();
    expect(table.querySelector('time')).toHaveAttribute('datetime', '2026-12-31T10:00:00+00:00');
    expect(p.queryByText('Stale')).not.toBeInTheDocument();
  });

  it('marks a figure older than its source\'s limit as stale', async () => {
    renderApp('/e/prod/overview', signedIn({ [METRICS]: () => json(metrics([metricSource({ name: 'cw', type: 'cloudwatch', freshnessLimitSeconds: 300, metrics: [queueMetric({ stale: true })] })])) }));
    const p = await panel();
    expect(await p.findByText('Stale')).toBeInTheDocument();
    expect(p.getByRole('heading', { name: /AWS CloudWatch; stale after 5 min/ })).toBeInTheDocument();
  });

  it('says not configured when there is no source, and the rest of the Overview is there', async () => {
    renderApp('/e/prod/overview', signedIn({ [METRICS]: () => json(metrics([])) }));
    const p = await panel();
    expect(await p.findByText('Not configured.')).toBeInTheDocument();
    expect(await screen.findByRole('heading', { name: 'Overview: prod' })).toBeInTheDocument();
    expect(await screen.findByText('RabbitMQ')).toBeInTheDocument();   // the provider cards and their counts are untouched
  });

  it('shows one source as unavailable with the host\'s wording, and another source is unaffected', async () => {
    renderApp('/e/prod/overview', signedIn({
      [METRICS]: () => json(metrics([
        metricSource({ name: 'broken', type: 'azuremonitor', status: 'unavailable', asOf: null, metrics: [], error: { kind: 'unauthorized', message: 'The metric source refused the dashboard\'s read-only identity.' } }),
        metricSource({ name: 'fine' }),
      ])),
    }));
    const p = await panel();
    expect(await p.findByText(/refused the dashboard's read-only identity/)).toBeInTheDocument();
    expect(p.getByText('Unavailable.')).toBeInTheDocument();
    expect(p.getByRole('table', { name: 'Queue metrics from fine' })).toBeInTheDocument();
  });

  it('shows a request that failed as unavailable and leaves the counts and the page alone', async () => {
    renderApp('/e/prod/overview', signedIn({ [METRICS]: () => json({ status: 500 }, 500) }));
    const p = await panel();
    expect(await p.findByText(/could not be loaded/)).toBeInTheDocument();
    expect(await screen.findByRole('heading', { name: 'Overview: prod' })).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();   // not an error of the page
  });

  it('shows a value the source did not give as not reported, never as zero', async () => {
    renderApp('/e/prod/overview', signedIn({ [METRICS]: () => json(metrics([metricSource({ metrics: [queueMetric({ depth: 0, inFlight: null, ratePerSecond: null })] })])) }));
    const p = await panel();
    const row = (await p.findByText('orders-error', { exact: false })).closest('tr') as HTMLElement;
    expect(within(row).getAllByText('Not reported')).toHaveLength(2);
    expect(within(row).getByText('0')).toBeInTheDocument();   // a genuine zero stays a zero
  });

  it('keeps the metrics apart from the failed-message counts and says so', async () => {
    renderApp('/e/prod/overview', signedIn({ [METRICS]: () => json(metrics()) }));
    const p = await panel();
    expect(await p.findByText(/never added to them/)).toBeInTheDocument();
    expect(p.queryByText('7')).not.toBeInTheDocument();   // the count of the Overview is not in this panel
  });

  it('shows markup in a queue name as text', async () => {
    renderApp('/e/prod/overview', signedIn({ [METRICS]: () => json(metrics([metricSource({ metrics: [queueMetric({ entity: '<img src=x onerror=alert(1)>' })] })])) }));
    const p = await panel();
    expect(await p.findByText('<img src=x onerror=alert(1)>')).toBeInTheDocument();
    expect(document.querySelectorAll('img')).toHaveLength(0);
  });

  it('asks for fresh metrics when the Overview is refreshed, and a failing refresh leaves the old figures', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/overview', signedIn({
      [METRICS]: () => json(metrics([metricSource({ metrics: [queueMetric({ depth: 12 })] })])),
      [`${METRICS}?refresh=true`]: () => json({ status: 500 }, 500),
      'GET /api/environments/prod/overview?refresh=true': () => json(overview()),
    }));
    const p = await panel();
    await p.findByText('12');
    await user.click(screen.getByRole('button', { name: 'Refresh' }));
    await waitFor(() => { expect(h.calls()).toContain(`${METRICS}?refresh=true`); });
    expect(p.getByText('12')).toBeInTheDocument();
  });

  it('has no accessibility violations', async () => {
    renderApp('/e/prod/overview', signedIn({ [METRICS]: () => json(metrics([metricSource({ metrics: [queueMetric({ stale: true })] }), metricSource({ name: 'down', status: 'unavailable', metrics: [], asOf: null, error: { kind: 'timeout', message: 'The metric source did not answer in time.' } })])) }));
    const p = await panel();
    await p.findByRole('table');
    const results = await axe.run(document.body, { rules: { 'color-contrast': { enabled: false } } });
    expect(results.violations.map((v) => `${v.id}: ${v.help}`)).toEqual([]);
  });
});
