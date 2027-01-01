import { useQuery } from '@tanstack/react-query';
import { useId } from 'react';
import { useApi } from '../api/context';
import type { MetricSource, QueueMetric } from '../api/schemas';
import { formatTime, providerName } from '../format';

const sourceName: Record<MetricSource['type'], string> = {
  rabbitmqmanagement: 'RabbitMQ management API',
  azuremonitor: 'Azure Monitor',
  cloudwatch: 'AWS CloudWatch',
};

const duration = (seconds: number): string => (seconds % 60 === 0 ? `${(seconds / 60).toString()} min` : `${seconds.toString()} s`);

const number = (value: number | null): string => (value === null ? 'Not reported' : value.toLocaleString());

const rate = (value: number | null): string => (value === null ? 'Not reported' : `${value.toLocaleString(undefined, { maximumFractionDigits: 2 })} /s`);

function Row({ metric }: { metric: QueueMetric }) {
  return (
    <tr>
      <td className="px-3 py-2 align-top">{providerName(metric.provider)} · {metric.destination}<span className="block break-all text-xs text-slate-700">{metric.entity}</span></td>
      <td className="px-3 py-2 align-top">{number(metric.depth)}</td>
      <td className="px-3 py-2 align-top">{number(metric.inFlight)}</td>
      <td className="px-3 py-2 align-top">{rate(metric.ratePerSecond)}</td>
      <td className="px-3 py-2 align-top">
        <time dateTime={metric.asOf}>{formatTime(metric.asOf)}</time>
        {metric.stale ? <span className="ml-2 rounded bg-amber-100 px-1.5 py-0.5 text-xs font-medium text-amber-950 ring-1 ring-amber-700">Stale</span> : null}
      </td>
    </tr>
  );
}

function Source({ source }: { source: MetricSource }) {
  const headingId = useId();
  return (
    <section aria-labelledby={headingId} className="mt-3">
      <h3 id={headingId} className="text-sm font-semibold text-slate-900">
        {source.name} <span className="font-normal text-slate-700">({sourceName[source.type]}; stale after {duration(source.freshnessLimitSeconds)})</span>
      </h3>
      {source.status === 'unavailable' ? (
        <p role="status" className="mt-1 text-sm text-slate-900"><span className="font-medium">Unavailable.</span> {source.error?.message ?? 'The metric source did not answer.'}</p>
      ) : source.metrics.length === 0 ? (
        <p className="mt-1 text-sm text-slate-700">This source has no figure for any queue of this environment yet.</p>
      ) : (
        <div className="mt-1 overflow-x-auto rounded-lg border border-slate-300 bg-white">
          <table className="min-w-full text-left text-sm">
            <caption className="sr-only">Queue metrics from {source.name}</caption>
            <thead className="bg-slate-100 text-slate-900">
              <tr>
                <th scope="col" className="px-3 py-2">Queue</th>
                <th scope="col" className="px-3 py-2">Waiting</th>
                <th scope="col" className="px-3 py-2">In flight</th>
                <th scope="col" className="px-3 py-2">Published</th>
                <th scope="col" className="px-3 py-2">As of</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-200">
              {source.metrics.map((m) => <Row key={`${m.provider}/${m.destination}`} metric={m} />)}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

/**
 * Queue depth and rates from the broker's own monitoring (US-015). It is a separate panel with its own request: what the monitoring says is advisory, is shown with its source and the time of the figure,
 * and is never added to or compared with the failed-message counts above (those are read from the failure destinations themselves). If it cannot be loaded, nothing else on the page changes.
 */
export function MetricsPanel({ environment }: { environment: string }) {
  const api = useApi();
  const headingId = useId();
  const query = useQuery({ queryKey: ['metrics', environment], queryFn: () => api.getMetrics(environment), refetchInterval: 60_000, retry: false });

  return (
    <section aria-labelledby={headingId} className="mt-8 rounded-lg border border-dashed border-slate-500 bg-slate-50 p-4">
      <h2 id={headingId} className="text-lg font-semibold text-slate-900">Queue metrics <span className="text-sm font-normal text-slate-700">(advisory, from monitoring)</span></h2>
      <p className="mt-1 text-xs text-slate-700">
        These figures come from the broker&rsquo;s monitoring, not from the failure destinations, and lag behind them. They are not the failed-message counts above and are never added to them.
      </p>
      <div aria-live="polite">
        {query.isPending ? <p className="mt-2 text-sm text-slate-700">Loading the metrics…</p> : null}
        {query.isError ? <p role="status" className="mt-2 text-sm text-slate-900"><span className="font-medium">Unavailable.</span> The metrics could not be loaded. Nothing else on this page depends on them.</p> : null}
        {query.data && query.data.sources.length === 0 ? <p className="mt-2 text-sm text-slate-900"><span className="font-medium">Not configured.</span> No metric source is set up for this environment.</p> : null}
      </div>
      {query.data?.sources.map((source) => <Source key={source.name} source={source} />)}
    </section>
  );
}
