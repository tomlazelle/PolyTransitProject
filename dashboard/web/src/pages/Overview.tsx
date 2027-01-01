import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { NotFoundError, UnexpectedResponseError } from '../api/client';
import { useApi } from '../api/context';
import { MetricsPanel } from '../components/MetricsPanel';
import { ProviderCard } from '../components/ProviderCard';
import { formatTime } from '../format';

export const overviewKey = (environment: string) => ['overview', environment] as const;

/** How the Overview fails, in words that never include what the API or a broker said. */
export function ErrorNotice({ error, onRetry }: { error: unknown; onRetry: () => void }) {
  const message = error instanceof UnexpectedResponseError
    ? 'The dashboard received an answer it does not understand, so it shows nothing from it.'
    : error instanceof NotFoundError
      ? 'This environment is not available to you.'
      : 'The overview could not be loaded.';
  return (
    <div role="alert" className="rounded-lg border border-red-700 bg-red-50 p-4 text-red-950">
      <p className="font-medium">{message}</p>
      {error instanceof NotFoundError ? null : (
        <button type="button" onClick={onRetry} className="mt-2 rounded-md border border-red-900 bg-white px-3 py-1 text-sm font-medium focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700">
          Try again
        </button>
      )}
    </div>
  );
}

export function OverviewPage({ environment }: { environment: string }) {
  const api = useApi();
  const queryClient = useQueryClient();
  const query = useQuery({
    queryKey: overviewKey(environment),
    queryFn: () => api.getOverview(environment),
    refetchInterval: 30_000,
  });

  // The Refresh button asks the host for new figures (the automatic refreshes accept its shared answer) and puts the result in place of the old one.
  const refresh = useMutation({
    // The advisory metrics are asked again with it (and never hold it up: a metrics failure leaves the old figures where they are).
    mutationFn: async () => {
      const [fresh, freshMetrics] = await Promise.all([api.getOverview(environment, true), api.getMetrics(environment, true).catch(() => null)]);
      return { fresh, freshMetrics };
    },
    onSuccess: ({ fresh, freshMetrics }) => {
      queryClient.setQueryData(overviewKey(environment), fresh);
      if (freshMetrics) queryClient.setQueryData(['metrics', environment], freshMetrics);
    },
  });
  const busy = query.isFetching || refresh.isPending;

  return (
    <div>
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h1 className="text-2xl font-semibold text-slate-900">Overview: {environment}</h1>
        <div className="flex items-center gap-3 text-sm text-slate-700">
          {query.data ? <span>Counts as of <time dateTime={query.data.generatedAt}>{formatTime(query.data.generatedAt)}</time></span> : null}
          <button
            type="button"
            disabled={busy}
            onClick={() => { refresh.mutate(); }}
            className="rounded-md border border-slate-500 bg-white px-3 py-1 font-medium text-slate-900 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700 disabled:opacity-60"
          >
            {busy ? 'Refreshing…' : 'Refresh'}
          </button>
        </div>
      </div>

      <div className="mt-4" aria-live="polite">
        {query.isPending ? <p className="text-slate-700">Loading the overview…</p> : null}
        {query.isError ? <ErrorNotice error={query.error} onRetry={() => { void query.refetch(); }} /> : null}
        {refresh.isError && !query.isError ? <ErrorNotice error={refresh.error} onRetry={() => { refresh.mutate(); }} /> : null}
        {query.data && query.data.providers.length === 0 ? <p className="text-slate-700">No provider is configured for this environment.</p> : null}
      </div>

      {query.data ? (
        <>
          <div className="mt-2 grid gap-4 md:grid-cols-2 xl:grid-cols-3">
            {query.data.providers.map((provider, index) => <ProviderCard key={`${provider.provider}-${index.toString()}`} provider={provider} />)}
          </div>
          <MetricsPanel environment={environment} />
          <p className="mt-6 text-xs text-slate-700">
            Every figure is what the broker reported when it was sampled, with the quality shown beside it. Exact is the broker&rsquo;s own number, approximate a broker estimate,
            and a bounded scan stopped at its limit, so the true number is at least that. The oldest failure is not shown here: finding it means reading messages, which the Overview does not do.
          </p>
        </>
      ) : null}
    </div>
  );
}
