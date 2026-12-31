import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { useState } from 'react';
import { Link } from 'react-router';
import { useApi } from '../api/context';
import { RequestError } from '../components/RequestError';
import { useDebounced } from '../useDebounced';

export const CONTRACT_PUBLISHER = 'contract-publisher';
const focus = 'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700';

export const contractsKey = (environment: string, q = '', namespace = '') => ['contracts', environment, q, namespace] as const;

/** What the signed-in user may do with contracts here, from the session. It only decides what is offered: the host decides what is allowed. */
export function useContractAccess(environment: string): { configured: boolean; canPublish: boolean; ready: boolean } {
  const api = useApi();
  const session = useQuery({ queryKey: ['session'], queryFn: () => api.getSession() });
  const entry = session.data?.environments.find((e) => e.name === environment);
  return {
    ready: session.data !== undefined,
    configured: entry?.registryConfigured ?? false,
    canPublish: session.data?.roles.includes(CONTRACT_PUBLISHER) ?? false,
  };
}

export function NoRegistry() {
  return <p className="text-slate-700">No contract registry is configured for this environment, so there are no contracts to show here.</p>;
}

export function ContractsPage({ environment }: { environment: string }) {
  const api = useApi();
  const access = useContractAccess(environment);
  const [q, setQ] = useState('');
  const [namespace, setNamespace] = useState('');
  const search = useDebounced(q.trim(), 250);

  const query = useQuery({
    queryKey: contractsKey(environment, search, namespace),
    queryFn: () => api.getContracts(environment, { q: search, namespace }),
    enabled: access.configured,
    // Only so the namespace list does not empty while a search is in flight: the previous list itself is never shown as the answer to a new search.
    placeholderData: keepPreviousData,
  });

  if (!access.ready) return null;
  // After a failed refresh the query still holds its last answer. It is not shown: an error and an old list side by side would read as current.
  const data = query.isError || query.isPlaceholderData ? undefined : query.data;
  const namespaces = query.isError ? undefined : query.data?.namespaces;
  return (
    <div>
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h1 className="text-2xl font-semibold text-slate-900">Contracts: {environment}</h1>
        {access.configured && access.canPublish ? (
          <Link to={`/e/${environment}/contracts/publish`} className={`rounded-md border border-slate-500 bg-white px-3 py-1 text-sm font-medium text-slate-900 ${focus}`}>
            Publish a new version
          </Link>
        ) : null}
      </div>

      {!access.configured ? <div className="mt-4"><NoRegistry /></div> : (
        <>
          <form role="search" onSubmit={(e) => { e.preventDefault(); }} className="mt-4 flex flex-wrap items-end gap-3">
            <div>
              <label htmlFor="contract-search" className="block text-sm font-medium text-slate-900">Name or version</label>
              <input
                id="contract-search"
                type="search"
                value={q}
                maxLength={100}
                onChange={(e) => { setQ(e.target.value); }}
                className={`mt-1 w-64 rounded-md border border-slate-500 bg-white px-2 py-1 text-sm ${focus}`}
              />
            </div>
            <div>
              <label htmlFor="contract-namespace" className="block text-sm font-medium text-slate-900">Namespace</label>
              <select
                id="contract-namespace"
                value={namespace}
                onChange={(e) => { setNamespace(e.target.value); }}
                className={`mt-1 rounded-md border border-slate-500 bg-white px-2 py-1 text-sm ${focus}`}
              >
                <option value="">All</option>
                {(namespaces ?? (namespace ? [namespace] : [])).map((n) => <option key={n} value={n}>{n}</option>)}
              </select>
            </div>
          </form>

          <div className="mt-4" aria-live="polite" aria-busy={query.isFetching}>
            {query.isPending || query.isPlaceholderData ? <p className="text-slate-700">Loading the contracts…</p> : null}
            {query.isError ? <RequestError error={query.error} what="The contracts" onRetry={() => { void query.refetch(); }} /> : null}
            {data && data.contracts.length === 0 ? <p className="text-slate-700">No contract matches.</p> : null}
          </div>

          {data && data.contracts.length > 0 ? (
            <>
              <ul className="mt-2 divide-y divide-slate-300 rounded-lg border border-slate-300 bg-white">
                {data.contracts.map((c) => (
                  <li key={c.name} className="p-3">
                    <p className="font-medium text-slate-900">
                      <Link to={`/e/${environment}/contracts/${c.name}/${c.latest}`} className={`underline ${focus}`}>{c.name}</Link>
                    </p>
                    <p className="mt-1 text-sm text-slate-700">
                      Versions:{' '}
                      {c.versions.map((v, index) => (
                        <span key={v.version}>
                          {index > 0 ? ', ' : ''}
                          <Link to={`/e/${environment}/contracts/${c.name}/${v.version}`} className={`text-blue-900 underline ${focus}`}>{v.version}</Link>
                        </span>
                      ))}
                    </p>
                  </li>
                ))}
              </ul>
              <p className="mt-2 text-sm text-slate-700">
                {data.truncated ? `Showing the first ${data.contracts.length.toString()} of ${data.total.toString()} contracts. Narrow the search to see the rest.` : `${data.total.toString()} contract${data.total === 1 ? '' : 's'}.`}
              </p>
            </>
          ) : null}
        </>
      )}
    </div>
  );
}
