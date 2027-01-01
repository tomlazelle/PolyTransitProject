import { useInfiniteQuery, useQuery } from '@tanstack/react-query';
import { useCallback, useState } from 'react';
import { Link, useLocation, useSearchParams } from 'react-router';
import type { FailedSearch } from '../api/client';
import { useApi } from '../api/context';
import { stageNameSchema, type DestinationScan, type FailedRow } from '../api/schemas';
import { InspectionNotice } from '../components/InspectionNotice';
import { ReplayPanel } from '../components/ReplayPanel';
import { RequestError } from '../components/RequestError';
import { useDisclosure } from '../disclosure';
import { failureStageName, formatTime, providerName, stageName } from '../format';

const focus = 'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700';
const input = `mt-1 rounded-md border border-slate-500 bg-white px-2 py-1 text-sm ${focus}`;

export const REPLAYER = 'replayer';

const FILTERS = ['provider', 'destination', 'application', 'contract', 'stage', 'messageId'] as const;
type Filters = Record<(typeof FILTERS)[number], string>;

const emptyFilters = (): Filters => ({ provider: '', destination: '', application: '', contract: '', stage: '', messageId: '' });

/** The filters in the address, so a reload, a bookmark and the link from a contract all open the same search. Anything that is not a known filter is ignored. */
const filtersFrom = (params: URLSearchParams): Filters => {
  const filters = emptyFilters();
  for (const key of FILTERS) filters[key] = (params.get(key) ?? '').slice(0, 256);
  if (filters.stage && !stageNameSchema.safeParse(filters.stage).success) filters.stage = '';
  return filters;
};

const toSearch = (filters: Filters): FailedSearch => Object.fromEntries(Object.entries(filters).filter(([, v]) => v !== ''));

const rowKey = (r: Pick<FailedRow, 'provider' | 'destination' | 'messageId'>): string => `${r.provider}\n${r.destination}\n${r.messageId ?? ''}`;

const destinationName = (s: Pick<DestinationScan, 'provider' | 'destination'>): string => `${providerName(s.provider)} · ${s.destination}`;

/** The search form is rebuilt whenever the address changes (Back, Forward, a link), so what the form shows is always what the results are for. */
export function FailedMessagesPage({ environment }: { environment: string }) {
  const [params] = useSearchParams();
  return <FailedMessagesView key={params.toString()} environment={environment} />;
}

function FailedMessagesView({ environment }: { environment: string }) {
  const api = useApi();
  const location = useLocation();
  const [params, setParams] = useSearchParams();
  const applied = filtersFrom(params);
  const [draft, setDraft] = useState<Filters>(applied);
  // A search is a deliberate act: looking touches messages on SQS and RabbitMQ, so typing never starts one. Searching again with the same words takes a new look.
  const [look, setLook] = useState(0);

  // Replay (US-013): a replayer may pick messages of one destination and preview, then replay them.
  const session = useQuery({ queryKey: ['session'], queryFn: () => api.getSession() });
  const canReplay = session.data?.roles.includes(REPLAYER) ?? false;
  const [selected, setSelected] = useState<FailedRow[]>([]);
  const [replayBusy, setReplayBusy] = useState(false);
  const [replayed, setReplayed] = useState(false);
  const clearSelection = useCallback(() => { setSelected([]); }, []);
  const markReplayed = useCallback(() => { setReplayed(true); }, []);

  const destinations = useQuery({ queryKey: ['destinations', environment], queryFn: () => api.getDestinations(environment) });
  const all = destinations.data?.destinations ?? [];
  const inScope = all.filter((d) => (!applied.provider || d.provider === applied.provider) && (!applied.destination || d.id === applied.destination) && d.capabilities.inspect.allowed);
  const disclosure = useDisclosure(inScope.map((d) => d.inspectionEffect));
  const ready = destinations.isSuccess && disclosure.pending.length === 0;

  const list = useInfiniteQuery({
    queryKey: ['failed', environment, applied, look],
    queryFn: ({ pageParam }) => api.getFailed(environment, pageParam ? { token: pageParam } : toSearch(applied)),
    initialPageParam: '',
    getNextPageParam: (last) => last.nextToken ?? undefined,
    enabled: ready,
    // Every look at SQS or RabbitMQ touches messages, and a page's continuation belongs to the look that made it: nothing here refetches by itself.
    retry: false,
    staleTime: Infinity,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    refetchOnMount: false,
  });

  const submit = (e: React.SyntheticEvent) => {
    e.preventDefault();
    if (replayBusy) return;   // a replay is being followed on this page: a new search would drop it
    const wanted = { ...draft, messageId: draft.messageId.trim() };
    // New words change the address, and the address is what the look is keyed on; the same words again are a request to look again.
    setSelected([]);
    setReplayed(false);
    if (FILTERS.every((key) => wanted[key] === applied[key])) setLook((n) => n + 1);
    else setParams(new URLSearchParams(Object.entries(toSearch(wanted))));
  };

  const providers = [...new Set(all.map((d) => d.provider))];
  const destinationChoices = all.filter((d) => !draft.provider || d.provider === draft.provider);
  const failedFirst = list.isError && !list.isFetchNextPageError;
  const pages = failedFirst ? [] : (list.data?.pages ?? []);
  const rows = pages.flatMap((p) => p.items);
  const scan = pages[0]?.scan;
  const textWithheld = pages[0]?.textWithheld ?? false;
  const lookup = applied.messageId !== '';

  return (
    <div>
      <h1 className="text-2xl font-semibold text-slate-900">Failed messages: {environment}</h1>

      <form role="search" onSubmit={submit} className="mt-4 flex flex-wrap items-end gap-3">
        <div>
          <label htmlFor="f-provider" className="block text-sm font-medium text-slate-900">Provider</label>
          <select id="f-provider" value={draft.provider} onChange={(e) => { setDraft({ ...draft, provider: e.target.value, destination: '' }); }} className={input}>
            <option value="">All</option>
            {providers.map((p) => <option key={p} value={p}>{providerName(p)}</option>)}
          </select>
        </div>
        <div>
          <label htmlFor="f-destination" className="block text-sm font-medium text-slate-900">Destination</label>
          <select id="f-destination" value={draft.destination} onChange={(e) => { setDraft({ ...draft, destination: e.target.value }); }} className={input}>
            <option value="">All</option>
            {destinationChoices.map((d) => <option key={`${d.provider}/${d.id}`} value={d.id}>{`${d.id} (${stageName[d.source]})`}</option>)}
          </select>
        </div>
        <div>
          <label htmlFor="f-stage" className="block text-sm font-medium text-slate-900">Failure stage</label>
          <select id="f-stage" value={draft.stage} onChange={(e) => { setDraft({ ...draft, stage: e.target.value }); }} className={input}>
            <option value="">All</option>
            {stageNameSchema.options.map((s) => <option key={s} value={s}>{failureStageName[s]}</option>)}
          </select>
        </div>
        <div>
          <label htmlFor="f-contract" className="block text-sm font-medium text-slate-900">Contract</label>
          <input id="f-contract" value={draft.contract} maxLength={256} onChange={(e) => { setDraft({ ...draft, contract: e.target.value }); }} className={`${input} w-56`} />
        </div>
        <div>
          <label htmlFor="f-application" className="block text-sm font-medium text-slate-900">Application</label>
          <input id="f-application" value={draft.application} maxLength={256} onChange={(e) => { setDraft({ ...draft, application: e.target.value }); }} className={`${input} w-40`} />
        </div>
        <div>
          <label htmlFor="f-message-id" className="block text-sm font-medium text-slate-900">Message id</label>
          <input id="f-message-id" value={draft.messageId} maxLength={256} onChange={(e) => { setDraft({ ...draft, messageId: e.target.value }); }} className={`${input} w-56`} />
        </div>
        <button type="submit" disabled={replayBusy} className={`rounded-md border border-slate-900 bg-slate-900 px-3 py-1 text-sm font-medium text-white disabled:opacity-60 ${focus}`}>Search</button>
      </form>

      <div className="mt-4 space-y-3" aria-live="polite" aria-busy={list.isFetching}>
        {destinations.isPending ? <p className="text-slate-700">Loading the destinations…</p> : null}
        {destinations.isError ? <RequestError error={destinations.error} what="The destinations" onRetry={() => { void destinations.refetch(); }} /> : null}
        {destinations.isSuccess && all.length === 0 ? <p className="text-slate-700">No failure destination is configured for this environment.</p> : null}
        {destinations.isSuccess && disclosure.pending.length > 0 ? <InspectionNotice effects={disclosure.pending} onAcknowledge={disclosure.acknowledge} /> : null}
        {ready && list.isPending ? <p className="text-slate-700">Looking at the failure destinations…</p> : null}
        {failedFirst ? <RequestError error={list.error} what="The failed messages" onRetry={() => { setLook((n) => n + 1); }} /> : null}
      </div>

      {scan ? <ScanSummary scan={scan} shown={rows.length} total={pages[0]?.total ?? 0} /> : null}

      {scan && rows.length === 0 && !failedFirst ? (
        <p className="mt-4 text-slate-700">
          {lookup ? 'No message with that id was found in the failure destinations of this environment.' : 'No failed messages were found with these filters.'}
        </p>
      ) : null}

      {replayed ? <p role="status" className="mt-4 rounded-lg border border-amber-700 bg-amber-50 p-3 text-sm text-amber-950">A replay changed what is in the failure destinations, so this list is out of date. Search again to look.</p> : null}
      {canReplay && selected.length > 0 && selected[0] ? (
        <ReplayPanel
          environment={environment}
          selection={{ provider: selected[0].provider, destination: selected[0].destination, messageIds: selected.flatMap((r) => (r.messageId === null ? [] : [r.messageId])) }}
          csrfToken={session.data?.csrfToken ?? ''}
          onBusy={setReplayBusy}
          onClear={clearSelection}
          onFinished={markReplayed}
        />
      ) : null}

      {rows.length > 0 ? (
        <div className="mt-3 overflow-x-auto rounded-lg border border-slate-300 bg-white">
          <table className="min-w-full text-left text-sm">
            <caption className="sr-only">Failed messages</caption>
            <thead className="bg-slate-100 text-slate-900">
              <tr>
                {canReplay ? <th scope="col" className="px-3 py-2">Select</th> : null}
                <th scope="col" className="px-3 py-2">Message id</th>
                <th scope="col" className="px-3 py-2">Contract</th>
                <th scope="col" className="px-3 py-2">Stage</th>
                <th scope="col" className="px-3 py-2">Where</th>
                <th scope="col" className="px-3 py-2">Reason</th>
                <th scope="col" className="px-3 py-2">Last failed</th>
                <th scope="col" className="px-3 py-2">Attempts</th>
                <th scope="col" className="px-3 py-2">Replays</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-200">
              {rows.map((r, index) => (
                <tr key={`${r.provider}/${r.destination}/${r.messageId ?? `#${index.toString()}`}`}>
                  {canReplay ? (
                    <td className="px-3 py-2 align-top">
                      <SelectBox
                        row={r}
                        selected={selected}
                        replayable={all.find((d) => d.provider === r.provider && d.id === r.destination)?.capabilities.replay.allowed === true}
                        locked={replayBusy}
                        onChange={setSelected}
                      />
                    </td>
                  ) : null}
                  <td className="px-3 py-2 align-top">
                    {r.messageId === null ? <span className="text-slate-700">No message id</span> : (
                      <Link
                        to={`/e/${environment}/failed/${encodeURIComponent(r.provider)}/${encodeURIComponent(r.destination)}/${encodeURIComponent(r.messageId)}`}
                        state={{ from: location.search }}
                        className={`break-all font-medium text-blue-900 underline ${focus}`}
                      >
                        {r.messageId}
                      </Link>
                    )}
                    {r.payloadRetrievable ? null : <span className="block text-xs text-slate-700">Payload not retrievable</span>}
                  </td>
                  <td className="px-3 py-2 align-top">{r.contract === null ? <span className="text-slate-700">Not reported</span> : `${r.contract}${r.contractVersion === null ? '' : ` v${r.contractVersion}`}`}</td>
                  <td className="px-3 py-2 align-top">{failureStageName[r.stage]}<span className="block text-xs text-slate-700">{stageName[r.source]}</span></td>
                  <td className="px-3 py-2 align-top">{destinationName(r)}</td>
                  <td className="max-w-xs break-words px-3 py-2 align-top">{r.reason ?? <span className="text-slate-700">{textWithheld ? 'Restricted to payload readers' : 'Not reported'}</span>}</td>
                  <td className="px-3 py-2 align-top">{r.lastFailedAt === null ? <span className="text-slate-700">Not reported</span> : formatTime(r.lastFailedAt)}</td>
                  <td className="px-3 py-2 align-top">{r.attempts === null ? <span className="text-slate-700">Not reported</span> : r.attempts}</td>
                  <td className="px-3 py-2 align-top">{r.replayCount}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : null}

      {list.isFetchNextPageError ? <div className="mt-3"><RequestError error={list.error} what="The next page" onRetry={() => { setLook((n) => n + 1); }} /></div> : null}
      {list.hasNextPage ? (
        <button
          type="button"
          disabled={list.isFetchingNextPage}
          onClick={() => { void list.fetchNextPage(); }}
          className={`mt-3 rounded-md border border-slate-500 bg-white px-3 py-1 text-sm font-medium text-slate-900 disabled:opacity-60 ${focus}`}
        >
          {list.isFetchingNextPage ? 'Loading…' : 'Load more'}
        </button>
      ) : null}
    </div>
  );
}

/** The checkbox of one row: only messages of one destination can be chosen together, and none while a replay is under way. */
function SelectBox({ row, selected, replayable, locked, onChange }: { row: FailedRow; selected: FailedRow[]; replayable: boolean; locked: boolean; onChange: (next: FailedRow[]) => void }) {
  const first = selected[0];
  const other = first !== undefined && (first.provider !== row.provider || first.destination !== row.destination);
  const checked = selected.some((s) => rowKey(s) === rowKey(row));
  const why = row.messageId === null ? 'This message has no id, so it cannot be replayed.'
    : !replayable ? 'Replay is not available for this destination.'
      : other ? 'Messages of one destination are replayed together: clear the selection to choose from another.'
        : null;
  return (
    <>
      <input
        type="checkbox"
        aria-label={`Select ${row.messageId ?? 'message without an id'} for replay`}
        checked={checked}
        disabled={locked || why !== null}
        title={why ?? undefined}
        onChange={(e) => { onChange(e.target.checked ? [...selected, row] : selected.filter((s) => rowKey(s) !== rowKey(row))); }}
        className={focus}
      />
      {why !== null && !locked ? <span className="sr-only">{why}</span> : null}
    </>
  );
}

/** What was examined, and, loudly, anything that makes the list less than the whole story: a stopped scan, a destination that could not be read. */
function ScanSummary({ scan, shown, total }: { scan: { takenAt: string; examined: number; incomplete: boolean; limit: number; destinations: DestinationScan[] }; shown: number; total: number }) {
  const problems = scan.destinations.filter((d) => d.error !== null || d.notExamined || d.incomplete);
  const partial = scan.incomplete || problems.length > 0;
  return (
    <div className="mt-4 space-y-2">
      <p className="text-sm text-slate-700">
        Looked at {scan.examined.toLocaleString()} message{scan.examined === 1 ? '' : 's'} in {scan.destinations.length.toString()} destination{scan.destinations.length === 1 ? '' : 's'} at {formatTime(scan.takenAt)}.
        {' '}Showing {shown.toLocaleString()} of {total.toLocaleString()} found.
      </p>
      {partial ? (
        <div role="status" className="rounded-lg border border-amber-700 bg-amber-50 p-3 text-sm text-amber-950">
          <p className="font-medium">This list may be incomplete: {scan.examined.toLocaleString()} message{scan.examined === 1 ? ' was' : 's were'} examined (at most {scan.limit.toLocaleString()} per look).</p>
          <ul className="mt-1 list-disc pl-5">
            {problems.map((d) => (
              <li key={`${d.provider}/${d.destination}`}>
                <span className="font-medium">{destinationName(d)}</span>:{' '}
                {d.error !== null ? d.error
                  : d.notExamined ? 'not examined, the limit was reached before it.'
                    : `stopped after ${d.examined.toLocaleString()}: more may exist, or other readers hold some in flight.`}
              </li>
            ))}
          </ul>
        </div>
      ) : null}
    </div>
  );
}
