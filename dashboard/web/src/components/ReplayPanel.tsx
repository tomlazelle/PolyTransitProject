import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useEffect, useId, useState } from 'react';
import { NotFoundError } from '../api/client';
import { useApi } from '../api/context';
import type { ReplayItem, ReplayRun } from '../api/schemas';
import { formatTime, providerName, replayOutcomeName } from '../format';
import { RequestError } from './RequestError';

const focus = 'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700';
const primary = `rounded-md border border-slate-900 bg-slate-900 px-3 py-1 text-sm font-medium text-white disabled:opacity-60 ${focus}`;
const secondary = `rounded-md border border-slate-500 bg-white px-3 py-1 text-sm font-medium text-slate-900 disabled:opacity-60 ${focus}`;

export interface ReplaySelection {
  provider: string;
  destination: string;
  messageIds: string[];
}

interface Props {
  environment: string;
  selection: ReplaySelection;
  csrfToken: string;
  /** Tells the list that a preview or a run is under way, so the selection cannot change beneath it. */
  onBusy: (busy: boolean) => void;
  /** Drop the selection (the preview is closed, or the operator is done). */
  onClear: () => void;
  /** A replay ended: the list is out of date. */
  onFinished: () => void;
}

/**
 * Preview and replay of the selected messages (US-013). Nothing is sent until the operator has seen the preview (and acknowledged any validation warning). A replay runs in the background: this panel polls it and can cancel it between messages.
 * Everything shown is the host's fixed wording and ids, as text; no payload is ever here.
 */
export function ReplayPanel({ environment, selection, csrfToken, onBusy, onClear, onFinished }: Props) {
  const api = useApi();
  const queryClient = useQueryClient();
  const headingId = useId();
  const { provider, destination, messageIds } = selection;
  const idsKey = messageIds.join('\n');

  const [previewedFor, setPreviewedFor] = useState<string | null>(null);
  const [acknowledged, setAcknowledged] = useState(false);
  const [runId, setRunId] = useState<string | null>(null);

  const preview = useMutation({
    mutationFn: () => api.previewReplay(environment, provider, destination, messageIds, csrfToken),
    onSuccess: () => { setPreviewedFor(idsKey); setAcknowledged(false); },
  });
  const start = useMutation({
    mutationFn: () => api.startReplay(environment, provider, destination, messageIds, acknowledged, csrfToken),
    onSuccess: (started) => { setRunId(started.runId); },
  });
  const run = useQuery({
    queryKey: ['replay-run', environment, runId],
    queryFn: () => api.getReplayRun(environment, runId ?? ''),
    enabled: runId !== null,
    // One bad answer must not make a running replay look lost: a few tries, except for "not found", which is final.
    retry: (count, error) => !(error instanceof NotFoundError) && count < 2,
    retryDelay: (attempt) => 500 * (attempt + 1),
    staleTime: 0,
    refetchInterval: (query) => (query.state.data?.state === 'finished' || query.state.error instanceof NotFoundError ? false : 1500),
  });
  const cancel = useMutation({
    mutationFn: () => api.cancelReplay(environment, runId ?? '', csrfToken),
    onSuccess: (latest) => { queryClient.setQueryData(['replay-run', environment, runId], latest); },
  });

  const finished = run.data?.state === 'finished';
  const lost = run.isError && run.error instanceof NotFoundError;
  // The selection stays locked from the start of a run until the operator closes it (Done), so the results on screen always belong to the selection above them.
  const busy = preview.isPending || start.isPending || (runId !== null && !lost);
  useEffect(() => { onBusy(busy); }, [busy, onBusy]);
  // If this panel goes away, the list must not stay locked.
  useEffect(() => () => { onBusy(false); }, [onBusy]);
  useEffect(() => { if (finished) onFinished(); }, [finished, onFinished]);

  const current = preview.data && previewedFor === idsKey ? preview.data : null;
  const wouldReplay = current?.items.filter((i) => i.outcome === 'wouldReplay').length ?? 0;
  const canStart = current !== null && wouldReplay > 0 && (!current.requiresAcknowledgement || acknowledged) && !start.isPending;

  const close = () => {
    if (runId !== null) queryClient.removeQueries({ queryKey: ['replay-run', environment, runId] });
    onClear();
  };

  return (
    <section aria-labelledby={headingId} className="mt-4 rounded-lg border border-slate-400 bg-white p-4">
      <h2 id={headingId} className="text-lg font-semibold text-slate-900">
        Replay {messageIds.length.toLocaleString()} message{messageIds.length === 1 ? '' : 's'} from {providerName(provider)} · {destination}
      </h2>

      {runId === null ? (
        <>
          <p className="mt-1 text-sm text-slate-700">
            Each message goes back to the consumer that failed, with its message id kept. The original leaves the failure destination only after the broker has accepted the copy.
            Preview first: it sends and changes nothing.
          </p>

          {current === null ? (
            <div className="mt-3 flex flex-wrap gap-2">
              <button type="button" disabled={preview.isPending} onClick={() => { preview.mutate(); }} className={primary}>
                {preview.isPending ? 'Previewing…' : 'Preview replay'}
              </button>
              <button type="button" disabled={preview.isPending} onClick={close} className={secondary}>Clear selection</button>
              {preview.data && previewedFor !== idsKey ? <p className="self-center text-sm text-slate-700">The selection changed: preview again.</p> : null}
            </div>
          ) : (
            <>
              <ItemTable items={current.items} columns="preview" />
              {current.incomplete ? <p role="status" className="mt-2 rounded-lg border border-amber-700 bg-amber-50 p-3 text-sm text-amber-950">The preview could not cover every message.</p> : null}
              {current.requiresAcknowledgement ? (
                <label className="mt-3 flex items-start gap-2 text-sm text-slate-900">
                  <input type="checkbox" checked={acknowledged} onChange={(e) => { setAcknowledged(e.target.checked); }} className={`mt-1 ${focus}`} />
                  <span>I understand that the messages marked above failed validation and will fail again until the source or the contract problem is fixed.</span>
                </label>
              ) : null}
              <div className="mt-3 flex flex-wrap gap-2">
                <button type="button" disabled={!canStart} onClick={() => { start.mutate(); }} className={primary}>
                  {start.isPending ? 'Starting…' : `Replay ${wouldReplay.toLocaleString()} message${wouldReplay === 1 ? '' : 's'}`}
                </button>
                <button type="button" disabled={start.isPending} onClick={close} className={secondary}>Close</button>
              </div>
            </>
          )}
          {preview.isError ? <div className="mt-3"><RequestError error={preview.error} what="The preview" /></div> : null}
          {start.isError ? <div className="mt-3"><RequestError error={start.error} what="The replay" /></div> : null}
        </>
      ) : (
        <Progress run={run.data} error={run.isError ? run.error : null} onRetry={() => { void run.refetch(); }} cancelling={cancel.isPending || run.data?.cancelRequested === true} onCancel={() => { cancel.mutate(); }} onDone={close} count={messageIds.length} />
      )}
      {cancel.isError ? <div className="mt-3"><RequestError error={cancel.error} what="The cancellation" /></div> : null}
    </section>
  );
}

function Progress({ run, error, cancelling, onCancel, onRetry, onDone, count }: { run: ReplayRun | undefined; error: unknown; cancelling: boolean; onCancel: () => void; onRetry: () => void; onDone: () => void; count: number }) {
  if (error !== null && !(error instanceof NotFoundError) && run?.state !== 'finished') {
    return (
      <div className="mt-3 space-y-2">
        <RequestError error={error} what="The progress of the replay" onRetry={onRetry} />
        <p className="text-sm text-slate-700">The replay may still be running. You can try again, or cancel it.</p>
        <button type="button" disabled={cancelling} onClick={onCancel} className={secondary}>{cancelling ? 'Cancelling…' : 'Cancel replay'}</button>
      </div>
    );
  }
  if (error !== null && run?.state !== 'finished') {
    return (
      <div className="mt-3 space-y-2">
        <RequestError error={error} what="The replay" />
        <p className="text-sm text-slate-700">The dashboard can no longer follow this replay (the host may have restarted). Check the failure destination and the audit trail before trying again.</p>
        <button type="button" onClick={onDone} className={secondary}>Close</button>
      </div>
    );
  }
  if (run === undefined || run.state === 'running') {
    return (
      <div className="mt-3" role="status">
        <p className="text-slate-900">Replaying {count.toLocaleString()} message{count === 1 ? '' : 's'}…</p>
        <p className="mt-1 text-sm text-slate-700">The results appear when it finishes. Cancelling stops it between messages; anything already replayed stays replayed. Leaving this page does not stop it.</p>
        <button type="button" disabled={cancelling} onClick={onCancel} className={`mt-3 ${secondary}`}>{cancelling ? 'Cancelling…' : 'Cancel replay'}</button>
      </div>
    );
  }
  const counts = new Map<ReplayItem['outcome'], number>();
  for (const item of run.items) counts.set(item.outcome, (counts.get(item.outcome) ?? 0) + 1);
  const tally = [...counts].map(([outcome, n]) => `${n.toLocaleString()} ${replayOutcomeName[outcome].toLowerCase()}`);
  return (
    <div className="mt-3 space-y-3" role="status">
      <p className="font-medium text-slate-900">{run.cancelled === true ? 'Replay cancelled.' : 'Replay finished.'} {tally.join(', ')}.</p>
      {run.finishedAt === null ? null : <p className="text-sm text-slate-700">Finished at {formatTime(run.finishedAt)}.</p>}
      {run.duplicateWarning === null ? null : <p role="alert" className="rounded-lg border border-amber-700 bg-amber-50 p-3 text-sm text-amber-950">{run.duplicateWarning}</p>}
      {run.incomplete === true ? <p className="rounded-lg border border-amber-700 bg-amber-50 p-3 text-sm text-amber-950">Not every message was handled. Those marked “Not done” were not replayed by this run: read each one’s note to see whether it is still in the failure destination.</p> : null}
      {run.auditRecorded === false ? <p role="alert" className="rounded-lg border border-red-700 bg-red-50 p-3 text-sm text-red-950">The outcome could not be recorded in the audit trail. Tell an administrator.</p> : null}
      <ItemTable items={run.items} columns="result" />
      <button type="button" onClick={onDone} className={primary}>Done</button>
    </div>
  );
}

function ItemTable({ items, columns }: { items: ReplayItem[]; columns: 'preview' | 'result' }) {
  return (
    <div className="mt-3 overflow-x-auto rounded-lg border border-slate-300">
      <table className="min-w-full text-left text-sm">
        <caption className="sr-only">{columns === 'preview' ? 'What a replay would do' : 'What the replay did'}</caption>
        <thead className="bg-slate-100 text-slate-900">
          <tr>
            <th scope="col" className="px-3 py-2">Message id</th>
            <th scope="col" className="px-3 py-2">{columns === 'preview' ? 'What would happen' : 'Result'}</th>
            <th scope="col" className="px-3 py-2">Goes to</th>
            <th scope="col" className="px-3 py-2">Notes</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-slate-200">
          {items.map((i) => (
            <tr key={i.messageId}>
              <td className="break-all px-3 py-2 align-top">{i.messageId}</td>
              <td className="px-3 py-2 align-top font-medium">{replayOutcomeName[i.outcome]}</td>
              <td className="break-words px-3 py-2 align-top">{i.target ?? <span className="text-slate-700">Not reported</span>}</td>
              <td className="max-w-md break-words px-3 py-2 align-top">
                {i.detail === null ? null : <p>{i.detail}</p>}
                {i.warnings.map((w) => <p key={w} className="mt-1 text-amber-950">Warning: {w}</p>)}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
