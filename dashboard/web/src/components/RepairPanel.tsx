import { useMutation, useQuery } from '@tanstack/react-query';
import { useId, useRef, useState } from 'react';
import { NotFoundError, RequestFailedError } from '../api/client';
import { useApi } from '../api/context';
import type { RepairCheck, RepairResult } from '../api/schemas';
import { RequestError } from './RequestError';

const focus = 'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700';
const primary = `rounded-md border border-slate-900 bg-slate-900 px-3 py-1 text-sm font-medium text-white disabled:opacity-60 ${focus}`;
const secondary = `rounded-md border border-slate-500 bg-white px-3 py-1 text-sm font-medium text-slate-900 disabled:opacity-60 ${focus}`;

interface Props {
  environment: string;
  provider: string;
  destination: string;
  messageId: string;
  /** The contract the message belongs to. It is fixed: only its version is chosen. */
  contract: string | null;
  /** The payload as it was revealed (sensitive values already replaced by the host). The copy that is edited. */
  initialPayload: string;
  csrfToken: string;
  onClose: () => void;
}

/** A submission key: a repeat of the same submission (after a lost answer) sends once; any change of content makes a new one. */
const newKey = (): string => (typeof crypto.randomUUID === 'function' ? crypto.randomUUID() : Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, '0')).join(''));

/** The host's limit on an edited payload (its request body is limited too). */
const MAX_PAYLOAD_BYTES = 56 * 1024;

const parse = (text: string): { ok: true } | { ok: false } => {
  try {
    JSON.parse(text);
    return { ok: true };
  } catch {
    return { ok: false };
  }
};

/**
 * Repair and repost of one failed message (US-014). The operator edits a copy of the payload, chooses the contract version (there is no default), checks it (the host validates it against the registry's schema and
 * says what changed and where the new message would go) and then sends it as a new message. Nothing here publishes: the host does, only when the payload is valid, and it settles the original only after the broker accepted the copy.
 * Everything shown is the host's fixed wording, ids and the operator's own text, as text.
 */
export function RepairPanel({ environment, provider, destination, messageId, contract, initialPayload, csrfToken, onClose }: Props) {
  const api = useApi();
  const headingId = useId();
  const textId = useId();
  const versionId = useId();
  const [text, setText] = useState(initialPayload);
  const [version, setVersion] = useState('');
  const [confirmed, setConfirmed] = useState(false);
  const [checked, setChecked] = useState<{ text: string; version: string; result: RepairCheck } | null>(null);
  const key = useRef(newKey());

  const versions = useQuery({
    queryKey: ['contract-versions', environment, contract],
    queryFn: () => api.getChanges(environment, contract ?? ''),
    enabled: contract !== null,
    retry: false,
  });

  const parsed = parse(text);
  const tooLarge = new TextEncoder().encode(text).length > MAX_PAYLOAD_BYTES;
  const current = checked !== null && checked.text === text && checked.version === version ? checked.result : null;

  // gcTime 0: a check's answer holds payload values (the diff); it is dropped from the shared mutation cache as soon as this panel goes away, like a revealed payload.
  const check = useMutation({
    gcTime: 0,
    mutationFn: () => api.checkRepair(environment, provider, destination, { originalMessageId: messageId, contractVersion: version, payload: text }, csrfToken),
    onSuccess: (result) => { setChecked({ text, version, result }); setConfirmed(false); },
  });
  const send = useMutation({
    gcTime: 0,
    mutationFn: () => api.sendRepair(environment, provider, destination, { originalMessageId: messageId, contractVersion: version, payload: text, idempotencyKey: key.current }, csrfToken),
  });

  const sent: RepairResult | undefined = send.data;
  // A refusal by the broker sent nothing and left the original where it was: the operator can change the edit or try again.
  const locked = (sent !== undefined && sent.outcome !== 'rejected') || send.isPending;
  const change = (next: () => void) => {
    next();
    key.current = newKey();   // different content, a different submission
    setConfirmed(false);
    check.reset();
    send.reset();
  };
  const canCheck = version !== '' && parsed.ok && !tooLarge && !check.isPending && !locked;
  const canSend = current !== null && current.valid && current.changed && confirmed && !locked;

  if (contract === null) {
    return (
      <section aria-labelledby={headingId} className="mt-4 rounded-lg border border-slate-400 bg-white p-4">
        <h3 id={headingId} className="text-lg font-semibold text-slate-900">Repair this message</h3>
        <p className="mt-1 text-sm text-slate-700">This message does not say which contract it belongs to, so its payload cannot be checked and it cannot be repaired here.</p>
        <button type="button" onClick={onClose} className={`mt-3 ${secondary}`}>Close</button>
      </section>
    );
  }

  return (
    <section aria-labelledby={headingId} className="mt-4 rounded-lg border border-slate-400 bg-white p-4">
      <h3 id={headingId} className="text-lg font-semibold text-slate-900">Repair this message</h3>
      <p className="mt-1 text-sm text-slate-700">
        You edit a copy. The original stays where it is until the broker has accepted the repaired message, which is sent as a <strong>new</strong> message with a new id, to the consumer that failed only.
        A payload that does not satisfy the contract version cannot be sent. Values shown as <code>[redacted]</code> are kept as they are unless you type over them.
      </p>

      <div className="mt-3">
        <label htmlFor={versionId} className="block text-sm font-medium text-slate-900">Contract version to check against ({contract})</label>
        {versions.isPending ? <p className="mt-1 text-sm text-slate-700">Loading the versions…</p> : null}
        {versions.isError ? <div className="mt-1"><RequestError error={versions.error} what="The versions of this contract" onRetry={() => { void versions.refetch(); }} /></div> : null}
        {versions.isSuccess ? (
          versions.data.versions.length === 0 ? <p className="mt-1 text-sm text-slate-700">The registry holds no version of this contract, so the payload cannot be checked.</p> : (
            <select
              id={versionId}
              value={version}
              disabled={locked}
              onChange={(e) => { change(() => { setVersion(e.target.value); }); }}
              className={`mt-1 rounded-md border border-slate-500 bg-white px-2 py-1 text-sm text-slate-900 ${focus}`}
            >
              <option value="">Choose a version…</option>
              {[...versions.data.versions].reverse().map((v) => <option key={v.version} value={v.version}>{v.version}</option>)}
            </select>
          )
        ) : null}
      </div>

      <div className="mt-3">
        <label htmlFor={textId} className="block text-sm font-medium text-slate-900">Edited payload (JSON)</label>
        <textarea
          id={textId}
          value={text}
          readOnly={locked}
          spellCheck={false}
          rows={14}
          onChange={(e) => { change(() => { setText(e.target.value); }); }}
          aria-invalid={!parsed.ok}
          aria-describedby={parsed.ok ? undefined : `${textId}-error`}
          className={`mt-1 w-full rounded-md border border-slate-500 bg-white p-2 font-mono text-sm text-slate-900 ${focus}`}
        />
        {parsed.ok ? null : <p id={`${textId}-error`} role="alert" className="mt-1 text-sm text-red-900">This is not valid JSON yet, so it cannot be checked.</p>}
        {tooLarge ? <p role="alert" className="mt-1 text-sm text-red-900">This payload is over the limit of {(MAX_PAYLOAD_BYTES / 1024).toString()} KiB, so it cannot be checked or sent here.</p> : null}
      </div>

      <div className="mt-3 flex flex-wrap gap-2">
        <button type="button" disabled={!canCheck} onClick={() => { check.mutate(); }} className={primary}>{check.isPending ? 'Checking…' : 'Check the edit'}</button>
        <button type="button" onClick={onClose} disabled={send.isPending} className={secondary}>{sent && sent.outcome !== 'rejected' ? 'Done' : 'Cancel repair'}</button>
      </div>
      {version === '' && !locked ? <p className="mt-2 text-sm text-slate-700">Choose the contract version first: there is no default.</p> : null}

      {check.isError ? <div className="mt-3"><CheckError error={check.error} /></div> : null}

      {current !== null ? <CheckView result={current} /> : null}

      {current !== null && current.valid && current.changed && (!sent || sent.outcome === 'rejected') ? (
        <div className="mt-3 space-y-2">
          <label className="flex items-start gap-2 text-sm text-slate-900">
            <input type="checkbox" checked={confirmed} disabled={locked} onChange={(e) => { setConfirmed(e.target.checked); }} className={`mt-1 ${focus}`} />
            <span>I have read the changes above. Send this as a new message to <strong>{current.target}</strong>, and remove the original from the failure destination once it is accepted.</span>
          </label>
          <button type="button" disabled={!canSend} onClick={() => { send.mutate(); }} className={primary}>{send.isPending ? 'Sending…' : 'Send repaired message'}</button>
        </div>
      ) : null}

      {send.isError ? <div className="mt-3"><SendError error={send.error} /></div> : null}
      {sent ? <ResultView result={sent} /> : null}
    </section>
  );
}

function CheckError({ error }: { error: unknown }) {
  const message = error instanceof NotFoundError ? 'This message is no longer in the failure destination. It may have been replayed or repaired by someone else.'
    : error instanceof RequestFailedError && error.problem?.title ? error.problem.title
      : 'The edit could not be checked. Nothing was sent.';
  return <div role="alert" className="rounded-lg border border-red-700 bg-red-50 p-3 text-sm text-red-950">{message}</div>;
}

function SendError({ error }: { error: unknown }) {
  // A refusal says nothing was sent. A lost answer does not say that: the same submission can be repeated safely.
  const refused = error instanceof RequestFailedError && error.status >= 400 && error.status < 500 && error.problem?.title !== undefined;
  const message = refused ? `${error.problem.title} Nothing was sent.`
    : 'The answer was lost, so it is not known whether the repaired message was sent. Send again: the same submission is only ever sent once. Check the failure destination if it keeps failing.';
  return <div role="alert" className="rounded-lg border border-red-700 bg-red-50 p-3 text-sm text-red-950">{message}</div>;
}

function CheckView({ result }: { result: RepairCheck }) {
  return (
    <div className="mt-3 space-y-3" role="status">
      {result.valid
        ? <p className="font-medium text-slate-900">The payload satisfies {result.contract.name} version {result.contract.version}.</p>
        : (
          <div role="alert" className="rounded-lg border border-red-700 bg-red-50 p-3 text-sm text-red-950">
            <p className="font-medium">The payload does not satisfy {result.contract.name} version {result.contract.version}. It cannot be sent.</p>
            <ul className="mt-2 list-disc pl-5">
              {result.errors.map((e, i) => <li key={`${i.toString()}-${e.path}`}><code>{e.path}</code>: {e.message}</li>)}
            </ul>
            {result.errorsTruncated ? <p className="mt-1">There are more errors than are shown.</p> : null}
          </div>
        )}
      {result.changed ? null : <p className="text-sm text-slate-900">Nothing was changed, so there is nothing to repair. Replay the message instead.</p>}
      {result.changed ? (
        <div className="overflow-x-auto rounded-lg border border-slate-300">
          <table className="min-w-full text-left text-sm">
            <caption className="sr-only">What the edit changed</caption>
            <thead className="bg-slate-100 text-slate-900">
              <tr>
                <th scope="col" className="px-3 py-2">Path</th>
                <th scope="col" className="px-3 py-2">Change</th>
                <th scope="col" className="px-3 py-2">Before</th>
                <th scope="col" className="px-3 py-2">After</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-200">
              {result.diff.map((d) => (
                <tr key={d.path}>
                  <td className="break-all px-3 py-2 align-top font-mono">{d.path}</td>
                  <td className="px-3 py-2 align-top">{d.kind === 'changed' ? 'Changed' : d.kind === 'added' ? 'Added' : 'Removed'}</td>
                  <td className="break-all px-3 py-2 align-top font-mono">{d.before ?? <span className="text-slate-700">—</span>}</td>
                  <td className="break-all px-3 py-2 align-top font-mono">{d.after ?? <span className="text-slate-700">—</span>}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : null}
      {result.diffTruncated ? <p className="text-sm text-slate-700">The list of changes is cut: there are more than are shown.</p> : null}
      <dl className="text-sm text-slate-900">
        <div className="flex gap-2"><dt className="font-medium">It would go to:</dt><dd className="break-words">{result.target}</dd></div>
        <div className="flex gap-2"><dt className="font-medium">Where it is now:</dt><dd className="break-all">{result.destination}</dd></div>
      </dl>
    </div>
  );
}

function ResultView({ result }: { result: RepairResult }) {
  const tone = result.outcome === 'accepted' ? 'border-slate-300 bg-white text-slate-900' : result.outcome === 'rejected' ? 'border-red-700 bg-red-50 text-red-950' : 'border-amber-700 bg-amber-50 text-amber-950';
  return (
    <div role={result.outcome === 'accepted' ? 'status' : 'alert'} className={`mt-3 rounded-lg border p-3 text-sm ${tone}`}>
      <p className="font-medium">{result.outcome === 'accepted' ? 'Accepted' : result.outcome === 'rejected' ? 'Rejected' : 'Unknown: it may have been sent'}</p>
      <p className="mt-1">{result.detail}</p>
      <dl className="mt-2">
        <div className="flex gap-2"><dt className="font-medium">New message id:</dt><dd className="break-all">{result.newMessageId}</dd></div>
        <div className="flex gap-2"><dt className="font-medium">Sent to:</dt><dd className="break-words">{result.target}</dd></div>
      </dl>
      {result.auditRecorded ? null : <p role="alert" className="mt-2 font-medium">The outcome could not be recorded in the audit trail. Tell an administrator.</p>}
    </div>
  );
}
