import { useQuery } from '@tanstack/react-query';
import { useState } from 'react';
import { Link, useLocation } from 'react-router';
import { NotFoundError, RequestFailedError } from '../api/client';
import { useApi } from '../api/context';
import type { FailedDetail, Revealed } from '../api/schemas';
import { InspectionNotice } from '../components/InspectionNotice';
import { RepairPanel } from '../components/RepairPanel';
import { RequestError } from '../components/RequestError';
import { TextBlock } from '../components/TextBlock';
import { useDisclosure } from '../disclosure';
import { failureStageName, formatTime, providerName, stageName } from '../format';

export const PAYLOAD_READER = 'payload-reader';
export const REPAIRER = 'repairer';
const focus = 'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700';

export interface MessageKey {
  environment: string;
  provider: string;
  destination: string;
  messageId: string;
}

export function FailedMessageDetailPage(key: MessageKey) {
  const { environment, provider, destination, messageId } = key;
  const api = useApi();
  const location = useLocation();
  const from = (location.state as { from?: unknown } | null)?.from;
  const back = `/e/${environment}/failed${typeof from === 'string' && from.startsWith('?') ? from : ''}`;

  const destinations = useQuery({ queryKey: ['destinations', environment], queryFn: () => api.getDestinations(environment) });
  const session = useQuery({ queryKey: ['session'], queryFn: () => api.getSession() });
  const known = destinations.data?.destinations.find((d) => d.provider === provider && d.id === destination);
  const disclosure = useDisclosure(known ? [known.inspectionEffect] : []);
  const ready = known !== undefined && disclosure.pending.length === 0;

  const detail = useQuery({
    queryKey: ['failed-message', environment, provider, destination, messageId],
    queryFn: () => api.getFailedMessage(environment, provider, destination, messageId),
    enabled: ready,
    // Looking at a message touches it on SQS and RabbitMQ: it is not repeated when the window gets focus.
    retry: false,
    staleTime: 30_000,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
  });

  return (
    <div>
      <p><Link to={back} className={`text-sm text-blue-900 underline ${focus}`}>Back to the failed messages</Link></p>
      <h1 className="mt-2 break-all text-2xl font-semibold text-slate-900">Failed message {messageId}</h1>

      <div className="mt-4 space-y-3" aria-live="polite" aria-busy={detail.isFetching}>
        {destinations.isPending ? <p className="text-slate-700">Loading…</p> : null}
        {destinations.isError ? <RequestError error={destinations.error} what="The destinations" onRetry={() => { void destinations.refetch(); }} /> : null}
        {destinations.isSuccess && !known ? <p className="text-slate-700">This destination is not available.</p> : null}
        {known && disclosure.pending.length > 0 ? <InspectionNotice effects={disclosure.pending} onAcknowledge={disclosure.acknowledge} /> : null}
        {ready && detail.isPending ? <p className="text-slate-700">Looking at the message…</p> : null}
        {detail.isError && detail.error instanceof NotFoundError ? (
          <p className="rounded-lg border border-slate-300 bg-white p-4 text-slate-900">
            This message is no longer in the failure destination. It may have been replayed or removed by someone else.
          </p>
        ) : null}
        {detail.isError && !(detail.error instanceof NotFoundError) ? <RequestError error={detail.error} what="The message" onRetry={() => { void detail.refetch(); }} /> : null}
      </div>

      {detail.isSuccess ? (
        <Body
          key={messageId}
          environment={environment}
          data={detail.data}
          canReveal={session.data?.roles.includes(PAYLOAD_READER) ?? false}
          // Repair needs both roles (the host requires both) and a destination the provider can repair from.
          canRepair={(session.data?.roles.includes(PAYLOAD_READER) ?? false) && (session.data?.roles.includes(REPAIRER) ?? false) && known?.capabilities.repairAndSend.allowed === true}
          csrfToken={session.data?.csrfToken ?? ''}
        />
      ) : null}
    </div>
  );
}

const restricted = <span className="text-slate-700">Restricted to payload readers</span>;
const notReported = <span className="text-slate-700">Not reported</span>;

function Field({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div className="grid grid-cols-1 gap-x-4 py-2 sm:grid-cols-[14rem_1fr]">
      <dt className="text-sm font-medium text-slate-900">{label}</dt>
      <dd className="break-words text-sm text-slate-900">{children}</dd>
    </div>
  );
}

const orNotReported = (value: string | number | null): React.ReactNode => (value === null ? notReported : value);
const time = (value: string | null): React.ReactNode => (value === null ? notReported : formatTime(value));

function Body({ environment, data, canReveal, canRepair, csrfToken }: { environment: string; data: FailedDetail; canReveal: boolean; canRepair: boolean; csrfToken: string }) {
  const m = data.item;
  const registration = data.registration;
  return (
    <div className="mt-2 space-y-6">
      {data.incomplete ? <p role="status" className="rounded-lg border border-amber-700 bg-amber-50 p-3 text-sm text-amber-950">The search for this message stopped at its limit, so what is shown may not be the whole story.</p> : null}
      <section aria-labelledby="what-failed">
        <h2 id="what-failed" className="text-lg font-semibold text-slate-900">What failed</h2>
        <dl className="mt-2 divide-y divide-slate-200 rounded-lg border border-slate-300 bg-white px-4">
          <Field label="Stage">{failureStageName[m.stage]}<span className="block text-slate-700">{stageName[m.source]}</span></Field>
          <Field label="Reason">{m.reason === null ? (m.textWithheld ? restricted : notReported) : <span className="whitespace-pre-wrap">{m.reason}</span>}</Field>
          <Field label="Description">{m.description === null ? (m.textWithheld ? restricted : notReported) : <span className="whitespace-pre-wrap">{m.description}</span>}</Field>
          <Field label="Attempts">{orNotReported(m.attempts)}</Field>
          <Field label="First failed">{time(m.firstFailedAt)}</Field>
          <Field label="Last failed">{time(m.lastFailedAt)}</Field>
          <Field label="Failing consumer">{orNotReported(m.consumerApplication)}</Field>
          <Field label="Sent by">{orNotReported(m.sourceApplication)}</Field>
        </dl>
        {m.textWithheld && m.diagnostics === null ? <p className="mt-3 text-sm text-slate-700">Free-text diagnostics are restricted to payload readers.</p> : null}
        {m.diagnostics === null ? null : (
          <div className="mt-3">
            <h3 className="text-sm font-medium text-slate-900">Diagnostics</h3>
            <div className="mt-1"><TextBlock text={m.diagnostics} label="Diagnostics" /></div>
          </div>
        )}
      </section>

      <section aria-labelledby="the-message">
        <h2 id="the-message" className="text-lg font-semibold text-slate-900">The message</h2>
        <dl className="mt-2 divide-y divide-slate-200 rounded-lg border border-slate-300 bg-white px-4">
          <Field label="Contract">
            {m.contract === null ? notReported : (
              <>
                {m.contract}{m.contractVersion === null ? '' : ` version ${m.contractVersion}`}
                <span className="block">
                  {registration.state === 'registered' && registration.contract && registration.version
                    ? <Link to={`/e/${environment}/contracts/${registration.contract}/${registration.version}`} className={`text-blue-900 underline ${focus}`}>Open this version in the contract catalog</Link>
                    : registration.state === 'not-registered' ? 'This version is not registered in this environment.'
                      : registration.state === 'registry-not-configured' ? 'No contract registry is configured for this environment.'
                        : registration.state === 'no-contract' ? null
                          : 'The registry could not be checked.'}
                </span>
              </>
            )}
          </Field>
          <Field label="Kind">{m.kind === 'event' ? 'Event' : 'Command'}</Field>
          <Field label="Where it is">{providerName(m.provider)} · {m.destination}<span className="block text-slate-700">{m.nativeAddress}</span></Field>
          <Field label="Failed in">{m.originalDestination}</Field>
          <Field label="Correlation id">{orNotReported(m.correlationId)}</Field>
          <Field label="Causation id">{orNotReported(m.causationId)}</Field>
          <Field label="Trace parent">{orNotReported(m.traceParent)}</Field>
          <Field label="Size">{m.sizeBytes.toLocaleString()} bytes</Field>
          <Field label="Replays">
            {m.replayCount === 0 ? 'Never replayed' : (
              <>
                {m.replayCount.toLocaleString()} time{m.replayCount === 1 ? '' : 's'}
                <span className="block text-slate-700">Last replayed: {time(m.lastReplayedAt)}. Replayed from: {orNotReported(m.replayedFrom)}.</span>
              </>
            )}
          </Field>
        </dl>
      </section>

      <section aria-labelledby="payload">
        <h2 id="payload" className="text-lg font-semibold text-slate-900">Payload</h2>
        <PayloadSection key={`${m.provider}/${m.destination}/${m.messageId ?? ''}`} environment={environment} item={m} canReveal={canReveal} canRepair={canRepair} csrfToken={csrfToken} />
      </section>
    </div>
  );
}

type RevealState = { phase: 'hidden' } | { phase: 'loading' } | { phase: 'shown'; value: Revealed } | { phase: 'failed'; error: unknown };

/**
 * The payload is hidden. Revealing it is a separate request that the host records against the person who made it, and the answer lives in this component's state only:
 * it is not in the query cache, not in storage, and gone when the view closes or the payload is hidden again.
 */
function PayloadSection({ environment, item, canReveal, canRepair, csrfToken }: { environment: string; item: FailedDetail['item']; canReveal: boolean; canRepair: boolean; csrfToken: string }) {
  const api = useApi();
  const [state, setState] = useState<RevealState>({ phase: 'hidden' });
  const [repairing, setRepairing] = useState(false);

  if (!item.payloadRetrievable || item.messageId === null) return <p className="mt-2 text-slate-700">Payload not retrievable.</p>;
  if (!canReveal) return <p className="mt-2 text-slate-700">The payload is hidden. Only people with the payload-reader role can reveal it.</p>;

  const messageId = item.messageId;
  const reveal = () => {
    setState({ phase: 'loading' });
    api.revealPayload(environment, item.provider, item.destination, messageId, csrfToken).then(
      (value) => { setState({ phase: 'shown', value }); },
      (error: unknown) => { setState({ phase: 'failed', error }); },
    );
  };

  return (
    <div className="mt-2">
      {state.phase === 'shown' ? (
        <div>
          <p className="text-sm text-slate-700">
            {state.value.redactionConfigured
              ? `${state.value.redactions.toLocaleString()} sensitive value${state.value.redactions === 1 ? ' was' : 's were'} replaced.`
              : 'No redaction rules are configured for this environment, so this is the payload as it was sent.'}
          </p>
          <div className="mt-2"><TextBlock text={state.value.payload} label="Revealed payload" /></div>
          <div className="mt-2 flex flex-wrap gap-2">
            <button type="button" onClick={() => { setState({ phase: 'hidden' }); setRepairing(false); }} className={`rounded-md border border-slate-500 bg-white px-3 py-1 text-sm font-medium text-slate-900 ${focus}`}>Hide payload</button>
            {canRepair && !repairing ? <button type="button" onClick={() => { setRepairing(true); }} className={`rounded-md border border-slate-900 bg-slate-900 px-3 py-1 text-sm font-medium text-white ${focus}`}>Repair and repost…</button> : null}
          </div>
          {canRepair && repairing ? (
            <RepairPanel
              environment={environment}
              provider={item.provider}
              destination={item.destination}
              messageId={messageId}
              contract={item.contract}
              initialPayload={state.value.payload}
              csrfToken={csrfToken}
              onClose={() => { setRepairing(false); }}
            />
          ) : null}
        </div>
      ) : (
        <div>
          <p className="text-sm text-slate-700">The payload is hidden. Revealing it is recorded in the audit log with your name, and shows this message only.</p>
          <button
            type="button"
            disabled={state.phase === 'loading'}
            onClick={reveal}
            className={`mt-2 rounded-md border border-slate-900 bg-slate-900 px-3 py-1 text-sm font-medium text-white disabled:opacity-60 ${focus}`}
          >
            {state.phase === 'loading' ? 'Revealing…' : 'Reveal payload'}
          </button>
        </div>
      )}
      {state.phase === 'failed' ? <div className="mt-2"><RevealError error={state.error} /></div> : null}
    </div>
  );
}

function RevealError({ error }: { error: unknown }) {
  const forbidden = error instanceof RequestFailedError && error.status === 403;
  return (
    <div role="alert" className="rounded-lg border border-red-700 bg-red-50 p-3 text-sm text-red-950">
      {error instanceof NotFoundError ? 'This message is no longer in the failure destination.'
        : forbidden ? 'You may not reveal payloads.'
          : error instanceof RequestFailedError && error.problem?.title ? error.problem.title
            : 'The payload could not be revealed.'}
    </div>
  );
}
