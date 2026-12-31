import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useState } from 'react';
import { Link } from 'react-router';
import { RequestFailedError, type ContractCandidate } from '../api/client';
import { useApi } from '../api/context';
import type { Preview } from '../api/schemas';
import { CompatibilityView } from '../components/CompatibilityView';
import { NoRegistry, useContractAccess } from './Contracts';

const focus = 'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700';
const input = `mt-1 rounded-md border border-slate-500 bg-white px-2 py-1 text-sm ${focus}`;

/** The most a schema may be before the host would refuse the request anyway (its default limit is 64 KiB for the whole request). Checked here only to say so clearly. */
export const MAX_SCHEMA_CHARACTERS = 60_000;

const NAME = /^[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$/;
const VERSION = /^\d+(\.\d+)+$/;

type Built = { ok: true; candidate: ContractCandidate } | { ok: false; message: string };

/** Checks the form before anything is sent. A message never repeats what was typed. */
function build(name: string, version: string, schemaText: string): Built {
  if (!NAME.test(name) || name.length > 200) return { ok: false, message: "The name must be lowercase '<domain>.<name>' (letters, digits and '-', at least two parts separated by a dot)." };
  if (!VERSION.test(version) || version.length > 50) return { ok: false, message: 'The version must be a dotted number such as 1.0 or 2.3.1.' };
  if (schemaText.length > MAX_SCHEMA_CHARACTERS) return { ok: false, message: 'The schema is larger than the dashboard accepts in one request.' };
  let schema: unknown;
  try {
    schema = JSON.parse(schemaText);
  } catch {
    return { ok: false, message: 'The schema is not valid JSON.' };
  }
  if (typeof schema !== 'object' || schema === null || Array.isArray(schema)) return { ok: false, message: 'The schema must be a JSON object.' };
  return { ok: true, candidate: { name, version, schema } };
}

function readText(file: File): Promise<string> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => {
      if (typeof reader.result === 'string') resolve(reader.result);
      else reject(new Error('unreadable'));
    };
    reader.onerror = () => { reject(new Error('unreadable')); };
    reader.readAsText(file);
  });
}

/** Why the registry or the host refused, in the host's fixed words, with the registry's reasons and findings as text. */
function Refusal({ error }: { error: unknown }) {
  const failed = error instanceof RequestFailedError ? error : null;
  const problem = failed?.problem ?? null;
  const title = failed?.status === 413
    ? 'The schema is larger than the dashboard accepts in one request.'
    : problem?.title ?? 'The request failed.';
  return (
    <div role="alert" className="rounded-lg border border-red-700 bg-red-50 p-4 text-red-950">
      <p className="font-medium">{title}</p>
      {problem?.errors && problem.errors.length > 0 ? <ul className="mt-2 list-disc pl-5 text-sm">{problem.errors.map((e, i) => <li key={`${i.toString()}-${e}`}>{e}</li>)}</ul> : null}
      {problem?.compatibility ? <div className="mt-3 text-slate-900"><CompatibilityView compatibility={problem.compatibility} heading="Compatibility result" /></div> : null}
    </div>
  );
}

export function PublishPage({ environment }: { environment: string }) {
  const api = useApi();
  const queryClient = useQueryClient();
  const access = useContractAccess(environment);
  const session = useQuery({ queryKey: ['session'], queryFn: () => api.getSession() });
  const [name, setName] = useState('');
  const [version, setVersion] = useState('');
  const [schemaText, setSchemaText] = useState('');
  const [formError, setFormError] = useState<string | null>(null);
  const [previewed, setPreviewed] = useState<{ preview: Preview; key: string } | null>(null);

  const key = JSON.stringify([name, version, schemaText]);
  const csrf = session.data?.csrfToken ?? '';

  const preview = useMutation({
    mutationFn: (candidate: ContractCandidate) => api.previewContract(environment, candidate, csrf),
    onSuccess: (result) => { setPreviewed({ preview: result, key }); },
  });
  const publish = useMutation({
    mutationFn: (args: { candidate: ContractCandidate; hash: string }) => api.publishContract(environment, args.candidate, args.hash, csrf),
    onSuccess: async () => {
      await queryClient.invalidateQueries({ queryKey: ['contracts', environment] });
      await queryClient.invalidateQueries({ queryKey: ['changes', environment] });
    },
  });

  // Any change to the form discards the result: what is confirmed is always what was checked.
  const discard = () => { setPreviewed(null); setFormError(null); preview.reset(); publish.reset(); };
  const edit = (apply: () => void) => { apply(); discard(); };

  if (!access.ready) return null;
  if (!access.configured) return <div><h1 className="text-2xl font-semibold text-slate-900">Publish a new version</h1><div className="mt-4"><NoRegistry /></div></div>;
  if (!access.canPublish) {
    return (
      <div>
        <h1 className="text-2xl font-semibold text-slate-900">Publish a new version</h1>
        <p className="mt-4 text-slate-700">Publishing contracts needs the contract-publisher role, which you do not have. Ask an administrator if you need it.</p>
      </div>
    );
  }

  const checked = previewed?.key === key ? previewed.preview : null;
  const blockedByIdentical = checked?.outcome === 'alreadyRegistered';

  const runPreview = () => {
    const built = build(name, version, schemaText);
    if (!built.ok) { setFormError(built.message); return; }
    // The earlier result is dropped first: a new check that fails must not leave an old "passed" and its Confirm button on screen.
    discard();
    preview.mutate(built.candidate);
  };
  const confirm = () => {
    const built = build(name, version, schemaText);
    if (!built.ok || !checked) return;
    publish.mutate({ candidate: built.candidate, hash: checked.hash });
  };
  const onFile = async (file: File | undefined) => {
    if (!file) return;
    if (file.size > MAX_SCHEMA_CHARACTERS) { discard(); setFormError('That file is larger than the dashboard accepts in one request, so it was not loaded.'); return; }
    try {
      const text = await readText(file);
      edit(() => { setSchemaText(text); });
    } catch {
      discard();
      setFormError('That file could not be read.');
    }
  };

  const published = publish.data;
  return (
    <div>
      <p className="text-sm"><Link to={`/e/${environment}/contracts`} className={`text-blue-900 underline ${focus}`}>All contracts</Link></p>
      <h1 className="mt-1 text-2xl font-semibold text-slate-900">Publish a new version: {environment}</h1>
      <p className="mt-2 max-w-3xl text-sm text-slate-700">
        A published version can never be edited or removed: to change a contract, publish a new version. The registry checks the schema first, and nothing is stored until you confirm.
      </p>

      <form onSubmit={(e) => { e.preventDefault(); runPreview(); }} className="mt-4 max-w-3xl space-y-4">
        <div className="flex flex-wrap gap-4">
          <div>
            <label htmlFor="contract-name" className="block text-sm font-medium text-slate-900">Contract name</label>
            <input id="contract-name" value={name} maxLength={200} autoComplete="off" spellCheck={false} placeholder="orders.order-submitted" onChange={(e) => { edit(() => { setName(e.target.value.trim()); }); }} className={`${input} w-72`} />
          </div>
          <div>
            <label htmlFor="contract-version" className="block text-sm font-medium text-slate-900">New version</label>
            <input id="contract-version" value={version} maxLength={50} autoComplete="off" spellCheck={false} placeholder="1.1" onChange={(e) => { edit(() => { setVersion(e.target.value.trim()); }); }} className={`${input} w-32`} />
          </div>
        </div>
        <div>
          <label htmlFor="contract-schema" className="block text-sm font-medium text-slate-900">Schema (JSON Schema, as JSON)</label>
          <textarea id="contract-schema" value={schemaText} rows={14} spellCheck={false} onChange={(e) => { edit(() => { setSchemaText(e.target.value); }); }} className={`${input} block w-full font-mono`} />
        </div>
        <div>
          <label htmlFor="contract-file" className="block text-sm font-medium text-slate-900">Or load the schema from a file</label>
          <input id="contract-file" type="file" accept=".json,application/json" onChange={(e) => { void onFile(e.target.files?.[0]); e.target.value = ''; }} className={`${input} block`} />
        </div>
        <button type="submit" disabled={preview.isPending} className={`rounded-md border border-slate-500 bg-white px-3 py-1 font-medium text-slate-900 disabled:opacity-60 ${focus}`}>
          {preview.isPending ? 'Checking…' : 'Check with the registry'}
        </button>
      </form>

      <div className="mt-4 max-w-3xl space-y-4" aria-live="polite">
        {formError ? <p role="alert" className="rounded-lg border border-red-700 bg-red-50 p-4 font-medium text-red-950">{formError}</p> : null}
        {preview.isError && !checked ? <Refusal error={preview.error} /> : null}

        {checked ? (
          <section aria-label="Result of the check" className="space-y-3">
            <p className="font-medium text-slate-900">
              {blockedByIdentical
                ? `${checked.name} ${checked.version} is already published with exactly this content. There is nothing to publish.`
                : `${checked.name} ${checked.version} passed the registry's checks.`}
            </p>
            {checked.compatibility ? <CompatibilityView compatibility={checked.compatibility} heading="Compatibility result" /> : (
              <p className="text-sm text-slate-700">{checked.comparedWithPrevious ? '' : 'No earlier version exists, so there was nothing to compare with.'}</p>
            )}
            <p className="text-xs text-slate-700">Content hash: <code className="break-all">{checked.hash}</code></p>
            {!blockedByIdentical && !published ? (
              <div className="rounded-lg border border-slate-400 bg-white p-4">
                <p className="text-sm text-slate-900">
                  Publishing creates <strong>{checked.name} {checked.version}</strong> in {environment}. It cannot be changed or removed afterwards, and the action is recorded in the audit log.
                </p>
                <button type="button" onClick={confirm} disabled={publish.isPending} className={`mt-3 rounded-md border border-slate-900 bg-slate-900 px-3 py-1 font-medium text-white disabled:opacity-60 ${focus}`}>
                  {publish.isPending ? 'Publishing…' : `Confirm and publish ${checked.version}`}
                </button>
              </div>
            ) : null}
          </section>
        ) : null}

        {publish.isError ? <Refusal error={publish.error} /> : null}
        {published ? (
          <p role="status" className="rounded-lg border border-green-800 bg-green-50 p-4 font-medium text-green-950">
            {published.created ? `Published ${published.name} ${published.version}.` : `${published.name} ${published.version} was already published with this content.`}{' '}
            <Link to={`/e/${environment}/contracts/${published.name}/${published.version}`} className={`underline ${focus}`}>Open it</Link>
          </p>
        ) : null}
      </div>
    </div>
  );
}
