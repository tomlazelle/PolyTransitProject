import { useQuery } from '@tanstack/react-query';
import { Link } from 'react-router';
import { useApi } from '../api/context';
import { CompatibilityView } from '../components/CompatibilityView';
import { JsonText } from '../components/JsonText';
import { RequestError } from '../components/RequestError';
import { NoRegistry, useContractAccess } from './Contracts';

const focus = 'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700';

export const contractKey = (environment: string, name: string, version: string) => ['contract', environment, name, version] as const;
export const changesKey = (environment: string, name: string) => ['changes', environment, name] as const;

function Names({ label, values }: { label: string; values: string[] }) {
  return values.length === 0 ? null : <li>{label}: {values.join(', ')}</li>;
}

export function ContractDetailPage({ environment, name, version }: { environment: string; name: string; version: string }) {
  const api = useApi();
  const access = useContractAccess(environment);
  const detail = useQuery({ queryKey: contractKey(environment, name, version), queryFn: () => api.getContract(environment, name, version), enabled: access.configured });
  const changes = useQuery({ queryKey: changesKey(environment, name), queryFn: () => api.getChanges(environment, name), enabled: access.configured });

  if (!access.ready) return null;
  if (!access.configured) return <div><h1 className="text-2xl font-semibold text-slate-900">Contract</h1><div className="mt-4"><NoRegistry /></div></div>;

  // A failed refresh leaves the last answer in the query; it is not shown beside the error.
  const detailData = detail.isError ? undefined : detail.data;
  const changesData = changes.isError ? undefined : changes.data;
  const here = changesData?.versions.find((v) => v.version === version);
  return (
    <div>
      <p className="text-sm"><Link to={`/e/${environment}/contracts`} className={`text-blue-900 underline ${focus}`}>All contracts</Link></p>
      <h1 className="mt-1 text-2xl font-semibold text-slate-900">{name} <span className="font-normal text-slate-700">version {version}</span></h1>

      <div className="mt-4" aria-live="polite">
        {detail.isPending ? <p className="text-slate-700">Loading the contract…</p> : null}
        {detail.isError ? <RequestError error={detail.error} what="This version" onRetry={() => { void detail.refetch(); }} /> : null}
      </div>

      {detailData ? (
        <div className="mt-2 space-y-6">
          <section aria-label="Details">
            <h2 className="text-lg font-semibold text-slate-900">Details</h2>
            <dl className="mt-2 grid max-w-2xl grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm">
              <dt className="font-medium">Schema type</dt><dd>{detailData.contract.schemaType}</dd>
              <dt className="font-medium">Schema version</dt><dd>{detailData.contract.schemaVersion}</dd>
              <dt className="font-medium">Content hash</dt><dd className="break-all"><code>{detailData.contract.hash}</code></dd>
            </dl>
            <p className="mt-2 text-xs text-slate-700">The registry reports no publisher or publication date, so none is shown. A published version never changes.</p>
            <p className="mt-3 text-sm">
              <Link to={`/e/${environment}/failed?contract=${encodeURIComponent(name)}`} className={`text-blue-900 underline ${focus}`}>Failed messages for {name}</Link>
            </p>
          </section>

          <section aria-label="Compatibility">
            <h2 className="text-lg font-semibold text-slate-900">Compatibility</h2>
            <div className="mt-2" aria-live="polite">
              {changes.isPending ? <p className="text-slate-700">Loading the version history…</p> : null}
              {changes.isError ? <RequestError error={changes.error} what="The version history" onRetry={() => { void changes.refetch(); }} /> : null}
              {here?.compatibility ? <CompatibilityView compatibility={here.compatibility} heading={`Compatibility of version ${version}`} /> : null}
              {here && !here.compatibility ? <p className="text-slate-700">This is the first version, so there is nothing before it to compare with.</p> : null}
              {here?.summary ? (
                <ul className="mt-2 list-disc pl-5 text-sm text-slate-900">
                  <Names label="Properties added" values={here.summary.propertiesAdded} />
                  <Names label="Properties removed" values={here.summary.propertiesRemoved} />
                  <Names label="Now required" values={here.summary.requiredAdded} />
                  <Names label="No longer required" values={here.summary.requiredRemoved} />
                </ul>
              ) : null}
            </div>
          </section>

          <section aria-label="Schema">
            <h2 className="text-lg font-semibold text-slate-900">Schema</h2>
            <div className="mt-2"><JsonText value={detailData.contract.schema} label={`Schema of ${name} ${version}`} /></div>
          </section>

          <section aria-label="Example">
            <h2 className="text-lg font-semibold text-slate-900">Example</h2>
            {detailData.example && detailData.exampleAvailable ? (
              <div className="mt-2">
                <JsonText value={detailData.example.example} label={`Example of ${name} ${version}`} />
                <p className="mt-1 text-xs text-slate-700">Built from the schema alone{detailData.example.verified === false ? ' and not checked against it' : ''}: it shows the shape, not real data.</p>
              </div>
            ) : <p className="mt-2 text-slate-700">The registry could not build an example for this version.</p>}
          </section>

          <section aria-label="Versions">
            <h2 className="text-lg font-semibold text-slate-900">Versions</h2>
            {changesData ? (
              <ul className="mt-2 flex flex-wrap gap-2">
                {changesData.versions.map((v) => (
                  <li key={v.version}>
                    {v.version === version
                      ? <span aria-current="page" className="rounded-md bg-slate-900 px-3 py-1 text-sm font-medium text-white">{v.version}</span>
                      : <Link to={`/e/${environment}/contracts/${name}/${v.version}`} className={`rounded-md border border-slate-500 bg-white px-3 py-1 text-sm font-medium text-slate-900 ${focus}`}>{v.version}</Link>}
                  </li>
                ))}
              </ul>
            ) : <p className="mt-2 text-slate-700">The version list is not available.</p>}
          </section>
        </div>
      ) : null}
    </div>
  );
}
