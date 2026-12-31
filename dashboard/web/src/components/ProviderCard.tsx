import { useId } from 'react';
import type { ProviderOverview, Stage } from '../api/schemas';
import { providerName, stageHelp, stageName } from '../format';
import { CountFigure } from './CountFigure';

const health: Record<ProviderOverview['health'], { label: string; glyph: string; style: string }> = {
  ok: { label: 'Healthy', glyph: '✔', style: 'bg-green-100 text-green-950 ring-green-700' },
  degraded: { label: 'Degraded', glyph: '▲', style: 'bg-amber-100 text-amber-950 ring-amber-700' },
  unavailable: { label: 'Unavailable', glyph: '✖', style: 'bg-red-100 text-red-950 ring-red-700' },
  unknown: { label: 'Not checked', glyph: '?', style: 'bg-slate-100 text-slate-900 ring-slate-400' },
};

function StageBody({ stage, provider }: { stage: Stage; provider: string }) {
  switch (stage.status) {
    case 'ok':
      return (
        <>
          <CountFigure count={stage.failed} subject={`Failed messages, ${stageName[stage.source]}, ${provider}`} />
          <p className="mt-1 text-xs text-slate-700">
            {stage.destinationCount.toString()} {stage.destinationCount === 1 ? 'destination' : 'destinations'}
          </p>
        </>
      );
    case 'unsupported':
      return (
        <>
          <p className="font-medium text-slate-900">Not supported here</p>
          {stage.reason ? <p className="mt-1 text-xs text-slate-700">{stage.reason}</p> : null}
        </>
      );
    case 'notConfigured':
      return (
        <>
          <p className="font-medium text-slate-900">None configured</p>
          {stage.reason ? <p className="mt-1 text-xs text-slate-700">{stage.reason}</p> : null}
        </>
      );
    case 'error':
      return (
        <>
          <p className="font-medium text-red-900">Could not be read</p>
          <p className="mt-1 text-xs text-slate-700">{stage.error.message}</p>
        </>
      );
  }
}

/** One provider in one environment. A provider that fails shows its own error and never affects another card. */
export function ProviderCard({ provider }: { provider: ProviderOverview }) {
  const headingId = useId();
  const h = health[provider.health];
  const name = providerName(provider.provider);
  return (
    <section aria-labelledby={headingId} className="rounded-lg border border-slate-300 bg-white p-4 shadow-sm">
      <div className="flex items-center justify-between gap-2">
        <h2 id={headingId} className="text-lg font-semibold text-slate-900">{name}</h2>
        <span className={`inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-xs font-medium ring-1 ring-inset ${h.style}`}>
          <span aria-hidden="true">{h.glyph}</span>
          <span><span className="sr-only">Health: </span>{h.label}</span>
        </span>
      </div>
      <ul className="mt-3 divide-y divide-slate-200">
        {provider.stages.map((stage) => (
          <li key={stage.source} className="py-3">
            <h3 className="text-sm font-medium text-slate-900">{stageName[stage.source]}</h3>
            <p className="mb-1 text-xs text-slate-700">{stageHelp[stage.source]}</p>
            <StageBody stage={stage} provider={name} />
          </li>
        ))}
      </ul>
    </section>
  );
}
