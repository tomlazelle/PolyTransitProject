import type { Compatibility, Verdict } from '../api/schemas';

const words: Record<Verdict, string> = {
  compatible: 'Compatible',
  incompatible: 'Incompatible',
  indeterminate: 'Could not be decided',
};

// The word is always shown; the colour only adds to it.
const tone: Record<Verdict, string> = {
  compatible: 'border-green-800 bg-green-50 text-green-950',
  incompatible: 'border-red-800 bg-red-50 text-red-950',
  indeterminate: 'border-amber-800 bg-amber-50 text-amber-950',
};

/** The registry's compatibility result: the verdict in words, what it was compared with, and every finding. Registry text is rendered as text. */
export function CompatibilityView({ compatibility, heading }: { compatibility: Compatibility; heading: string }) {
  const verdict = compatibility.verdict;
  return (
    <section aria-label={heading} className={`rounded-md border p-3 ${verdict ? tone[verdict] : 'border-slate-400 bg-white text-slate-900'}`}>
      <p className="font-medium">
        {verdict ? words[verdict] : 'No verdict'}
        {compatibility.against ? <span> with version {compatibility.against}</span> : null}
        {compatibility.mode ? <span> ({compatibility.mode} check)</span> : null}
      </p>
      {compatibility.findings.length > 0 ? (
        <ul className="mt-2 space-y-1 text-sm">
          {compatibility.findings.map((f, index) => (
            <li key={`${f.code ?? ''}-${f.path ?? ''}-${index.toString()}`}>
              <span className="font-medium">{f.verdict ? words[f.verdict] : 'Finding'}</span>
              {f.direction ? <span> ({f.direction})</span> : null}
              {f.path ? <span>, at <code>{f.path}</code></span> : null}
              {f.message ? <span>: {f.message}</span> : null}
            </li>
          ))}
        </ul>
      ) : <p className="mt-1 text-sm">No findings.</p>}
    </section>
  );
}
