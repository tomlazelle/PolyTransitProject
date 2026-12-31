import { useId, useRef, useState } from 'react';
import type { StageCount } from '../api/schemas';
import { countText, formatTime, qualityLabel } from '../format';

const badge: Record<StageCount['quality'], string> = {
  exact: 'bg-slate-100 text-slate-900 ring-slate-400',
  approximate: 'bg-amber-100 text-amber-950 ring-amber-700',
  boundedScan: 'bg-amber-100 text-amber-950 ring-amber-700',
};

/**
 * A count, always with its quality label. The method and the time it was sampled sit in a tooltip that opens on hover, on keyboard focus and on click or tap,
 * and closes on Escape. The same text is always in the page for assistive technology (aria-describedby), so nothing depends on the pointer.
 */
export function CountFigure({ count, subject }: { count: StageCount; subject: string }) {
  const tipId = useId();
  const [open, setOpen] = useState(false);
  const button = useRef<HTMLButtonElement>(null);
  return (
    <div className="flex flex-wrap items-center gap-2">
      <p className="text-2xl font-semibold tabular-nums text-slate-900">
        <span className="sr-only">{subject}: </span>
        {countText(count.value, count.quality)}
      </p>
      {/* The pointer handlers sit on the wrapper, which contains the tooltip, so the pointer can move onto the text to read it (WCAG 1.4.13). */}
      <span
        role="presentation"
        className="relative inline-block"
        onMouseEnter={() => { setOpen(true); }}
        onMouseLeave={() => { if (document.activeElement !== button.current) setOpen(false); }}
      >
        <button
          ref={button}
          type="button"
          aria-describedby={tipId}
          aria-expanded={open}
          onClick={() => { setOpen(true); }}   // a tap opens it (hover and focus have already, so a toggle would close it again); Escape, leaving or tapping elsewhere closes it
          onFocus={() => { setOpen(true); }}
          onBlur={() => { setOpen(false); }}
          onKeyDown={(e) => { if (e.key === 'Escape') setOpen(false); }}
          className={`rounded-full px-2 py-0.5 text-xs font-medium ring-1 ring-inset focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700 ${badge[count.quality]}`}
        >
          {qualityLabel[count.quality]}
        </button>
        <span
          id={tipId}
          role="tooltip"
          className={open
            ? 'absolute left-0 top-full z-10 mt-1 w-64 rounded-md bg-slate-900 p-2 text-xs text-white shadow-lg'
            : 'sr-only'}
        >
          Method: {count.method}. Sampled <time dateTime={count.sampledAt}>{formatTime(count.sampledAt)}</time>.
        </span>
      </span>
    </div>
  );
}
