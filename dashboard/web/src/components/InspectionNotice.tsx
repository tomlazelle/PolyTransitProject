import { effectNotice } from '../format';
import type { InspectionEffect } from '../api/schemas';

const focus = 'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700';

/** Shown before the first look at SQS or RabbitMQ messages in a session. Nothing is read until it is acknowledged. */
export function InspectionNotice({ effects, onAcknowledge }: { effects: readonly Exclude<InspectionEffect, 'none'>[]; onAcknowledge: () => void }) {
  return (
    <section aria-labelledby="inspection-notice" className="rounded-lg border border-amber-700 bg-amber-50 p-4 text-amber-950">
      <h2 id="inspection-notice" className="font-semibold">Before you look at these messages</h2>
      <ul className="mt-2 space-y-3">
        {effects.map((effect) => (
          <li key={effect}>
            <p className="font-medium">{effectNotice[effect].title}</p>
            <p className="mt-1 text-sm">{effectNotice[effect].text}</p>
          </li>
        ))}
      </ul>
      <button type="button" onClick={onAcknowledge} className={`mt-3 rounded-md border border-amber-900 bg-white px-3 py-1 text-sm font-medium text-slate-900 ${focus}`}>
        I understand, continue
      </button>
    </section>
  );
}
