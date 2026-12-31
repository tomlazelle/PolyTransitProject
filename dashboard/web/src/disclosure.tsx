import { createContext, useCallback, useContext, useMemo, useState } from 'react';
import type { InspectionEffect } from './api/schemas';

type Effect = Exclude<InspectionEffect, 'none'>;

interface Disclosures {
  acknowledged: ReadonlySet<Effect>;
  acknowledge: (effects: readonly Effect[]) => void;
}

const DisclosureContext = createContext<Disclosures | null>(null);

/**
 * What the operator has acknowledged in this browser session: that looking at messages on SQS or RabbitMQ touches them. It is held in memory only, so a reload asks again,
 * and it is not sent anywhere. It lives above the pages so that going from the list to a message and back does not ask twice.
 */
export function DisclosureProvider({ children }: { children: React.ReactNode }) {
  const [acknowledged, setAcknowledged] = useState<ReadonlySet<Effect>>(new Set());
  const acknowledge = useCallback((effects: readonly Effect[]) => { setAcknowledged((current) => new Set([...current, ...effects])); }, []);
  const value = useMemo(() => ({ acknowledged, acknowledge }), [acknowledged, acknowledge]);
  return <DisclosureContext.Provider value={value}>{children}</DisclosureContext.Provider>;
}

/** The effects among `effects` that still need acknowledging, and the way to acknowledge them. Azure peeks and has no effect to disclose. */
export function useDisclosure(effects: readonly InspectionEffect[]): { pending: Effect[]; acknowledge: () => void } {
  const context = useContext(DisclosureContext);
  if (!context) throw new Error('DisclosureProvider is missing.');
  const { acknowledged, acknowledge } = context;
  const pending = [...new Set(effects)].filter((e): e is Effect => e !== 'none' && !acknowledged.has(e));
  return { pending, acknowledge: () => { acknowledge(pending); } };
}
