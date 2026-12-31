import { useEffect, useState } from 'react';

/** The value, once it has stopped changing for `delayMs`. Used so typing in a search box asks the host once, not once per key. */
export function useDebounced<T>(value: T, delayMs: number): T {
  const [settled, setSettled] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => { setSettled(value); }, delayMs);
    return () => { clearTimeout(timer); };
  }, [value, delayMs]);
  return settled;
}
