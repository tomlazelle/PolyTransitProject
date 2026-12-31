/**
 * Any JSON value, shown as text. It goes through `JSON.stringify` and is rendered as a text node inside <pre>, so markup in a schema or an example
 * (a description that says `<script>`) is characters on the screen and nothing else. The block can be scrolled and focused with the keyboard.
 */
export function JsonText({ value, label }: { value: unknown; label: string }) {
  // JSON.stringify answers undefined for a value that has no JSON form; its typing does not say so.
  const text = (JSON.stringify(value, null, 2) as string | undefined) ?? '';
  return (
    // A scrollable block must be reachable with the keyboard, or a keyboard user cannot read what is cut off.
    <pre
      // eslint-disable-next-line jsx-a11y/no-noninteractive-tabindex
      tabIndex={0}
      aria-label={label}
      className="max-h-[32rem] overflow-auto whitespace-pre rounded-md border border-slate-300 bg-white p-3 text-sm text-slate-900 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700"
    >
      {text}
    </pre>
  );
}
