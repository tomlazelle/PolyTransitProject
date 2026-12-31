/**
 * Text that came from a message or a broker (a payload, diagnostics), shown exactly as characters. It is a text node inside <pre>, never markup, so `<script>` or `<img onerror>`
 * in it is only letters on the screen. It can be scrolled and focused with the keyboard.
 */
export function TextBlock({ text, label }: { text: string; label: string }) {
  return (
    <pre
      // eslint-disable-next-line jsx-a11y/no-noninteractive-tabindex
      tabIndex={0}
      aria-label={label}
      className="max-h-[32rem] overflow-auto whitespace-pre-wrap break-words rounded-md border border-slate-300 bg-white p-3 text-sm text-slate-900 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700"
    >
      {text}
    </pre>
  );
}
