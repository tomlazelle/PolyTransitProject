export function PlaceholderPage({ title, story }: { title: string; story: string }) {
  return (
    <div>
      <h1 className="text-2xl font-semibold text-slate-900">{title}</h1>
      <p className="mt-2 text-slate-700">This view is not built yet ({story}).</p>
    </div>
  );
}
