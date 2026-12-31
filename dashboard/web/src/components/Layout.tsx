import { useState } from 'react';
import { NavLink, Outlet, useLocation, useNavigate } from 'react-router';
import type { Session } from '../api/schemas';

const sections = [
  { path: 'overview', label: 'Overview' },
  { path: 'contracts', label: 'Contracts' },
  { path: 'failed', label: 'Failed messages' },
] as const;

const focus = 'focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700';

/** The frame: a skip link, the environment switcher (only environments the session lists), navigation, who is signed in, and sign out. */
export function Layout({ session, environment, onSignOut }: { session: Session; environment: string | null; onSignOut: () => Promise<void> }) {
  const navigate = useNavigate();
  const location = useLocation();
  const [signOutFailed, setSignOutFailed] = useState(false);
  // /e/<environment>/<section>/…: the section is the third segment, so a contract's own page still counts as Contracts.
  const section = sections.find((s) => s.path === location.pathname.split('/')[3])?.path ?? 'overview';

  return (
    <div className="min-h-screen bg-slate-50 text-slate-900">
      <a href="#main" className={`sr-only focus:not-sr-only focus:absolute focus:left-2 focus:top-2 focus:z-20 focus:rounded-md focus:bg-white focus:px-3 focus:py-2 ${focus}`}>
        Skip to the content
      </a>
      <header className="border-b border-slate-300 bg-white">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center gap-x-6 gap-y-2 px-4 py-3">
          <p className="text-lg font-semibold">PolyTransit dashboard</p>
          {session.environments.length > 0 ? (
            <div className="flex items-center gap-2">
              <label htmlFor="environment" className="text-sm font-medium">Environment</label>
              <select
                id="environment"
                value={environment ?? ''}
                onChange={(e) => { void navigate(`/e/${e.target.value}/${section}`); }}
                className={`rounded-md border border-slate-500 bg-white px-2 py-1 text-sm ${focus}`}
              >
                {environment === null ? <option value="" disabled>Choose…</option> : null}
                {session.environments.map((e) => <option key={e.name} value={e.name}>{e.name}</option>)}
              </select>
            </div>
          ) : null}
          {environment === null ? null : (
            <nav aria-label="Main" className="flex gap-1">
              {sections.map((s) => (
                <NavLink
                  key={s.path}
                  to={`/e/${environment}/${s.path}`}
                  className={({ isActive }) => `rounded-md px-3 py-1 text-sm font-medium ${focus} ${isActive ? 'bg-slate-900 text-white' : 'text-slate-900 hover:bg-slate-200'}`}
                >
                  {s.label}
                </NavLink>
              ))}
            </nav>
          )}
          <div className="ml-auto flex items-center gap-3 text-sm">
            <span>{session.user.name ?? 'Signed in'}</span>
            <button
              type="button"
              onClick={() => { setSignOutFailed(false); onSignOut().catch(() => { setSignOutFailed(true); }); }}
              className={`rounded-md border border-slate-500 bg-white px-3 py-1 font-medium ${focus}`}
            >
              Sign out
            </button>
          </div>
        </div>
        {signOutFailed ? <p role="alert" className="bg-red-50 px-4 py-2 text-sm text-red-950">Signing out failed. Try again.</p> : null}
      </header>
      <main id="main" tabIndex={-1} className="mx-auto max-w-7xl px-4 py-6">
        <Outlet />
      </main>
    </div>
  );
}
