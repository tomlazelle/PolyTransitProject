import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';
import { useEffect, useMemo, useState } from 'react';
import { Navigate, Route, Routes, useLocation, useMatch, useParams } from 'react-router';
import { createApiClient, NotFoundError, UnauthorizedError, UnexpectedResponseError, type ApiClient } from './api/client';
import { ApiProvider, useApi } from './api/context';
import { Layout } from './components/Layout';
import { ContractDetailPage } from './pages/ContractDetail';
import { ContractsPage } from './pages/Contracts';
import { OverviewPage, ErrorNotice } from './pages/Overview';
import { PublishPage } from './pages/Publish';
import { FailedMessageDetailPage } from './pages/FailedMessageDetail';
import { FailedMessagesPage } from './pages/FailedMessages';
import { DisclosureProvider } from './disclosure';

export const signInUrl = (returnPath: string): string => `/auth/login?returnUrl=${encodeURIComponent(returnPath)}`;

export interface AppProps {
  /** Replaced in tests; the real one is the browser's fetch. */
  fetch?: typeof fetch;
  /** Replaced in tests; the real one leaves the page for the sign-in endpoint. */
  goToSignIn?: (returnPath: string) => void;
  queryClient?: QueryClient;
}

const defaultGoToSignIn = (returnPath: string): void => { window.location.assign(signInUrl(returnPath)); };

export function createQueryClient(): QueryClient {
  // No cache survives a reload (it lives in memory only) and nothing is written to browser storage.
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 10_000,
        refetchOnWindowFocus: true,
        // One quiet retry for a network blip. A signed-out, unknown or unexpected answer will not change by asking again.
        retry: (failures, error) => !(error instanceof UnauthorizedError || error instanceof UnexpectedResponseError || error instanceof NotFoundError) && failures < 1,
      },
    },
  });
}

function Screen({ title, children }: { title: string; children?: React.ReactNode }) {
  return (
    <main className="mx-auto max-w-xl px-4 py-16 text-slate-900">
      <h1 className="text-2xl font-semibold">{title}</h1>
      {children}
    </main>
  );
}

/** Sends the visitor to sign-in. It renders no environment data: nothing is held once this shows. */
function SignInRedirect({ goToSignIn }: { goToSignIn: (returnPath: string) => void }) {
  const location = useLocation();
  const returnPath = `${location.pathname}${location.search}`;
  useEffect(() => { goToSignIn(returnPath); }, [goToSignIn, returnPath]);
  return (
    <Screen title="Signing in…">
      <p className="mt-2 text-slate-700">Taking you to sign-in.</p>
      <a className="mt-4 inline-block font-medium text-blue-900 underline" href={signInUrl(returnPath)}>Continue to sign-in</a>
    </Screen>
  );
}

function Shell({ onSignedOut }: { onSignedOut: () => void }) {
  const api = useApi();
  const session = useQuery({
    queryKey: ['session'],
    queryFn: () => api.getSession(),
  });
  const match = useMatch('/e/:environment/*');   // the layout sits above the environment route, so read the name from the URL itself
  if (session.isPending) return <Screen title="Loading…" />;
  if (session.isError) return <Screen title="The dashboard could not start"><div className="mt-4"><ErrorNotice error={session.error} onRetry={() => { void session.refetch(); }} /></div></Screen>;

  const data = session.data;
  const environment = match?.params['environment'] ?? null;
  const known = environment !== null && data.environments.some((e) => e.name === environment);
  return (
    <Layout
      session={data}
      environment={known ? environment : null}
      onSignOut={async () => {
        await api.signOut(data.csrfToken);
        onSignedOut();
      }}
    />
  );
}

function EnvironmentPage({ render }: { render: (environment: string, params: Readonly<Record<string, string | undefined>>) => React.ReactNode }) {
  const params = useParams();
  const { environment } = params;
  const api = useApi();
  const session = useQuery({ queryKey: ['session'], queryFn: () => api.getSession() });
  const visible = session.data?.environments.some((e) => e.name === environment) ?? false;
  if (!environment || !visible) return <p className="text-slate-700">This environment is not available to you.</p>;
  return <>{render(environment, params)}</>;
}

function Home() {
  const api = useApi();
  const session = useQuery({ queryKey: ['session'], queryFn: () => api.getSession() });
  const first = session.data?.environments[0];
  if (!session.data) return null;
  if (!first) return <p className="text-slate-700">No environment is available to you. Ask an administrator for access.</p>;
  return <Navigate to={`/e/${first.name}/overview`} replace />;
}

export function App({ fetch: fetchImpl, goToSignIn = defaultGoToSignIn, queryClient: provided }: AppProps) {
  const queryClient = useMemo(() => provided ?? createQueryClient(), [provided]);
  const [ended, setEnded] = useState<'expired' | 'signedOut' | null>(null);
  const api: ApiClient = useMemo(
    () => createApiClient({
      ...(fetchImpl ? { fetch: fetchImpl } : {}),
      // A 401 anywhere: drop every cached answer first, then leave the screen. Nothing stays readable.
      onUnauthorized: () => { queryClient.clear(); setEnded('expired'); },
    }),
    [fetchImpl, queryClient],
  );

  if (ended === 'expired') return <SignInRedirect goToSignIn={goToSignIn} />;
  if (ended === 'signedOut') {
    return (
      <Screen title="You are signed out">
        <p className="mt-2 text-slate-700">Your dashboard session has ended.</p>
        <a className="mt-4 inline-block rounded-md border border-slate-500 bg-white px-3 py-1 font-medium text-slate-900" href={signInUrl('/')}>Sign in again</a>
      </Screen>
    );
  }

  return (
    <QueryClientProvider client={queryClient}>
      <ApiProvider value={api}>
        <DisclosureProvider>
          <Routes>
            <Route path="/" element={<Shell onSignedOut={() => { queryClient.clear(); setEnded('signedOut'); }} />}>
              <Route index element={<Home />} />
              <Route path="e/:environment/overview" element={<EnvironmentPage render={(env) => <OverviewPage environment={env} />} />} />
              <Route path="e/:environment/contracts" element={<EnvironmentPage render={(env) => <ContractsPage key={env} environment={env} />} />} />
              <Route path="e/:environment/contracts/publish" element={<EnvironmentPage render={(env) => <PublishPage key={env} environment={env} />} />} />
              <Route path="e/:environment/contracts/:name/:version" element={<EnvironmentPage render={(env, params) => <ContractDetailPage environment={env} name={params['name'] ?? ''} version={params['version'] ?? ''} />} />} />
              <Route path="e/:environment/failed" element={<EnvironmentPage render={(env) => <FailedMessagesPage key={env} environment={env} />} />} />
              <Route path="e/:environment/failed/:provider/:destination/:messageId" element={<EnvironmentPage render={(env, params) => <FailedMessageDetailPage key={`${env}/${params['provider'] ?? ''}/${params['destination'] ?? ''}/${params['messageId'] ?? ''}`} environment={env} provider={params['provider'] ?? ''} destination={params['destination'] ?? ''} messageId={params['messageId'] ?? ''} />} />} />
              <Route path="*" element={<p className="text-slate-700">This page does not exist.</p>} />
            </Route>
          </Routes>
        </DisclosureProvider>
      </ApiProvider>
    </QueryClientProvider>
  );
}
