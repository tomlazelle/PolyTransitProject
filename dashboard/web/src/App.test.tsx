import { act, cleanup, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import axe from 'axe-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { catalog, destinations, failedList, json, overview, renderApp, session } from './test/helpers';

const signedIn = (extra: Record<string, () => Response> = {}) => ({
  'GET /api/session': () => json(session()),
  'GET /api/environments/prod/overview': () => json(overview()),
  'GET /api/environments/prod/contracts': () => json(catalog()),
  ...extra,
});

afterEach(() => { vi.restoreAllMocks(); });

describe('sign-in', () => {
  it('sends a signed-out visitor to sign-in and shows no environment data (AC 1)', async () => {
    const h = renderApp('/e/prod/overview', { 'GET /api/session': () => new Response(null, { status: 401 }) });
    await waitFor(() => { expect(h.goToSignIn).toHaveBeenCalledWith('/e/prod/overview'); });
    expect(screen.getByRole('heading', { name: 'Signing in…' })).toBeInTheDocument();
    expect(document.body).not.toHaveTextContent('prod');
    expect(screen.queryByRole('combobox')).not.toBeInTheDocument();
    expect(h.calls()).toEqual(['GET /api/session']);   // nothing else was asked for
  });

  it('returns to sign-in and leaves no data on screen when a later request is 401 (AC 8)', async () => {
    const user = userEvent.setup();
    let expired = false;
    const answer = () => (expired ? new Response(null, { status: 401 }) : json(overview()));
    const h = renderApp('/e/prod/overview', signedIn({ 'GET /api/environments/prod/overview': answer, 'GET /api/environments/prod/overview?refresh=true': answer }));
    expect(await screen.findByText('12')).toBeInTheDocument();

    expired = true;
    await user.click(screen.getByRole('button', { name: 'Refresh' }));
    await waitFor(() => { expect(h.goToSignIn).toHaveBeenCalledWith('/e/prod/overview'); });
    expect(screen.queryByText('12')).not.toBeInTheDocument();
    expect(screen.queryByText('RabbitMQ')).not.toBeInTheDocument();
    expect(h.queryClient.getQueryCache().getAll()).toHaveLength(0);   // every cached answer was dropped
  });

  it('signs out with the CSRF token, drops everything and offers to sign in again', async () => {
    const user = userEvent.setup();
    let sent: Headers | undefined;
    const h = renderApp('/e/prod/overview', signedIn({
      'POST /auth/logout': () => new Response(null, { status: 204 }),
    }));
    h.routes['POST /auth/logout'] = ({ init }) => { sent = new Headers(init?.headers); return new Response(null, { status: 204 }); };
    await screen.findByText('12');
    await user.click(screen.getByRole('button', { name: 'Sign out' }));
    expect(await screen.findByRole('heading', { name: 'You are signed out' })).toBeInTheDocument();
    expect(sent?.get('X-CSRF-TOKEN')).toBe('csrf-token-1');
    expect(document.body).not.toHaveTextContent('RabbitMQ');
    expect(screen.getByRole('link', { name: 'Sign in again' })).toHaveAttribute('href', '/auth/login?returnUrl=%2F');
  });

  it('says so, and stays signed in, when signing out fails', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/overview', signedIn({ 'POST /auth/logout': () => new Response(null, { status: 500 }) }));
    await screen.findByText('12');
    await user.click(screen.getByRole('button', { name: 'Sign out' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Signing out failed');
    expect(screen.getByText('12')).toBeInTheDocument();
  });
});

describe('environments', () => {
  it('lists only the environments the session names (edge: one environment)', async () => {
    renderApp('/', { 'GET /api/session': () => json(session(['only-one'])), 'GET /api/environments/only-one/overview': () => json(overview('only-one')) });
    const select = await screen.findByRole('combobox', { name: 'Environment' });
    // The app shows a "Choose…" placeholder for a moment, before it opens the only environment.
    await waitFor(() => { expect(within(select).getAllByRole('option').map((o) => o.textContent)).toEqual(['only-one']); });
    expect(await screen.findByRole('heading', { name: 'Overview: only-one' })).toBeInTheDocument();
  });

  it('opens the first environment from the root and switches with the keyboard-operable select', async () => {
    const user = userEvent.setup();
    const h = renderApp('/', signedIn({ 'GET /api/environments/staging/overview': () => json(overview('staging')) }));
    expect(await screen.findByRole('heading', { name: 'Overview: prod' })).toBeInTheDocument();
    await user.selectOptions(screen.getByRole('combobox', { name: 'Environment' }), 'staging');
    expect(await screen.findByRole('heading', { name: 'Overview: staging' })).toBeInTheDocument();
    expect(h.calls()).toContain('GET /api/environments/staging/overview');
  });

  it('treats an environment not in the session as unavailable without asking the API for it', async () => {
    const h = renderApp('/e/secret-env/overview', { 'GET /api/session': () => json(session()) });
    expect(await screen.findByText('This environment is not available to you.')).toBeInTheDocument();
    expect(h.calls().filter((c) => c.includes('/environments/'))).toEqual([]);   // only the session was asked for
  });

  it('says when nobody gave this user an environment', async () => {
    renderApp('/', { 'GET /api/session': () => json(session([])) });
    expect(await screen.findByText(/No environment is available to you/)).toBeInTheDocument();
    expect(screen.queryByRole('combobox')).not.toBeInTheDocument();
  });

  it('navigates to the Contracts view and to the failed-message view', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/overview', signedIn({ 'GET /api/environments/prod/destinations': () => json(destinations()), 'GET /api/environments/prod/failed': () => json(failedList()) }));
    await screen.findByText('12');
    await user.click(screen.getByRole('link', { name: 'Contracts' }));
    expect(await screen.findByRole('heading', { name: 'Contracts: prod' })).toBeInTheDocument();
    await user.click(screen.getByRole('link', { name: 'Failed messages' }));
    expect(await screen.findByRole('heading', { name: 'Failed messages: prod' })).toBeInTheDocument();
  });
});

describe('overview', () => {
  it('shows health, count with quality, method and refresh time on every provider card (AC 2)', async () => {
    renderApp('/e/prod/overview', signedIn());
    const rabbit = (await screen.findByRole('region', { name: 'RabbitMQ' }));
    expect(within(rabbit).getByText('Healthy')).toBeInTheDocument();
    expect(within(rabbit).getByText('7')).toBeInTheDocument();
    expect(within(rabbit).getByRole('button', { name: 'Exact' })).toBeInTheDocument();
    expect(within(rabbit).getByRole('tooltip')).toHaveTextContent('Method: management-api');
    expect(within(rabbit).getByRole('tooltip').querySelector('time')).toHaveAttribute('datetime', '2026-12-31T10:00:00+00:00');
    expect(document.querySelector('time[datetime="2026-12-31T10:00:05+00:00"]')).not.toBeNull();   // the refresh time
    for (const name of ['RabbitMQ', 'AWS SNS/SQS', 'Azure Service Bus']) expect(screen.getByRole('region', { name })).toBeInTheDocument();
  });

  it('marks an approximate count and names the method in the tooltip, on hover and on keyboard focus (AC 3)', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/overview', signedIn());
    const aws = await screen.findByRole('region', { name: 'AWS SNS/SQS' });
    const badge = within(aws).getByRole('button', { name: 'Approximate' });
    expect(within(aws).getByText('12')).toBeInTheDocument();
    expect(badge).toHaveAccessibleDescription(/Method: sqs-queue-attributes/);

    const tip = within(aws).getByRole('tooltip');
    expect(tip).toHaveClass('sr-only');   // closed: still described to assistive technology, not drawn
    await user.hover(badge);
    expect(tip).not.toHaveClass('sr-only');
    await user.hover(tip);   // the pointer can move onto the text to read it
    expect(tip).not.toHaveClass('sr-only');
    await user.unhover(tip);
    expect(tip).toHaveClass('sr-only');
    await user.click(badge);   // a click or tap keeps it open (it must not toggle it shut) ...
    expect(tip).not.toHaveClass('sr-only');
    await user.unhover(badge);   // ... and leaving with the pointer does not close it while the button has focus
    expect(tip).not.toHaveClass('sr-only');
    await user.keyboard('{Escape}');
    expect(tip).toHaveClass('sr-only');
    act(() => { badge.blur(); badge.focus(); });   // keyboard focus opens it too
    expect(tip).not.toHaveClass('sr-only');
    await user.keyboard('{Escape}');
    expect(tip).toHaveClass('sr-only');
  });

  it('asks the host for new figures only when the Refresh button is pressed, and shows them', async () => {
    const user = userEvent.setup();
    const fresher = overview();
    (fresher.providers[1]!.stages[0] as { failed: { value: number } }).failed.value = 13;
    const h = renderApp('/e/prod/overview', signedIn({ 'GET /api/environments/prod/overview?refresh=true': () => json(fresher) }));
    await screen.findByText('12');
    expect(h.calls().filter((c) => c.includes('overview'))).toEqual(['GET /api/environments/prod/overview']);
    await user.click(screen.getByRole('button', { name: 'Refresh' }));
    expect(await screen.findByText('13')).toBeInTheDocument();   // the fresh figures replace the old ones
    expect(screen.queryByText('12')).not.toBeInTheDocument();
    expect(h.calls()).toContain('GET /api/environments/prod/overview?refresh=true');
    expect(h.calls().filter((c) => c === 'GET /api/environments/prod/overview')).toHaveLength(1);   // and the ordinary request was not repeated
  });

  it('shows a bounded scan as a floor, never as a bare number', async () => {
    renderApp('/e/prod/overview', signedIn());
    const azure = await screen.findByRole('region', { name: 'Azure Service Bus' });
    expect(within(azure).getByText(/at least 9/)).toBeInTheDocument();
    expect(within(azure).getByRole('button', { name: 'Bounded scan (at least)' })).toBeInTheDocument();
  });

  it('lists a stage the provider cannot see as unsupported, with its reason, and not as zero (AC 4)', async () => {
    renderApp('/e/prod/overview', signedIn());
    const rabbit = await screen.findByRole('region', { name: 'RabbitMQ' });
    const sdl = within(rabbit).getByRole('heading', { name: 'SNS subscription-delivery DLQs' }).closest('li')!;
    expect(sdl).toHaveTextContent('Not supported here');
    expect(sdl).toHaveTextContent('AWS SNS/SQS concept');
    expect(sdl).not.toHaveTextContent(/\b0\b/);
    const azure = screen.getByRole('region', { name: 'Azure Service Bus' });
    expect(within(azure).getByRole('heading', { name: 'Azure transfer dead letters' }).closest('li')).toHaveTextContent('None configured');
  });

  it('shows an error state on the failing stage while the other cards still render (AC 5)', async () => {
    renderApp('/e/prod/overview', signedIn());
    const aws = await screen.findByRole('region', { name: 'AWS SNS/SQS' });
    expect(within(aws).getByText('Degraded')).toBeInTheDocument();
    const sdl = within(aws).getByRole('heading', { name: 'SNS subscription-delivery DLQs' }).closest('li')!;
    expect(sdl).toHaveTextContent('Could not be read');
    expect(sdl).toHaveTextContent('The provider did not answer in time.');
    expect(within(screen.getByRole('region', { name: 'RabbitMQ' })).getByText('7')).toBeInTheDocument();
  });

  it('shows one generic error, and nothing from the answer, when the answer has an unexpected shape (edge)', async () => {
    const broken = overview();
    delete (broken.providers[0]!.stages[0] as { failed?: unknown }).failed;   // an "ok" stage with no count
    renderApp('/e/prod/overview', signedIn({ 'GET /api/environments/prod/overview': () => json(broken) }));
    expect(await screen.findByRole('alert')).toHaveTextContent('does not understand');
    expect(screen.queryByText('RabbitMQ')).not.toBeInTheDocument();
    expect(screen.queryByText('12')).not.toBeInTheDocument();
  });

  it('rejects an unknown status, quality or negative count instead of guessing', async () => {
    for (const mutate of [
      (o: ReturnType<typeof overview>) => { (o.providers[0]!.stages[0] as { status: string }).status = 'weird'; },
      (o: ReturnType<typeof overview>) => { (o.providers[0]!.stages[0] as { failed: { quality: string } }).failed.quality = 'guess'; },
      (o: ReturnType<typeof overview>) => { (o.providers[0]!.stages[0] as { failed: { value: number } }).failed.value = -1; },
      (o: ReturnType<typeof overview>) => { o.generatedAt = 'yesterday'; },
    ]) {
      const broken = overview();
      mutate(broken);
      renderApp('/e/prod/overview', signedIn({ 'GET /api/environments/prod/overview': () => json(broken) }));
      expect(await screen.findByRole('alert')).toHaveTextContent('does not understand');
      cleanup();
    }
  });

  it('shows a generic error, never the server text, when the request fails', async () => {
    renderApp('/e/prod/overview', signedIn({ 'GET /api/environments/prod/overview': () => new Response('amqp://user:secret@broker', { status: 502 }) }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('The overview could not be loaded.');
    expect(document.body).not.toHaveTextContent('amqp');
  });

  it('renders text from the API as text, never as markup', async () => {
    const hostile = overview();
    (hostile.providers[0]!.stages[1] as { reason: string }).reason = '<img src=x onerror="alert(1)"><script>alert(2)</script>';
    renderApp('/e/prod/overview', signedIn({ 'GET /api/environments/prod/overview': () => json(hostile) }));
    await screen.findByRole('region', { name: 'RabbitMQ' });
    expect(document.querySelector('img')).toBeNull();
    expect(document.querySelector('script')).toBeNull();
    expect(document.body).toHaveTextContent('<img src=x onerror="alert(1)">');
  });

  it('keeps nothing in browser storage', async () => {
    const set = vi.spyOn(Storage.prototype, 'setItem');
    renderApp('/e/prod/overview', signedIn());
    await screen.findByText('12');
    expect(set).not.toHaveBeenCalled();
    expect(window.localStorage.length + window.sessionStorage.length).toBe(0);
  });
});

describe('accessibility (AC 7)', () => {
  it('has no axe violations on the Overview', async () => {
    renderApp('/e/prod/overview', signedIn());
    await screen.findByText('12');
    // jsdom draws nothing, so contrast cannot be measured here: the palette is chosen for it and checked in a real browser.
    const results = await axe.run(document.body, { rules: { 'color-contrast': { enabled: false } } });
    expect(results.violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.html).join(' | ')}`)).toEqual([]);
  });

  it('can be used by keyboard alone: skip link, environment, navigation, sign out, refresh, then each count', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/overview', signedIn());
    await screen.findByText('12');
    const stops: string[] = [];
    for (let i = 0; i < 12; i++) {
      await user.tab();
      const el = document.activeElement as HTMLElement;
      stops.push(el.getAttribute('aria-label') ?? el.textContent);
    }
    expect(stops.slice(0, 7)).toEqual(['Skip to the content', 'prodstaging', 'Overview', 'Contracts', 'Failed messages', 'Sign out', 'Refresh']);
    expect(stops.slice(7, 10)).toEqual(['Exact', 'Approximate', 'Bounded scan (at least)']);   // every quality label is reachable
    // and the navigation works from the keyboard
    const link = screen.getByRole('link', { name: 'Contracts' });
    link.focus();
    await user.keyboard('{Enter}');
    expect(await screen.findByRole('heading', { name: 'Contracts: prod' })).toBeInTheDocument();
  });
});
