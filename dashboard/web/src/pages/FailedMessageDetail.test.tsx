import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import axe from 'axe-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { destinations, failedDetail, json, overview, renderApp, revealed, session, type Handler } from '../test/helpers';

const SENTINEL = 'PAYLOAD-SENTINEL-9917';
const secretJson = JSON.stringify({ orderId: 'o-1', note: SENTINEL, card: { number: '[redacted]' } });

const messagePath = '/e/prod/failed/azure-service-bus/billing-dlq/m-1';
const DETAIL = 'GET /api/environments/prod/failed/azure-service-bus/billing-dlq?messageId=m-1';
const REVEAL = 'POST /api/environments/prod/failed/azure-service-bus/billing-dlq/reveal?messageId=m-1';

const signedIn = (roles: string[] = ['viewer'], extra: Record<string, Handler> = {}): Record<string, Handler> => ({
  'GET /api/session': () => json(session(['prod', 'staging'], roles, ['prod'])),
  'GET /api/environments/prod/overview': () => json(overview()),
  'GET /api/environments/prod/destinations': () => json(destinations()),
  [DETAIL]: () => json(failedDetail()),
  ...extra,
});

const problem = (status: number, body: Record<string, unknown>) => json({ status, ...body }, status);
const posts = (h: ReturnType<typeof renderApp>) => h.fetch.mock.calls.filter(([, init]) => init?.method === 'POST');

afterEach(() => { vi.restoreAllMocks(); });

describe('one message (AC 8, 9)', () => {
  it('shows what failed and where, with fields the broker did not give marked as such', async () => {
    renderApp(messagePath, signedIn(['viewer'], { [DETAIL]: () => json(failedDetail({ causationId: null, traceParent: null })) }));
    expect(await screen.findByRole('heading', { name: 'What failed' })).toBeInTheDocument();
    expect(screen.getByText('handler threw')).toBeInTheDocument();
    expect(screen.getByText('NullReferenceException in the handler')).toBeInTheDocument();
    expect(screen.getByText('Never replayed')).toBeInTheDocument();
    const causation = screen.getByText('Causation id').closest('div');
    expect(causation).not.toBeNull();
    expect(within(causation as HTMLElement).getByText('Not reported')).toBeInTheDocument();
  });

  it('says free text is restricted to payload readers when the host withholds it', async () => {
    renderApp(messagePath, signedIn(['viewer'], { [DETAIL]: () => json(failedDetail({ textWithheld: true, reason: null, description: null, diagnostics: null })) }));
    await screen.findByRole('heading', { name: 'What failed' });
    expect(screen.getAllByText('Restricted to payload readers')).toHaveLength(2);
    expect(screen.getByText(/Free-text diagnostics are restricted/)).toBeInTheDocument();
  });

  it('links the registered contract version to the catalog', async () => {
    renderApp(messagePath, signedIn());
    expect(await screen.findByRole('link', { name: 'Open this version in the contract catalog' })).toHaveAttribute('href', '/e/prod/contracts/orders.order-submitted/1.0');
  });

  it('says when the contract version is not registered, and links nothing', async () => {
    renderApp(messagePath, signedIn(['viewer'], { [DETAIL]: () => json(failedDetail({}, { state: 'not-registered', contract: 'orders.order-submitted', version: '1.0' })) }));
    expect(await screen.findByText('This version is not registered in this environment.')).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: /contract catalog/ })).not.toBeInTheDocument();
  });

  it('says so when there is no registry to ask, or it could not be asked', async () => {
    renderApp(messagePath, signedIn(['viewer'], { [DETAIL]: () => json(failedDetail({}, { state: 'registry-not-configured' })) }));
    expect(await screen.findByText('No contract registry is configured for this environment.')).toBeInTheDocument();
  });

  it('shows an unparseable message as stage unknown with its diagnostics, and says its payload is not retrievable even to a payload-reader', async () => {
    const h = renderApp(messagePath, signedIn(['viewer', 'payload-reader'], {
      [DETAIL]: () => json(failedDetail({ stage: 'unknown', contract: null, contractVersion: null, payloadRetrievable: false, reason: null, description: null, attempts: null, diagnostics: 'envelope could not be read' }, { state: 'no-contract' })),
    }));
    expect(await screen.findByText('Unknown')).toBeInTheDocument();
    expect(screen.getByLabelText('Diagnostics')).toHaveTextContent('envelope could not be read');
    expect(screen.getByText('Payload not retrievable.')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Reveal payload' })).not.toBeInTheDocument();
    expect(posts(h)).toHaveLength(0);
  });

  it('shows markup in diagnostics and descriptions as inert text (AC 10)', async () => {
    renderApp(messagePath, signedIn(['viewer'], {
      [DETAIL]: () => json(failedDetail({ reason: '<img src=x onerror=alert(1)>', description: '<script>alert(2)</script>', diagnostics: '<svg onload=alert(3)>' })),
    }));
    await screen.findByRole('heading', { name: 'What failed' });
    expect(screen.getByText('<img src=x onerror=alert(1)>')).toBeInTheDocument();
    expect(screen.getByLabelText('Diagnostics')).toHaveTextContent('<svg onload=alert(3)>');
    expect(document.querySelectorAll('img, script, svg')).toHaveLength(0);
  });

  it('says plainly that a message someone else replayed is gone, and it is not an error', async () => {
    renderApp(messagePath, signedIn(['viewer'], { [DETAIL]: () => new Response(null, { status: 404 }) }));
    expect(await screen.findByText(/no longer in the failure destination/)).toBeInTheDocument();
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('says so for a destination that is not configured, and looks at nothing', async () => {
    const h = renderApp('/e/prod/failed/azure-service-bus/made-up/m-1', signedIn());
    expect(await screen.findByText('This destination is not available.')).toBeInTheDocument();
    expect(h.calls().some((c) => c.includes('/failed/'))).toBe(false);
  });

  it('asks before looking at an SQS message when linked to directly', async () => {
    const user = userEvent.setup();
    const sqs = '/api/environments/prod/failed/aws-sns-sqs/q?messageId=m-1';
    const h = renderApp('/e/prod/failed/aws-sns-sqs/q/m-1', signedIn(['viewer'], {
      'GET /api/environments/prod/destinations': () => json(destinations([['aws-sns-sqs', 'q', 'receiveAndRelease']])),
      [`GET ${sqs}`]: () => json(failedDetail({ provider: 'aws-sns-sqs', destination: 'q' })),
    }));
    const notice = await screen.findByRole('region', { name: 'Before you look at these messages' });
    expect(h.calls()).not.toContain(`GET ${sqs}`);
    await user.click(within(notice).getByRole('button', { name: 'I understand, continue' }));
    expect(await screen.findByRole('heading', { name: 'What failed' })).toBeInTheDocument();
  });

  it('opens and reveals a message whose id holds a slash, a percent sign or a space', async () => {
    const user = userEvent.setup();
    const id = 'order/123 100%';
    const h = renderApp(`/e/prod/failed/azure-service-bus/billing-dlq/${encodeURIComponent(id)}`, signedIn(['viewer', 'payload-reader'], {
      [`GET /api/environments/prod/failed/azure-service-bus/billing-dlq?messageId=${encodeURIComponent(id)}`]: () => json(failedDetail({ messageId: id })),
      [`POST /api/environments/prod/failed/azure-service-bus/billing-dlq/reveal?messageId=${encodeURIComponent(id)}`]: () => json(revealed('{"a":1}')),
    }));
    await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
    expect(await screen.findByLabelText('Revealed payload')).toBeInTheDocument();
    expect(posts(h)).toHaveLength(1);
  });

  it('has no accessibility violations', async () => {
    renderApp(messagePath, signedIn(['viewer', 'payload-reader']));
    await screen.findByRole('button', { name: 'Reveal payload' });
    const results = await axe.run(document.body);
    expect(results.violations.map((v) => `${v.id}: ${v.help}`)).toEqual([]);
  });
});

describe('revealing a payload (AC 3, 4)', () => {
  it('offers a viewer no way to reveal it, and sends no request', async () => {
    const h = renderApp(messagePath, signedIn(['viewer']));
    expect(await screen.findByText(/Only people with the payload-reader role can reveal it/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /reveal/i })).not.toBeInTheDocument();
    expect(posts(h)).toHaveLength(0);
  });

  it('keeps the payload hidden until asked, then reveals it with the CSRF token', async () => {
    const user = userEvent.setup();
    const h = renderApp(messagePath, signedIn(['viewer', 'payload-reader'], { [REVEAL]: () => json(revealed(secretJson)) }));
    const button = await screen.findByRole('button', { name: 'Reveal payload' });
    expect(posts(h)).toHaveLength(0);   // nothing was asked for yet
    expect(screen.queryByText(new RegExp(SENTINEL))).not.toBeInTheDocument();

    await user.click(button);
    expect(await screen.findByLabelText('Revealed payload')).toHaveTextContent(SENTINEL);
    expect(screen.getByText('1 sensitive value was replaced.')).toBeInTheDocument();
    const [call] = posts(h);
    expect(call?.[0]).toBe('/api/environments/prod/failed/azure-service-bus/billing-dlq/reveal?messageId=m-1');
    expect(new Headers(call?.[1]?.headers).get('X-CSRF-TOKEN')).toBe('csrf-token-1');
  });

  it('says so when no redaction rule is configured', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(['viewer', 'payload-reader'], { [REVEAL]: () => json(revealed('{"a":1}', { redactions: 0, redactionConfigured: false })) }));
    await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
    expect(await screen.findByText(/No redaction rules are configured for this environment/)).toBeInTheDocument();
  });

  it('shows a payload full of markup as inert text', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(['viewer', 'payload-reader'], { [REVEAL]: () => json(revealed('<img src=x onerror=alert(1)><script>alert(2)</script>')) }));
    await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
    expect(await screen.findByLabelText('Revealed payload')).toHaveTextContent('<img src=x onerror=alert(1)><script>alert(2)</script>');
    expect(document.querySelectorAll('img, script')).toHaveLength(0);
  });

  it('removes the payload from the screen when it is hidden, and asks the host again to show it again', async () => {
    const user = userEvent.setup();
    const h = renderApp(messagePath, signedIn(['viewer', 'payload-reader'], { [REVEAL]: () => json(revealed(secretJson)) }));
    await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
    await screen.findByLabelText('Revealed payload');
    await user.click(screen.getByRole('button', { name: 'Hide payload' }));
    expect(screen.queryByLabelText('Revealed payload')).not.toBeInTheDocument();
    expect(screen.queryByText(new RegExp(SENTINEL))).not.toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Reveal payload' }));
    await screen.findByLabelText('Revealed payload');
    expect(posts(h)).toHaveLength(2);   // each reveal is its own, recorded, request
  });

  it('holds the payload nowhere but the open view: not in the query cache, not in storage, not after leaving', async () => {
    const user = userEvent.setup();
    const h = renderApp(messagePath, signedIn(['viewer', 'payload-reader'], { [REVEAL]: () => json(revealed(secretJson)) }));
    await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
    await screen.findByLabelText('Revealed payload');
    const held = () => JSON.stringify(h.queryClient.getQueryCache().getAll().map((q) => q.state.data)) + JSON.stringify(h.queryClient.getMutationCache().getAll().map((m) => m.state.data));
    expect(held()).not.toContain(SENTINEL);
    expect(h.queryClient.getMutationCache().getAll()).toHaveLength(0);
    expect(JSON.stringify([Object.entries(window.localStorage), Object.entries(window.sessionStorage)])).not.toContain(SENTINEL);

    await user.click(screen.getByRole('link', { name: 'Back to the failed messages' }));
    expect(screen.queryByText(new RegExp(SENTINEL))).not.toBeInTheDocument();
    expect(held()).not.toContain(SENTINEL);
  });

  it.each([
    [403, { title: 'The dashboard\'s identity may not do this.' }, 'You may not reveal payloads.'],
    [409, { title: 'The payload could not be checked against this environment\'s redaction rules, so it is not shown.', code: 'payload-withheld' }, 'The payload could not be checked against this environment\'s redaction rules, so it is not shown.'],
    [503, { title: 'The audit store is unavailable, so this action was not run.' }, 'The audit store is unavailable, so this action was not run.'],
    [500, {}, 'The payload could not be revealed.'],
  ])('says in the host\'s words why a reveal failed (%i), and shows no payload', async (status, body, words) => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(['viewer', 'payload-reader'], { [REVEAL]: () => problem(status, body) }));
    await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(words);
    expect(screen.queryByLabelText('Revealed payload')).not.toBeInTheDocument();
    await waitFor(() => { expect(screen.getByRole('button', { name: 'Reveal payload' })).toBeEnabled(); });
  });

  it('says a message that has gone since it was listed is gone', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(['viewer', 'payload-reader'], { [REVEAL]: () => new Response(null, { status: 404 }) }));
    await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('This message is no longer in the failure destination.');
  });
});
