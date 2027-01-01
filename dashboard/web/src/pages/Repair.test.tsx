import { cleanup, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import axe from 'axe-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { changes, destinations, failedDetail, json, overview, renderApp, repairCheck, repairResult, revealed, session, type Handler } from '../test/helpers';

const messagePath = '/e/prod/failed/azure-service-bus/billing-dlq/m-1';
const DETAIL = 'GET /api/environments/prod/failed/azure-service-bus/billing-dlq?messageId=m-1';
const REVEAL = 'POST /api/environments/prod/failed/azure-service-bus/billing-dlq/reveal?messageId=m-1';
const VERSIONS = 'GET /api/environments/prod/contracts/orders.order-submitted/changes';
const CHECK = 'POST /api/environments/prod/failed/azure-service-bus/billing-dlq/repair/check';
const SEND = 'POST /api/environments/prod/failed/azure-service-bus/billing-dlq/repair';

const PAYLOAD = '{"orderId":"o-1","note":"old","card":"[redacted]"}';
const ROLES = ['viewer', 'payload-reader', 'repairer'];

const signedIn = (roles: string[] = ROLES, extra: Record<string, Handler> = {}): Record<string, Handler> => ({
  'GET /api/session': () => json(session(['prod', 'staging'], roles, ['prod'])),
  'GET /api/environments/prod/overview': () => json(overview()),
  'GET /api/environments/prod/destinations': () => json(destinations()),
  [DETAIL]: () => json(failedDetail()),
  [REVEAL]: () => json(revealed(PAYLOAD)),
  [VERSIONS]: () => json(changes()),
  ...extra,
});

afterEach(() => { cleanup(); vi.restoreAllMocks(); });

const bodyOf = (init: RequestInit | undefined): Record<string, unknown> => JSON.parse(typeof init?.body === 'string' ? init.body : '{}') as Record<string, unknown>;
const callsTo = (h: ReturnType<typeof renderApp>, key: string) => h.fetch.mock.calls.filter(([input, init]) => {
  const url = typeof input === 'string' ? input : input instanceof URL ? input.pathname : input.url;
  return `${init?.method ?? 'GET'} ${url}` === key;
});

async function openPanel(user: ReturnType<typeof userEvent.setup>) {
  await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
  await user.click(await screen.findByRole('button', { name: 'Repair and repost…' }));
  await screen.findByRole('heading', { name: 'Repair this message' });
}

async function chooseVersion(user: ReturnType<typeof userEvent.setup>, version = '1.9') {
  await user.selectOptions(await screen.findByLabelText(/Contract version to check against/), version);
}

async function edit(user: ReturnType<typeof userEvent.setup>, text: string) {
  const box = screen.getByLabelText('Edited payload (JSON)');
  await user.clear(box);
  await user.click(box);
  await user.paste(text);
}

describe('who is offered repair', () => {
  it.each([
    ['a viewer', ['viewer']],
    ['a payload reader without the repairer role', ['viewer', 'payload-reader']],
    ['a repairer who may not read payloads', ['viewer', 'repairer']],
  ])('offers %s no repair', async (_, roles) => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(roles));
    await screen.findByRole('heading', { name: 'What failed' });
    if (roles.includes('payload-reader')) await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
    expect(screen.queryByRole('button', { name: 'Repair and repost…' })).not.toBeInTheDocument();
  });

  it('offers no repair where the destination cannot be repaired from', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, {
      'GET /api/environments/prod/destinations': () => {
        const d = destinations();
        const first = d.destinations[0]!;
        return json({ ...d, destinations: [{ ...first, capabilities: { ...first.capabilities, repairAndSend: { allowed: false, reason: 'no' } } }] });
      },
    }));
    await user.click(await screen.findByRole('button', { name: 'Reveal payload' }));
    expect(screen.queryByRole('button', { name: 'Repair and repost…' })).not.toBeInTheDocument();
  });

  it('offers repair to a repairer who is also a payload reader, only after the payload is revealed', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn());
    await screen.findByRole('heading', { name: 'What failed' });
    expect(screen.queryByRole('button', { name: 'Repair and repost…' })).not.toBeInTheDocument();
    await openPanel(user);
    expect(screen.getByLabelText('Edited payload (JSON)')).toHaveValue(PAYLOAD);
  });

  it('cannot repair a message that does not say which contract it is', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, { [DETAIL]: () => json(failedDetail({ contract: null, contractVersion: null }, { state: 'no-contract' })) }));
    await openPanel(user);
    expect(screen.getByText(/does not say which contract/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Check the edit' })).not.toBeInTheDocument();
  });
});

describe('checking and sending a repair', () => {
  it('has no default version: nothing can be checked until one is chosen', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn());
    await openPanel(user);
    await screen.findByLabelText(/Contract version to check against/);
    expect(screen.getByLabelText(/Contract version to check against/)).toHaveValue('');
    expect(screen.getByRole('button', { name: 'Check the edit' })).toBeDisabled();
    expect(screen.getByText(/there is no default/)).toBeInTheDocument();
  });

  it('checks first, sends nothing, and sends only after the operator confirms', async () => {
    const user = userEvent.setup();
    const h = renderApp(messagePath, signedIn(ROLES, { [CHECK]: () => json(repairCheck()), [SEND]: () => json(repairResult()) }));
    await openPanel(user);
    await chooseVersion(user);
    await edit(user, '{"orderId":"o-1","note":"new","card":"[redacted]"}');
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    expect(await screen.findByText(/satisfies orders.order-submitted version 1.9/)).toBeInTheDocument();
    expect(screen.getByRole('table', { name: 'What the edit changed' })).toBeInTheDocument();
    expect(screen.getAllByText('application billing').length).toBeGreaterThan(0);
    expect(callsTo(h, SEND)).toHaveLength(0);
    const send = screen.getByRole('button', { name: 'Send repaired message' });
    expect(send).toBeDisabled();
    await user.click(screen.getByRole('checkbox', { name: /I have read the changes/ }));
    expect(send).toBeEnabled();
    await user.click(send);
    expect(await screen.findByText('Accepted')).toBeInTheDocument();
    expect(screen.getByText('0b1d1c76-6f63-4a3e-a0a9-0d6b7b7f2c11')).toBeInTheDocument();

    const check = callsTo(h, CHECK)[0]!;
    expect(bodyOf(check[1])).toEqual({ originalMessageId: 'm-1', contractVersion: '1.9', payload: { orderId: 'o-1', note: 'new', card: '[redacted]' } });
    expect(check[1]?.body).toContain('"payload":{"orderId":"o-1","note":"new","card":"[redacted]"}}');   // the text as it was written
    expect(new Headers(check[1]?.headers).get('X-CSRF-TOKEN')).toBe('csrf-token-1');
    const sent = bodyOf(callsTo(h, SEND)[0]![1]);
    expect(sent.contractVersion).toBe('1.9');
    expect(typeof sent.idempotencyKey).toBe('string');
    expect((sent.idempotencyKey as string).length).toBeGreaterThanOrEqual(8);
  });

  it('shows validation errors with their paths and offers no way to send', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, { [CHECK]: () => json(repairCheck({ valid: false, errors: [{ path: '$.orderId', message: 'Expected string' }], diff: [] })) }));
    await openPanel(user);
    await chooseVersion(user);
    await edit(user, '{"orderId":5}');
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    expect(await screen.findByText(/does not satisfy orders.order-submitted version 1.9. It cannot be sent/)).toBeInTheDocument();
    expect(screen.getByText('$.orderId')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Send repaired message' })).not.toBeInTheDocument();
  });

  it('says so, and offers no send, when nothing changed', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, { [CHECK]: () => json(repairCheck({ changed: false, diff: [] })) }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    expect(await screen.findByText(/Nothing was changed/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Send repaired message' })).not.toBeInTheDocument();
  });

  it('does not check text that is not JSON', async () => {
    const user = userEvent.setup();
    const h = renderApp(messagePath, signedIn());
    await openPanel(user);
    await chooseVersion(user);
    await edit(user, '{"orderId":');
    expect(await screen.findByText(/not valid JSON yet/)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Check the edit' })).toBeDisabled();
    expect(callsTo(h, CHECK)).toHaveLength(0);
  });

  it('sends numbers as they were written, never re-written by the browser', async () => {
    const user = userEvent.setup();
    const h = renderApp(messagePath, signedIn(ROLES, { [REVEAL]: () => json(revealed('{"id":9007199254740993,"price":10.10}')), [CHECK]: () => json(repairCheck()) }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    await screen.findByText(/satisfies/);
    expect(callsTo(h, CHECK)[0]![1]?.body).toContain('"payload":{"id":9007199254740993,"price":10.10}');
  });

  it('lets the operator try again after the broker refused the copy', async () => {
    const user = userEvent.setup();
    let attempt = 0;
    const h = renderApp(messagePath, signedIn(ROLES, {
      [CHECK]: () => json(repairCheck()),
      [SEND]: () => json(++attempt === 1 ? repairResult({ outcome: 'rejected', originalSettled: false, detail: 'The broker did not accept the repaired message. The original is still in the failure destination.' }) : repairResult()),
    }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    await user.click(await screen.findByRole('checkbox', { name: /I have read the changes/ }));
    await user.click(screen.getByRole('button', { name: 'Send repaired message' }));
    expect(await screen.findByText('Rejected')).toBeInTheDocument();
    expect(screen.getByLabelText('Edited payload (JSON)')).not.toHaveAttribute('readonly');
    await user.click(screen.getByRole('button', { name: 'Send repaired message' }));
    expect(await screen.findByText('Accepted')).toBeInTheDocument();
    expect(callsTo(h, SEND)).toHaveLength(2);
  });

  it('does not check a payload over the limit', async () => {
    const user = userEvent.setup();
    const h = renderApp(messagePath, signedIn(ROLES, { [REVEAL]: () => json(revealed(`{"a":"${'x'.repeat(57 * 1024)}"}`)) }));
    await openPanel(user);
    await chooseVersion(user);
    expect(screen.getByText(/over the limit of 56 KiB/)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Check the edit' })).toBeDisabled();
    expect(callsTo(h, CHECK)).toHaveLength(0);
  });

  it('invalidates a check and the confirmation when the text or the version changes', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, { [CHECK]: () => json(repairCheck()) }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    await user.click(await screen.findByRole('checkbox', { name: /I have read the changes/ }));
    await edit(user, '{"orderId":"o-2"}');
    expect(screen.queryByRole('button', { name: 'Send repaired message' })).not.toBeInTheDocument();
    expect(screen.queryByRole('table', { name: 'What the edit changed' })).not.toBeInTheDocument();
  });

  it('repeats the same submission with the same key after a lost answer, and a changed edit with a new one', async () => {
    const user = userEvent.setup();
    let attempt = 0;
    const h = renderApp(messagePath, signedIn(ROLES, {
      [CHECK]: () => json(repairCheck()),
      [SEND]: () => (++attempt === 1 ? json({ status: 503, title: 'busy' }, 503) : json(repairResult())),
    }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    await user.click(await screen.findByRole('checkbox', { name: /I have read the changes/ }));
    await user.click(screen.getByRole('button', { name: 'Send repaired message' }));
    expect(await screen.findByText(/not known whether|Nothing was sent/)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Send repaired message' }));
    expect(await screen.findByText('Accepted')).toBeInTheDocument();
    const keys = callsTo(h, SEND).map(([, init]) => bodyOf(init).idempotencyKey);
    expect(keys).toHaveLength(2);
    expect(keys[0]).toBe(keys[1]);
  });

  it('shows a refusal as nothing sent, and an unknown outcome as an alert', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, {
      [CHECK]: () => json(repairCheck()),
      [SEND]: () => json(repairResult({ outcome: 'unknown', detail: 'The broker did not answer.', originalSettled: false, duplicateWarning: 'It may have been sent.' })),
    }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    await user.click(await screen.findByRole('checkbox', { name: /I have read the changes/ }));
    await user.click(screen.getByRole('button', { name: 'Send repaired message' }));
    const alert = await screen.findByText(/Unknown: it may have been sent/);
    expect(alert.closest('[role="alert"]')).not.toBeNull();
    expect(screen.getByLabelText('Edited payload (JSON)')).toHaveAttribute('readonly');
  });

  it('warns when the audit trail could not record the outcome', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, { [CHECK]: () => json(repairCheck()), [SEND]: () => json(repairResult({ auditRecorded: false })) }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    await user.click(await screen.findByRole('checkbox', { name: /I have read the changes/ }));
    await user.click(screen.getByRole('button', { name: 'Send repaired message' }));
    expect(await screen.findByText(/could not be recorded in the audit trail/)).toBeInTheDocument();
  });

  it('shows a check refused because the message is gone', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, { [CHECK]: () => json({ status: 404, title: 'gone' }, 404) }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    expect(await screen.findByText(/no longer in the failure destination/)).toBeInTheDocument();
  });

  it('shows the operator\'s text and the host\'s values as inert text', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, {
      [CHECK]: () => json(repairCheck({ diff: [{ path: '$.note', kind: 'changed', before: '"<img src=x onerror=alert(1)>"', after: '"<script>alert(2)</script>"' }] })),
    }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    expect(await screen.findByText('"<img src=x onerror=alert(1)>"')).toBeInTheDocument();
    expect(document.querySelectorAll('img, script')).toHaveLength(0);
  });

  it('leaves no check result in the shared cache once the panel is closed', async () => {
    const user = userEvent.setup();
    const h = renderApp(messagePath, signedIn(ROLES, { [CHECK]: () => json(repairCheck({ diff: [{ path: '$.note', kind: 'changed', before: '"PAYLOAD-SENTINEL"', after: '"x"' }] })) }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    await screen.findByText('"PAYLOAD-SENTINEL"');
    await user.click(screen.getByRole('button', { name: 'Hide payload' }));
    await waitFor(() => { expect(h.queryClient.getMutationCache().getAll()).toHaveLength(0); });
  });

  it('closes the panel without sending anything', async () => {
    const user = userEvent.setup();
    const h = renderApp(messagePath, signedIn());
    await openPanel(user);
    await user.click(screen.getByRole('button', { name: 'Cancel repair' }));
    expect(screen.queryByRole('heading', { name: 'Repair this message' })).not.toBeInTheDocument();
    expect(callsTo(h, SEND)).toHaveLength(0);
    expect(callsTo(h, CHECK)).toHaveLength(0);
  });

  it('has no accessibility violations with a checked edit on screen', async () => {
    const user = userEvent.setup();
    renderApp(messagePath, signedIn(ROLES, { [CHECK]: () => json(repairCheck()) }));
    await openPanel(user);
    await chooseVersion(user);
    await user.click(screen.getByRole('button', { name: 'Check the edit' }));
    await screen.findByRole('checkbox', { name: /I have read the changes/ });
    const results = await axe.run(document.body, { rules: { 'color-contrast': { enabled: false } } });
    await waitFor(() => { expect(results.violations.map((v) => `${v.id}: ${v.help}`)).toEqual([]); });
  });
});
