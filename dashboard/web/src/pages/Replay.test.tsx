import { cleanup, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import axe from 'axe-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { destinations, failedList, failedRow, json, overview, renderApp, replayItem, replayPreview, replayRun, replayStarted, RUN_ID, session, type Handler } from '../test/helpers';

const PREVIEW = 'POST /api/environments/prod/failed/azure-service-bus/billing-dlq/replay/preview';
const REPLAY = 'POST /api/environments/prod/failed/azure-service-bus/billing-dlq/replay';
const RUN = `GET /api/environments/prod/replay-runs/${RUN_ID}`;
const CANCEL = `POST /api/environments/prod/replay-runs/${RUN_ID}/cancel`;

const signedIn = (roles: string[] = ['viewer', 'replayer'], extra: Record<string, Handler> = {}): Record<string, Handler> => ({
  'GET /api/session': () => json(session(['prod', 'staging'], roles, ['prod'])),
  'GET /api/environments/prod/overview': () => json(overview()),
  'GET /api/environments/prod/destinations': () => json(destinations()),
  'GET /api/environments/prod/failed': () => json(failedList([failedRow(), failedRow({ messageId: 'm-2' })])),
  ...extra,
});

afterEach(() => { vi.restoreAllMocks(); });

const bodyOf = (init: RequestInit | undefined): unknown => JSON.parse(typeof init?.body === 'string' ? init.body : 'null');
const urlOf = (input: RequestInfo | URL): string => (typeof input === 'string' ? input : input instanceof URL ? input.href : input.url);

async function select(user: ReturnType<typeof userEvent.setup>, ...ids: string[]) {
  for (const id of ids) await user.click(await screen.findByRole('checkbox', { name: `Select ${id} for replay` }));
}

describe('choosing messages to replay (US-013)', () => {
  it('offers a viewer no way to select or replay', async () => {
    renderApp('/e/prod/failed', signedIn(['viewer']));
    await screen.findByRole('link', { name: 'm-1' });
    expect(screen.queryByRole('checkbox')).not.toBeInTheDocument();
    expect(screen.queryByText('Preview replay')).not.toBeInTheDocument();
  });

  it('lets a replayer pick messages and shows the panel', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn());
    expect(screen.queryByRole('heading', { name: /Replay \d/ })).not.toBeInTheDocument();
    await select(user, 'm-1', 'm-2');
    expect(await screen.findByRole('heading', { name: /Replay 2 messages from Azure Service Bus · billing-dlq/ })).toBeInTheDocument();
    await user.click(screen.getByRole('checkbox', { name: 'Select m-2 for replay' }));
    expect(screen.getByRole('heading', { name: /Replay 1 message from/ })).toBeInTheDocument();
  });

  it('allows one destination at a time', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], {
      'GET /api/environments/prod/destinations': () => json(destinations([['azure-service-bus', 'billing-dlq', 'none'], ['azure-service-bus', 'other-dlq', 'none']])),
      'GET /api/environments/prod/failed': () => json(failedList([failedRow(), failedRow({ messageId: 'o-1', destination: 'other-dlq' })])),
    }));
    await select(user, 'm-1');
    expect(screen.getByRole('checkbox', { name: 'Select o-1 for replay' })).toBeDisabled();
  });

  it('does not offer a destination that cannot be replayed, or a message without an id', async () => {
    renderApp('/e/prod/failed', signedIn(['replayer'], {
      'GET /api/environments/prod/destinations': () => {
        const d = destinations();
        const first = d.destinations[0]!;
        return json({ ...d, destinations: [{ ...first, capabilities: { ...first.capabilities, replay: { allowed: false, reason: 'Replay is only offered for consumer parking queues.' } } }] });
      },
      'GET /api/environments/prod/failed': () => json(failedList([failedRow(), failedRow({ messageId: null })])),
    }));
    await screen.findByRole('link', { name: 'm-1' });
    for (const box of screen.getAllByRole('checkbox')) expect(box).toBeDisabled();
  });

  it('does not offer a message without an id, even where replay is allowed', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], { 'GET /api/environments/prod/failed': () => json(failedList([failedRow(), failedRow({ messageId: null })])) }));
    await screen.findByRole('link', { name: 'm-1' });
    const boxes = screen.getAllByRole('checkbox');
    expect(boxes).toHaveLength(2);
    expect(boxes[0]).toBeEnabled();
    expect(boxes[1]).toBeDisabled();
    await user.click(boxes[0]!);
    expect(await screen.findByRole('heading', { name: /Replay 1 message/ })).toBeInTheDocument();
  });

  it('clears the selection when the search is run again', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn());
    await select(user, 'm-1');
    await screen.findByRole('heading', { name: /Replay 1 message/ });
    await user.click(screen.getByRole('button', { name: 'Search' }));
    await waitFor(() => { expect(screen.queryByRole('heading', { name: /Replay \d/ })).not.toBeInTheDocument(); });
  });
});

describe('previewing and replaying', () => {
  it('previews first, sends nothing, and replays only after the operator chooses to', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview([replayItem(), replayItem({ messageId: 'm-2' })])),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun({ messageCount: 2, items: [replayItem({ outcome: 'replayed', detail: 'Replayed.' }), replayItem({ messageId: 'm-2', outcome: 'notFound', target: null, detail: 'Not in the failure destination any more: it may already have been replayed.' })] })),
    }));
    await select(user, 'm-1', 'm-2');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    const table = await screen.findByRole('table', { name: 'What a replay would do' });
    expect(within(table).getAllByText('application billing')).toHaveLength(2);
    expect(h.calls()).not.toContain(REPLAY);   // the preview sent nothing
    const preview = h.fetch.mock.calls.find(([input, init]) => urlOf(input).endsWith('/replay/preview') && init?.method === 'POST');
    expect(bodyOf(preview?.[1])).toEqual({ messageIds: ['m-1', 'm-2'] });
    expect(new Headers(preview?.[1]?.headers).get('X-CSRF-TOKEN')).toBe('csrf-token-1');

    await user.click(screen.getByRole('button', { name: 'Replay 2 messages' }));
    const results = await screen.findByRole('table', { name: 'What the replay did' });
    expect(within(results).getByText('Replayed')).toBeInTheDocument();
    expect(within(results).getByText('Not found')).toBeInTheDocument();
    const replay = h.fetch.mock.calls.find(([input, init]) => urlOf(input).endsWith('/replay') && init?.method === 'POST');
    expect(bodyOf(replay?.[1])).toEqual({ messageIds: ['m-1', 'm-2'], acknowledgeValidation: false });
    expect(new Headers(replay?.[1]?.headers).get('X-CSRF-TOKEN')).toBe('csrf-token-1');
    expect(screen.getByText(/Replay finished\. 1 replayed, 1 not found\./)).toBeInTheDocument();
  });

  it('will not replay a validation failure until the warning is acknowledged, and then says so to the host', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview([replayItem({ stage: 'validation', warnings: ['This message failed validation. It will fail validation again when replayed until the source or the contract problem is fixed.'] })], { requiresAcknowledgement: true, validationIds: ['m-1'] })),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun()),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    expect(await screen.findByText(/will fail validation again/)).toBeInTheDocument();
    const go = screen.getByRole('button', { name: 'Replay 1 message' });
    expect(go).toBeDisabled();
    await user.click(screen.getByRole('checkbox', { name: /I understand that the messages marked above failed validation/ }));
    expect(go).toBeEnabled();
    await user.click(go);
    await screen.findByRole('table', { name: 'What the replay did' });
    const replay = h.fetch.mock.calls.find(([input, init]) => urlOf(input).endsWith('/replay') && init?.method === 'POST');
    expect(bodyOf(replay?.[1])).toEqual({ messageIds: ['m-1'], acknowledgeValidation: true });
  });

  it('offers nothing to replay when the preview says no message would be', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], { [PREVIEW]: () => json(replayPreview([replayItem({ outcome: 'notFound', target: null })])) }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    expect(await screen.findByRole('button', { name: 'Replay 0 messages' })).toBeDisabled();
  });

  it('shows the host\'s wording when a preview is refused, and starts nothing', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json({ status: 400, title: 'At most 2 messages may be replayed in one request; nothing was replayed.', code: 'batch-too-large' }, 400),
    }));
    await select(user, 'm-1', 'm-2');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    expect(await screen.findByText(/At most 2 messages may be replayed/)).toBeInTheDocument();
    expect(h.calls()).not.toContain(REPLAY);
  });

  it('does not let the operator start twice', async () => {
    const user = userEvent.setup();
    let release: (() => void) | undefined;
    const h = renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => new Promise<Response>((resolve) => { release = () => { resolve(json(replayStarted(), 202)); }; }),
      [RUN]: () => json(replayRun()),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    expect(screen.getByRole('button', { name: 'Starting…' })).toBeDisabled();
    expect(screen.getByRole('checkbox', { name: 'Select m-1 for replay' })).toBeDisabled();   // the selection is frozen while it starts
    release?.();
    await screen.findByRole('table', { name: 'What the replay did' });
    expect(h.calls().filter((c) => c === REPLAY)).toHaveLength(1);
  });
});

describe('a replay in progress, and how it ends', () => {
  it('can be cancelled, and reports what was not done', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun({ state: 'running', finishedAt: null, items: [], incomplete: null, cancelled: null, auditRecorded: null })),
      [CANCEL]: () => json(replayRun({ cancelled: true, incomplete: true, items: [replayItem({ outcome: 'incomplete', target: null, detail: 'Cancelled before this message was reached.' })] })),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    expect(await screen.findByText(/Replaying 1 message…/)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Cancel replay' }));
    expect(await screen.findByText(/Replay cancelled\./)).toBeInTheDocument();
    expect(screen.getByText('Not done')).toBeInTheDocument();
    expect(screen.getByText(/Not every message was handled/)).toBeInTheDocument();
    const cancel = h.fetch.mock.calls.find(([input]) => urlOf(input).endsWith('/cancel'));
    expect(new Headers(cancel?.[1]?.headers).get('X-CSRF-TOKEN')).toBe('csrf-token-1');
  });

  it('keeps the selection locked after the run ends until the operator is done, so the results never sit under another selection', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun()),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    await screen.findByRole('table', { name: 'What the replay did' });
    expect(screen.getByRole('checkbox', { name: 'Select m-1 for replay' })).toBeDisabled();
    expect(screen.getByRole('checkbox', { name: 'Select m-2 for replay' })).toBeDisabled();
    await user.click(screen.getByRole('button', { name: 'Done' }));
    expect(screen.getByRole('checkbox', { name: 'Select m-2 for replay' })).toBeEnabled();
  });

  it('does not tell the operator that a message not done is still in the failure destination', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun({ incomplete: true, items: [replayItem({ outcome: 'incomplete', target: null, detail: 'Not replayed. It may not be in the failure destination any more, or another operator may hold it.' })] })),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    expect(await screen.findByText(/Not every message was handled/)).toHaveTextContent(/read each one’s note/);
    expect(screen.queryByText(/are still in the failure destination/)).not.toBeInTheDocument();
  });

  it('says a send that timed out is unknown, never failed, and warns of a duplicate', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun({
        items: [replayItem({ outcome: 'unknown', detail: 'The broker did not answer in time.' })],
        duplicateWarning: 'A duplicate is possible: the original was not settled, so the message may now be in both places. Consumers deduplicate by message id.',
      })),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    expect(await screen.findByText('Unknown: it may have been sent')).toBeInTheDocument();
    expect(screen.getByRole('alert')).toHaveTextContent(/A duplicate is possible/);
    expect(screen.queryByText('Failed')).not.toBeInTheDocument();
  });

  it('keeps the run in view, and cancellable, when one poll fails', async () => {
    const user = userEvent.setup();
    let polls = 0;
    const h = renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => {
        polls += 1;
        return polls <= 3 ? json({ status: 502, title: 'The provider call failed.' }, 502) : json(replayRun());
      },
      [CANCEL]: () => json(replayRun({ cancelled: true, incomplete: true, items: [replayItem({ outcome: 'incomplete', target: null })] })),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    expect(await screen.findByText(/The replay may still be running/, undefined, { timeout: 4000 })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Cancel replay' })).toBeEnabled();
    expect(screen.getByRole('checkbox', { name: 'Select m-1 for replay' })).toBeDisabled();   // still being followed, so still locked
    await user.click(screen.getByRole('button', { name: 'Cancel replay' }));
    expect(await screen.findByText(/Replay cancelled\./)).toBeInTheDocument();
    expect(h.calls()).toContain(CANCEL);
  }, 10_000);

  it('does not start a new search while a replay is being followed', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun({ state: 'running', finishedAt: null, items: [], incomplete: null, cancelled: null, auditRecorded: null })),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    await screen.findByText(/Replaying 1 message…/);
    expect(screen.getByRole('button', { name: 'Search' })).toBeDisabled();
    expect(screen.getByText(/Leaving this page does not stop it/)).toBeInTheDocument();
  });

  it('tells the operator when the outcome could not be recorded in the audit trail', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun({ auditRecorded: false })),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    expect(await screen.findByText(/could not be recorded in the audit trail/)).toBeInTheDocument();
  });

  it('says the list is out of date afterwards without looking at the brokers again', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun()),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    await screen.findByRole('table', { name: 'What the replay did' });
    expect(await screen.findByText(/this list is out of date/)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Done' }));
    expect(screen.queryByRole('heading', { name: /Replay \d/ })).not.toBeInTheDocument();
    expect(h.calls().filter((c) => c === 'GET /api/environments/prod/failed')).toHaveLength(1);
  });

  it('stops polling once the run has finished', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => json(replayRun()),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    await screen.findByRole('table', { name: 'What the replay did' });
    await new Promise((resolve) => setTimeout(resolve, 1800));   // longer than one polling interval
    expect(h.calls().filter((c) => c === RUN)).toHaveLength(1);
  });

  it('says so when the host no longer knows the run', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview()),
      [REPLAY]: () => json(replayStarted(), 202),
      [RUN]: () => new Response(null, { status: 404 }),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await user.click(await screen.findByRole('button', { name: 'Replay 1 message' }));
    expect(await screen.findByText(/can no longer follow this replay/)).toBeInTheDocument();
  });

  it('shows ids, targets and notes as text, never as markup', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], {
      [PREVIEW]: () => json(replayPreview([replayItem({ target: '<img src=x onerror=alert(1)>', detail: '<script>alert(1)</script>' })])),
    }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    expect(await screen.findByText('<img src=x onerror=alert(1)>')).toBeInTheDocument();
    expect(document.querySelector('img, script')).toBeNull();
  });

  it('has no accessibility violations in the preview', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['replayer'], { [PREVIEW]: () => json(replayPreview([replayItem({ stage: 'validation', warnings: ['Warning text'] })], { requiresAcknowledgement: true })) }));
    await select(user, 'm-1');
    await user.click(await screen.findByRole('button', { name: 'Preview replay' }));
    await screen.findByRole('table', { name: 'What a replay would do' });
    const result = await axe.run(document.body, { rules: { 'color-contrast': { enabled: false } } });
    expect(result.violations.map((v) => v.id)).toEqual([]);
    cleanup();
  });
});
