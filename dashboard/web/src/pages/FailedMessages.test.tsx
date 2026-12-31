import { act, cleanup, screen, within } from '@testing-library/react';
import { focusManager } from '@tanstack/react-query';
import userEvent from '@testing-library/user-event';
import axe from 'axe-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { destinations, failedDetail, failedList, failedRow, json, overview, renderApp, session, type Handler } from '../test/helpers';

const SENTINEL = 'PAYLOAD-SENTINEL-9917';

const signedIn = (roles: string[] = ['viewer'], extra: Record<string, Handler> = {}): Record<string, Handler> => ({
  'GET /api/session': () => json(session(['prod', 'staging'], roles, ['prod'])),
  'GET /api/environments/prod/overview': () => json(overview()),
  'GET /api/environments/prod/destinations': () => json(destinations()),
  'GET /api/environments/prod/failed': () => json(failedList()),
  ...extra,
});

const problem = (status: number, body: Record<string, unknown>) => json({ status, ...body }, status);

afterEach(() => { vi.restoreAllMocks(); });

const listCalls = (h: ReturnType<typeof renderApp>) => h.calls().filter((c) => c.startsWith('GET /api/environments/prod/failed'));

describe('the failed-message list (AC 1, 2)', () => {
  it('lists messages in one shape with stage, source and where each is, and links each to its page', async () => {
    renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed': () => json(failedList([
        failedRow(),
        failedRow({ messageId: 'm-2', provider: 'aws-sns-sqs', destination: 'sdl', source: 'subscriptionDeliveryDeadLetter', stage: 'publishToSubscription', contract: null, contractVersion: null, reason: null, attempts: null }),
        failedRow({ messageId: 'm-3', stage: 'unknown', payloadRetrievable: false }),
      ])),
    }));
    const link = await screen.findByRole('link', { name: 'm-1' });
    expect(link).toHaveAttribute('href', '/e/prod/failed/azure-service-bus/billing-dlq/m-1');
    const table = screen.getByRole('table');
    expect(within(table).getByText('Consumer processing')).toBeInTheDocument();
    expect(within(table).getByText('Delivery to a subscription')).toBeInTheDocument();
    expect(within(table).getByText('SNS subscription-delivery DLQs')).toBeInTheDocument();
    expect(within(table).getByText('Unknown')).toBeInTheDocument();                          // a stage that could not be told is said, not guessed
    expect(within(table).getAllByText('Not reported').length).toBeGreaterThanOrEqual(3);    // contract, reason and attempts the broker did not give
    expect(within(table).getByText('Payload not retrievable')).toBeInTheDocument();
    expect(screen.getByText(/Looked at 3 messages in 1 destination/)).toBeInTheDocument();
  });

  it('says the reason is restricted, not missing, when the host withholds free text', async () => {
    renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed': () => json(failedList([failedRow({ reason: null })], { textWithheld: true })),
    }));
    await screen.findByRole('link', { name: 'm-1' });
    expect(within(screen.getByRole('table')).getByText('Restricted to payload readers')).toBeInTheDocument();
  });

  it('links a message whose id holds a slash so that it opens', async () => {
    renderApp('/e/prod/failed', signedIn(['viewer'], { 'GET /api/environments/prod/failed': () => json(failedList([failedRow({ messageId: 'order/123' })])) }));
    expect(await screen.findByRole('link', { name: 'order/123' })).toHaveAttribute('href', '/e/prod/failed/azure-service-bus/billing-dlq/order%2F123');
  });

  it('shows markup in a reason or a contract name as inert text', async () => {
    renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed': () => json(failedList([failedRow({ reason: '<img src=x onerror=alert(1)><script>alert(2)</script>', contract: '<b>bold</b>' })])),
    }));
    expect(await screen.findByText(/<img src=x onerror=alert\(1\)>/)).toBeInTheDocument();
    expect(document.querySelectorAll('img, script, b')).toHaveLength(0);
  });

  it('never needs a payload to draw the list', async () => {
    const h = renderApp('/e/prod/failed', signedIn(['viewer', 'payload-reader']));
    await screen.findByRole('link', { name: 'm-1' });
    expect(screen.queryByText(SENTINEL)).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /reveal/i })).not.toBeInTheDocument();   // not even for a payload-reader: revealing is on the message's own page
    expect(h.calls().some((c) => c.includes('reveal'))).toBe(false);
  });

  it('says what is wrong when the list cannot be read, and shows no old rows beside it', async () => {
    let failing = false;
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed': () => (failing ? problem(502, { title: 'The provider call failed.' }) : json(failedList())),
    }));
    await screen.findByRole('link', { name: 'm-1' });
    failing = true;
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The provider call failed.');
    expect(screen.queryByRole('link', { name: 'm-1' })).not.toBeInTheDocument();
  });

  it('has no accessibility violations', async () => {
    renderApp('/e/prod/failed', signedIn());
    await screen.findByRole('link', { name: 'm-1' });
    const results = await axe.run(document.body);
    expect(results.violations.map((v) => `${v.id}: ${v.help}`)).toEqual([]);
  });
});

describe('what looking does (AC 5)', () => {
  it('asks before the first look at SQS messages and reads nothing until it is acknowledged', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['viewer'], { 'GET /api/environments/prod/destinations': () => json(destinations([['aws-sns-sqs', 'q', 'receiveAndRelease']])) }));
    const notice = await screen.findByRole('region', { name: 'Before you look at these messages' });
    expect(notice).toHaveTextContent('receives and releases');
    expect(notice).toHaveTextContent('raises each message');
    expect(listCalls(h)).toEqual([]);   // nothing was read

    await user.click(within(notice).getByRole('button', { name: 'I understand, continue' }));
    expect(await screen.findByRole('link', { name: 'm-1' })).toBeInTheDocument();
    expect(listCalls(h)).toEqual(['GET /api/environments/prod/failed']);
    expect(screen.queryByRole('region', { name: 'Before you look at these messages' })).not.toBeInTheDocument();
  });

  it('asks about RabbitMQ in its own words', async () => {
    renderApp('/e/prod/failed', signedIn(['viewer'], { 'GET /api/environments/prod/destinations': () => json(destinations([['rabbitmq', 'q', 'getAndRequeue']])) }));
    const notice = await screen.findByRole('region', { name: 'Before you look at these messages' });
    expect(notice).toHaveTextContent('puts them back');
  });

  it('does not ask for Azure, which peeks', async () => {
    renderApp('/e/prod/failed', signedIn());
    await screen.findByRole('link', { name: 'm-1' });
    expect(screen.queryByRole('region', { name: 'Before you look at these messages' })).not.toBeInTheDocument();
  });

  it('asks once for the session: not again for the same kind, and not on the message page either', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/destinations': () => json(destinations([['aws-sns-sqs', 'billing-dlq', 'receiveAndRelease']])),
      'GET /api/environments/prod/failed': () => json(failedList([failedRow({ provider: 'aws-sns-sqs' })])),
      'GET /api/environments/prod/failed/aws-sns-sqs/billing-dlq?messageId=m-1': () => json(failedDetail({ provider: 'aws-sns-sqs' })),
    }));
    await user.click(await screen.findByRole('button', { name: 'I understand, continue' }));
    await user.click(await screen.findByRole('link', { name: 'm-1' }));
    expect(await screen.findByRole('heading', { name: 'What failed' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'I understand, continue' })).not.toBeInTheDocument();
    expect(h.calls()).toContain('GET /api/environments/prod/failed/aws-sns-sqs/billing-dlq?messageId=m-1');
  });

  it('asks again after a reload, because the acknowledgement is held in memory only', async () => {
    const user = userEvent.setup();
    const routes = signedIn(['viewer'], { 'GET /api/environments/prod/destinations': () => json(destinations([['aws-sns-sqs', 'q', 'receiveAndRelease']])) });
    const first = renderApp('/e/prod/failed', routes);
    await user.click(await screen.findByRole('button', { name: 'I understand, continue' }));
    await screen.findByRole('link', { name: 'm-1' });
    expect(Object.keys(window.localStorage)).toEqual([]);
    expect(Object.keys(window.sessionStorage)).toEqual([]);
    first.queryClient.clear();
    cleanup();
    renderApp('/e/prod/failed', routes);
    expect(await screen.findByRole('button', { name: 'I understand, continue' })).toBeInTheDocument();
  });

  it('does not look again when the window gets focus', async () => {
    const h = renderApp('/e/prod/failed', signedIn());
    await screen.findByRole('link', { name: 'm-1' });
    act(() => { focusManager.setFocused(false); focusManager.setFocused(true); });   // the window loses and regains focus
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(listCalls(h)).toHaveLength(1);
  });
});

describe('searching and paging', () => {
  it('searches only when asked, with the filters it was given', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed?provider=azure-service-bus&contract=orders.order-submitted&stage=validation': () => json(failedList([failedRow({ messageId: 'filtered' })])),
    }));
    await screen.findByRole('link', { name: 'm-1' });
    await user.selectOptions(screen.getByLabelText('Provider'), 'azure-service-bus');
    await user.type(screen.getByLabelText('Contract'), 'orders.order-submitted');
    await user.selectOptions(screen.getByLabelText('Failure stage'), 'validation');
    expect(listCalls(h)).toHaveLength(1);   // typing and choosing looked at nothing
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByRole('link', { name: 'filtered' })).toBeInTheDocument();
    expect(listCalls(h)).toHaveLength(2);
  });

  it('opens with the contract filter from the link on a contract page', async () => {
    const h = renderApp('/e/prod/failed?contract=orders.order-submitted', signedIn(['viewer'], {
      'GET /api/environments/prod/failed?contract=orders.order-submitted': () => json(failedList([failedRow({ messageId: 'for-contract' })])),
    }));
    expect(await screen.findByRole('link', { name: 'for-contract' })).toBeInTheDocument();
    expect(screen.getByLabelText('Contract')).toHaveValue('orders.order-submitted');
    expect(listCalls(h)).toEqual(['GET /api/environments/prod/failed?contract=orders.order-submitted']);
  });

  it('ignores a filter value it does not know rather than sending it', async () => {
    const h = renderApp('/e/prod/failed?stage=<script>&unknown=1', signedIn());
    await screen.findByRole('link', { name: 'm-1' });
    expect(listCalls(h)).toEqual(['GET /api/environments/prod/failed']);
  });

  it('looks a message up by id and says plainly when nothing matches', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['viewer'], { 'GET /api/environments/prod/failed?messageId=nope': () => json(failedList([])) }));
    await screen.findByRole('link', { name: 'm-1' });
    await user.type(screen.getByLabelText('Message id'), 'nope');
    await user.click(screen.getByRole('button', { name: 'Search' }));
    expect(await screen.findByText('No message with that id was found in the failure destinations of this environment.')).toBeInTheDocument();
  });

  it('loads more with the host\'s continuation and not by looking again', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed': () => json(failedList([failedRow({ messageId: 'a' })], { nextToken: 'snap.1', total: 2 })),
      'GET /api/environments/prod/failed?token=snap.1': () => json(failedList([failedRow({ messageId: 'b' })], { total: 2 })),
    }));
    await screen.findByRole('link', { name: 'a' });
    expect(screen.getByText(/Showing 1 of 2 found/)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Load more' }));
    expect(await screen.findByRole('link', { name: 'b' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'a' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Load more' })).not.toBeInTheDocument();
    expect(listCalls(h)).toEqual(['GET /api/environments/prod/failed', 'GET /api/environments/prod/failed?token=snap.1']);   // the second carries the token alone
  });

  it('continues a filtered look with the host\'s cursor alone, never the filters again', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed?contract=orders.order-submitted', signedIn(['viewer'], {
      'GET /api/environments/prod/failed?contract=orders.order-submitted': () => json(failedList([failedRow({ messageId: 'a' })], { nextToken: 'snap.1', total: 2 })),
      'GET /api/environments/prod/failed?token=snap.1': () => json(failedList([failedRow({ messageId: 'b' })], { total: 2 })),
    }));
    await screen.findByRole('link', { name: 'a' });
    await user.click(screen.getByRole('button', { name: 'Load more' }));
    expect(await screen.findByRole('link', { name: 'b' })).toBeInTheDocument();
    expect(listCalls(h)).toEqual(['GET /api/environments/prod/failed?contract=orders.order-submitted', 'GET /api/environments/prod/failed?token=snap.1']);
  });

  it('keeps the rows it has when a later page has expired, and offers to start again', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed': () => json(failedList([failedRow({ messageId: 'a' })], { nextToken: 'snap.1', total: 2 })),
      'GET /api/environments/prod/failed?token=snap.1': () => problem(400, { title: 'This list has expired. Start the search again.', code: 'snapshot-expired' }),
    }));
    await screen.findByRole('link', { name: 'a' });
    await user.click(screen.getByRole('button', { name: 'Load more' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('This list has expired. Start the search again.');
    expect(screen.getByRole('link', { name: 'a' })).toBeInTheDocument();
  });

  it('starts from the beginning when the environment is switched', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/failed?contract=orders.order-submitted', signedIn(['viewer', 'replayer'], {
      'GET /api/environments/prod/failed?contract=orders.order-submitted': () => json(failedList()),
      'GET /api/environments/staging/destinations': () => json(destinations()),
      'GET /api/environments/staging/failed': () => json(failedList([failedRow({ messageId: 'staged' })])),
    }));
    await screen.findByRole('link', { name: 'm-1' });
    await user.selectOptions(screen.getByLabelText('Environment'), 'staging');
    expect(await screen.findByRole('link', { name: 'staged' })).toBeInTheDocument();
    expect(screen.getByLabelText('Contract')).toHaveValue('');
    expect(h.calls()).toContain('GET /api/environments/staging/failed');
  });
});

describe('a list that may not be the whole story (AC 6)', () => {
  it('says it is incomplete and how many were examined', async () => {
    renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed': () => json(failedList([failedRow()], {}, {
        examined: 500, incomplete: true,
        destinations: [
          { provider: 'azure-service-bus', destination: 'a', nativeAddress: 'x', effect: 'none', examined: 200, incomplete: true, notExamined: false, errorKind: null, error: null },
          { provider: 'aws-sns-sqs', destination: 'z', nativeAddress: 'x', effect: 'receiveAndRelease', examined: 0, incomplete: true, notExamined: true, errorKind: null, error: null },
        ],
      })),
    }));
    const status = await screen.findByRole('status');
    expect(status).toHaveTextContent('This list may be incomplete: 500 messages were examined (at most 500 per look).');
    expect(status).toHaveTextContent('Azure Service Bus · a: stopped after 200');
    expect(status).toHaveTextContent('AWS SNS/SQS · z: not examined');
  });

  it('shows a destination it could not read beside the ones it could', async () => {
    renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed': () => json(failedList([failedRow()], {}, {
        incomplete: true,
        destinations: [
          { provider: 'azure-service-bus', destination: 'ok', nativeAddress: 'x', effect: 'none', examined: 1, incomplete: false, notExamined: false, errorKind: null, error: null },
          { provider: 'aws-sns-sqs', destination: 'denied', nativeAddress: 'x', effect: 'none', examined: 0, incomplete: false, notExamined: false, errorKind: 'permissionDenied', error: 'The dashboard\'s identity may not read this destination.' },
        ],
      })),
    }));
    expect(await screen.findByRole('link', { name: 'm-1' })).toBeInTheDocument();   // the others loaded
    expect(screen.getByRole('status')).toHaveTextContent('AWS SNS/SQS · denied: The dashboard\'s identity may not read this destination.');
  });

  it('names a destination that was skipped even when the host did not call the list incomplete', async () => {
    renderApp('/e/prod/failed', signedIn(['viewer'], {
      'GET /api/environments/prod/failed': () => json(failedList([failedRow()], {}, {
        incomplete: false,
        destinations: [{ provider: 'azure-service-bus', destination: 'closed', nativeAddress: 'x', effect: 'none', examined: 0, incomplete: false, notExamined: false, errorKind: 'unsupported', error: 'Transfer dead letters are not enabled.' }],
      })),
    }));
    expect(await screen.findByRole('status')).toHaveTextContent('Azure Service Bus · closed: Transfer dead letters are not enabled.');
  });

  it('does not call a complete list incomplete', async () => {
    renderApp('/e/prod/failed', signedIn());
    await screen.findByRole('link', { name: 'm-1' });
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });
});
