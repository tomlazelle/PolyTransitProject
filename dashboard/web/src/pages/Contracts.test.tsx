import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import axe from 'axe-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { catalog, changes, contractDetail, json, overview, previewed, renderApp, session, type Handler } from '../test/helpers';

const publisher = ['viewer', 'contract-publisher'];

const signedIn = (roles: string[] = ['viewer'], extra: Record<string, Handler> = {}): Record<string, Handler> => ({
  'GET /api/session': () => json(session(['prod', 'staging'], roles, ['prod'])),
  'GET /api/environments/prod/overview': () => json(overview()),
  'GET /api/environments/prod/contracts': () => json(catalog()),
  ...extra,
});

const problem = (status: number, body: Record<string, unknown>) => json({ status, ...body }, status);

afterEach(() => { vi.restoreAllMocks(); });

const posts = (h: ReturnType<typeof renderApp>) => h.fetch.mock.calls.filter(([, init]) => init?.method === 'POST');
const bodyOf = (call: Parameters<typeof fetch> | undefined): Record<string, unknown> => JSON.parse(call?.[1]?.body as string) as Record<string, unknown>;

describe('the contract list (AC 1)', () => {
  it('lists contracts with their versions and links each to its page', async () => {
    renderApp('/e/prod/contracts', signedIn());
    const link = await screen.findByRole('link', { name: 'orders.order-submitted' });
    expect(link).toHaveAttribute('href', '/e/prod/contracts/orders.order-submitted/1.10');   // the name opens the latest
    expect(screen.getByRole('link', { name: '1.9' })).toHaveAttribute('href', '/e/prod/contracts/orders.order-submitted/1.9');
    expect(screen.getByRole('link', { name: 'payments.invoice-paid' })).toBeInTheDocument();
    expect(screen.getByText('2 contracts.')).toBeInTheDocument();
  });

  it('asks the host to search by name or version, and by namespace, and shows what comes back', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/contracts', signedIn(['viewer'], {
      'GET /api/environments/prod/contracts?q=invoice': () => json({ ...catalog(), contracts: [catalog().contracts[1]], total: 1 }),
      'GET /api/environments/prod/contracts?namespace=orders': () => json({ ...catalog(), contracts: [catalog().contracts[0]], total: 1 }),
    }));
    await screen.findByRole('link', { name: 'orders.order-submitted' });

    await user.type(screen.getByRole('searchbox', { name: 'Name or version' }), 'invoice');
    expect(await screen.findByText('1 contract.')).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: 'orders.order-submitted' })).not.toBeInTheDocument();
    expect(h.calls()).toContain('GET /api/environments/prod/contracts?q=invoice');
    expect(h.calls().filter((c) => c.includes('q='))).toHaveLength(1);   // once for the word, not once per key

    await user.clear(screen.getByRole('searchbox', { name: 'Name or version' }));
    await user.selectOptions(screen.getByRole('combobox', { name: 'Namespace' }), 'orders');
    await waitFor(() => { expect(h.calls()).toContain('GET /api/environments/prod/contracts?namespace=orders'); });
    expect(await screen.findByText('1 contract.')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'orders.order-submitted' })).toBeInTheDocument();
  });

  it('says so when nothing matches', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts', signedIn(['viewer'], { 'GET /api/environments/prod/contracts?q=zzz': () => json({ ...catalog(), contracts: [], total: 0 }) }));
    await screen.findByRole('link', { name: 'orders.order-submitted' });
    await user.type(screen.getByRole('searchbox', { name: 'Name or version' }), 'zzz');
    expect(await screen.findByText('No contract matches.')).toBeInTheDocument();
  });

  it('starts the search afresh in another environment instead of carrying the old filters over', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/contracts', {
      ...signedIn(['viewer']),
      'GET /api/session': () => json(session(['prod', 'staging'], ['viewer'], ['prod', 'staging'])),
      'GET /api/environments/prod/contracts?namespace=orders': () => json({ ...catalog(), contracts: [catalog().contracts[0]], total: 1 }),
      'GET /api/environments/staging/contracts': () => json({ ...catalog(), contracts: [catalog().contracts[1]], namespaces: ['payments'], total: 1 }),
    });
    await screen.findByRole('link', { name: 'orders.order-submitted' });
    await user.selectOptions(screen.getByRole('combobox', { name: 'Namespace' }), 'orders');
    await waitFor(() => { expect(h.calls()).toContain('GET /api/environments/prod/contracts?namespace=orders'); });

    await user.selectOptions(screen.getByRole('combobox', { name: 'Environment' }), 'staging');
    expect(await screen.findByRole('link', { name: 'payments.invoice-paid' })).toBeInTheDocument();
    expect(screen.getByRole('combobox', { name: 'Namespace' })).toHaveValue('');
    expect(h.calls()).not.toContain('GET /api/environments/staging/contracts?namespace=orders');
  });

  it('says there is no registry for an environment that has none, and does not ask', async () => {
    const h = renderApp('/e/staging/contracts', signedIn(['viewer', 'contract-publisher']));
    expect(await screen.findByText(/No contract registry is configured/)).toBeInTheDocument();
    expect(h.calls().some((c) => c.includes('/contracts'))).toBe(false);
    expect(screen.queryByRole('link', { name: 'Publish a new version' })).not.toBeInTheDocument();
  });

  it('shows an error and none of the earlier list when the registry cannot be reached (AC 8)', async () => {
    const user = userEvent.setup();
    let down = false;
    const h = renderApp('/e/prod/contracts', signedIn(['viewer'], {
      'GET /api/environments/prod/contracts': () => (down ? problem(502, { title: 'The contract registry could not be reached.', code: 'registry-unavailable' }) : json(catalog())),
    }));
    await screen.findByRole('link', { name: 'orders.order-submitted' });

    down = true;
    await h.queryClient.invalidateQueries({ queryKey: ['contracts'] });
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('The contract registry could not be reached.');
    expect(screen.queryByRole('link', { name: 'orders.order-submitted' })).not.toBeInTheDocument();   // not shown again as if current

    down = false;
    await user.click(within(alert).getByRole('button', { name: 'Try again' }));
    expect(await screen.findByRole('link', { name: 'orders.order-submitted' })).toBeInTheDocument();
  });

  it('shows nothing from an answer it does not understand', async () => {
    renderApp('/e/prod/contracts', signedIn(['viewer'], { 'GET /api/environments/prod/contracts': () => json({ contracts: [{ name: 'Bad Name' }] }) }));
    expect(await screen.findByRole('alert')).toHaveTextContent('does not understand');
    expect(screen.queryByText('Bad Name')).not.toBeInTheDocument();
  });
});

describe('a contract version (AC 2, 7)', () => {
  const detailRoutes = (schema?: unknown): Record<string, Handler> => ({
    'GET /api/environments/prod/contracts/orders.order-submitted/1.9': () => json(contractDetail('orders.order-submitted', '1.9', schema)),
    'GET /api/environments/prod/contracts/orders.order-submitted/changes': () => json(changes()),
  });

  it('shows the schema, an example, the metadata, the compatibility with the version before and the other versions', async () => {
    renderApp('/e/prod/contracts/orders.order-submitted/1.9', signedIn(['viewer'], detailRoutes()));
    expect(await screen.findByRole('heading', { name: /orders\.order-submitted\s+version 1\.9/ })).toBeInTheDocument();
    expect(await screen.findByLabelText('Schema of orders.order-submitted 1.9')).toHaveTextContent('"orderId"');
    expect(screen.getByLabelText('Example of orders.order-submitted 1.9')).toHaveTextContent('"orderId": "text"');
    expect(screen.getByText('json-schema')).toBeInTheDocument();
    expect(screen.getByText(/0{63}2/)).toBeInTheDocument();   // the hash
    const compat = await screen.findByRole('region', { name: 'Compatibility of version 1.9' });
    expect(compat).toHaveTextContent('Compatible with version 1.0');
    expect(screen.getByText('Properties added: note')).toBeInTheDocument();
    const versions = screen.getByRole('region', { name: 'Versions' });
    expect(within(versions).getByText('1.9')).toHaveAttribute('aria-current', 'page');
    expect(within(versions).getByRole('link', { name: '1.10' })).toHaveAttribute('href', '/e/prod/contracts/orders.order-submitted/1.10');
    expect(screen.getByRole('link', { name: 'Failed messages for orders.order-submitted' })).toHaveAttribute('href', '/e/prod/failed?contract=orders.order-submitted');
    expect(screen.getByText(/reports no publisher or publication date/)).toBeInTheDocument();   // not invented
  });

  it('says when it is the first version', async () => {
    renderApp('/e/prod/contracts/orders.order-submitted/1.0', signedIn(['viewer'], {
      'GET /api/environments/prod/contracts/orders.order-submitted/1.0': () => json(contractDetail('orders.order-submitted', '1.0')),
      'GET /api/environments/prod/contracts/orders.order-submitted/changes': () => json(changes()),
    }));
    expect(await screen.findByText(/first version, so there is nothing before it to compare with/)).toBeInTheDocument();
  });

  it('shows an incompatible result in words, with every finding', async () => {
    const bad = changes();
    const finding = { direction: 'backward', path: '/properties/note', code: 'type-narrowed', verdict: 'incompatible', message: 'the previous version accepts any type, but the candidate only accepts string.' };
    bad.versions = bad.versions.map((v) => (v.version === '1.9' ? { ...v, compatibility: { mode: 'full', against: '1.0', verdict: 'incompatible', findings: [finding] } } : v)) as typeof bad.versions;
    renderApp('/e/prod/contracts/orders.order-submitted/1.9', signedIn(['viewer'], { ...detailRoutes(), 'GET /api/environments/prod/contracts/orders.order-submitted/changes': () => json(bad) }));
    const compat = await screen.findByRole('region', { name: 'Compatibility of version 1.9' });
    expect(compat).toHaveTextContent('Incompatible with version 1.0');
    expect(compat).toHaveTextContent('/properties/note');
    expect(compat).toHaveTextContent('only accepts string');
  });

  it('shows a schema containing HTML or script text as inert text (AC 7)', async () => {
    const hostile = { type: 'object', description: '<img src=x onerror="alert(1)"><script>alert(2)</script>', properties: { '<b>x</b>': { type: 'string' } } };
    renderApp('/e/prod/contracts/orders.order-submitted/1.9', signedIn(['viewer'], detailRoutes(hostile)));
    const schema = await screen.findByLabelText('Schema of orders.order-submitted 1.9');
    expect(schema.textContent).toContain('<img src=x onerror=\\"alert(1)\\"><script>alert(2)</script>');
    expect(document.querySelector('img')).toBeNull();
    expect(document.querySelector('script')).toBeNull();
    expect(document.querySelector('b')).toBeNull();
    expect(schema.children).toHaveLength(0);   // text only: no element was made from it
  });

  it('shows the contract when only the example is missing', async () => {
    renderApp('/e/prod/contracts/orders.order-submitted/1.9', signedIn(['viewer'], {
      ...detailRoutes(), 'GET /api/environments/prod/contracts/orders.order-submitted/1.9': () => json({ ...contractDetail(), example: null, exampleAvailable: false }),
    }));
    expect(await screen.findByLabelText('Schema of orders.order-submitted 1.9')).toBeInTheDocument();
    expect(screen.getByText(/could not build an example/)).toBeInTheDocument();
  });

  it('shows an error and no schema when the registry is down, and a not-found for a version that does not exist', async () => {
    renderApp('/e/prod/contracts/orders.order-submitted/1.9', signedIn(['viewer'], {
      'GET /api/environments/prod/contracts/orders.order-submitted/1.9': () => problem(502, { title: 'The contract registry could not be reached.' }),
      'GET /api/environments/prod/contracts/orders.order-submitted/changes': () => problem(502, { title: 'The contract registry could not be reached.' }),
    }));
    expect((await screen.findAllByRole('alert'))[0]).toHaveTextContent('The contract registry could not be reached.');
    expect(screen.queryByLabelText('Schema of orders.order-submitted 1.9')).not.toBeInTheDocument();
  });

  it('stops showing a version once a refresh of it fails, instead of showing it beside the error (AC 8)', async () => {
    let down = false;
    const h = renderApp('/e/prod/contracts/orders.order-submitted/1.9', signedIn(['viewer'], {
      'GET /api/environments/prod/contracts/orders.order-submitted/1.9': () => (down ? problem(502, { title: 'The contract registry could not be reached.' }) : json(contractDetail())),
      'GET /api/environments/prod/contracts/orders.order-submitted/changes': () => json(changes()),
    }));
    await screen.findByLabelText('Schema of orders.order-submitted 1.9');

    down = true;
    await h.queryClient.invalidateQueries({ queryKey: ['contract'] });
    expect((await screen.findAllByRole('alert'))[0]).toHaveTextContent('The contract registry could not be reached.');
    expect(screen.queryByLabelText('Schema of orders.order-submitted 1.9')).not.toBeInTheDocument();
    expect(screen.queryByLabelText('Example of orders.order-submitted 1.9')).not.toBeInTheDocument();
  });

  it('says a version that does not exist was not found', async () => {
    renderApp('/e/prod/contracts/orders.order-submitted/7.0', signedIn(['viewer'], {
      'GET /api/environments/prod/contracts/orders.order-submitted/7.0': () => new Response(null, { status: 404 }),
      'GET /api/environments/prod/contracts/orders.order-submitted/changes': () => json(changes()),
    }));
    expect(await screen.findByText('This version was not found.')).toBeInTheDocument();
  });
});

describe('publishing (AC 3 to 6)', () => {
  const schemaText = '{"type":"object","required":["orderId"],"properties":{"orderId":{"type":"string"}}}';
  const parsedSchema: unknown = JSON.parse(schemaText);

  async function fill(user: ReturnType<typeof userEvent.setup>, name = 'orders.order-submitted', version = '1.11', schema = schemaText) {
    await user.type(await screen.findByLabelText('Contract name'), name);
    await user.type(screen.getByLabelText('New version'), version);
    await user.click(screen.getByLabelText(/Schema \(JSON Schema/));
    await user.paste(schema);
  }

  it('offers the control only to a contract publisher, and a direct visit by anyone else does nothing (AC 3)', async () => {
    const viewer = renderApp('/e/prod/contracts', signedIn(['viewer']));
    await screen.findByRole('link', { name: 'orders.order-submitted' });
    expect(screen.queryByRole('link', { name: 'Publish a new version' })).not.toBeInTheDocument();
    viewer.queryClient.clear();
  });

  it('shows a viewer who opens the publish address a plain refusal and sends nothing', async () => {
    const h = renderApp('/e/prod/contracts/publish', signedIn(['viewer']));
    expect(await screen.findByText(/needs the contract-publisher role/)).toBeInTheDocument();
    expect(screen.queryByLabelText('Schema (JSON Schema, as JSON)')).not.toBeInTheDocument();
    expect(posts(h)).toHaveLength(0);
  });

  it('offers the control to a publisher', async () => {
    renderApp('/e/prod/contracts', signedIn(publisher));
    expect(await screen.findByRole('link', { name: 'Publish a new version' })).toHaveAttribute('href', '/e/prod/contracts/publish');
  });

  it('checks first, then publishes only on an explicit confirmation, with the hash that was checked (AC 5)', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/contracts/publish', signedIn(publisher, {
      'POST /api/environments/prod/contracts/preview': () => json(previewed()),
      'POST /api/environments/prod/contracts': () => json({ name: 'orders.order-submitted', version: '1.11', hash: previewed().hash, created: true }, 201),
    }));
    await fill(user);
    expect(screen.queryByRole('button', { name: /Confirm and publish/ })).not.toBeInTheDocument();   // nothing to confirm before a check

    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    const result = await screen.findByRole('region', { name: 'Result of the check' });
    expect(result).toHaveTextContent("passed the registry's checks");
    expect(within(result).getByRole('region', { name: 'Compatibility result' })).toHaveTextContent('Compatible with version 1.10');
    expect(posts(h)).toHaveLength(1);   // the check wrote nothing
    const check = posts(h)[0];
    expect(check?.[0]).toBe('/api/environments/prod/contracts/preview');
    expect(new Headers(check?.[1]?.headers).get('X-CSRF-TOKEN')).toBe('csrf-token-1');
    expect(bodyOf(check)).toEqual({ name: 'orders.order-submitted', version: '1.11', schema: parsedSchema });

    await user.click(screen.getByRole('button', { name: 'Confirm and publish 1.11' }));
    expect(await screen.findByRole('status')).toHaveTextContent('Published orders.order-submitted 1.11.');
    expect(posts(h)).toHaveLength(2);
    const publish = posts(h)[1];
    expect(publish?.[0]).toBe('/api/environments/prod/contracts');
    expect(bodyOf(publish)).toEqual({ name: 'orders.order-submitted', version: '1.11', schema: parsedSchema, expectedHash: previewed().hash });
    expect(screen.getByRole('link', { name: 'Open it' })).toHaveAttribute('href', '/e/prod/contracts/orders.order-submitted/1.11');
    expect(screen.queryByRole('button', { name: /Confirm and publish/ })).not.toBeInTheDocument();   // one click, one version
  });

  it('drops an earlier "passed" when the same form is checked again and the check now fails', async () => {
    const user = userEvent.setup();
    let calls = 0;
    renderApp('/e/prod/contracts/publish', signedIn(publisher, {
      'POST /api/environments/prod/contracts/preview': () => (++calls === 1 ? json(previewed()) : problem(502, { title: 'The contract registry could not be reached.', code: 'registry-unavailable' })),
    }));
    await fill(user);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    await screen.findByRole('button', { name: 'Confirm and publish 1.11' });

    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('could not be reached');
    expect(screen.queryByRole('button', { name: /Confirm and publish/ })).not.toBeInTheDocument();
    expect(screen.queryByText(/passed the registry/)).not.toBeInTheDocument();
  });

  it('discards the check when anything is changed, so what is confirmed is what was checked', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts/publish', signedIn(publisher, { 'POST /api/environments/prod/contracts/preview': () => json(previewed()) }));
    await fill(user);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    expect(await screen.findByRole('button', { name: 'Confirm and publish 1.11' })).toBeInTheDocument();

    await user.type(screen.getByLabelText('New version'), '0');
    expect(screen.queryByRole('button', { name: /Confirm and publish/ })).not.toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Result of the check' })).not.toBeInTheDocument();
  });

  it('shows an incompatibility with its findings and offers no way to publish (AC 4)', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/contracts/publish', signedIn(publisher, {
      'POST /api/environments/prod/contracts/preview': () => problem(409, {
        title: 'This schema is not compatible with the published versions, so nothing was published.', code: 'incompatible-contract',
        errors: ['orders.order-submitted:1.11 is not compatible with orders.order-submitted:1.10.'],
        compatibility: { mode: 'backward', against: '1.10', verdict: 'incompatible', findings: [{ direction: 'backward', path: '/required', code: 'required-added', verdict: 'incompatible', message: 'the candidate requires currency.' }] },
      }),
    }));
    await fill(user);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('not compatible with the published versions, so nothing was published');
    expect(alert).toHaveTextContent('the candidate requires currency.');
    expect(alert).toHaveTextContent('Incompatible with version 1.10');
    expect(screen.queryByRole('button', { name: /Confirm and publish/ })).not.toBeInTheDocument();
    expect(posts(h)).toHaveLength(1);   // only the check: nothing was written
  });

  it('shows the refusal of a version number that exists and offers no way to publish (AC 6)', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts/publish', signedIn(publisher, {
      'POST /api/environments/prod/contracts/preview': () => problem(409, { title: 'This version already exists with different content. Published versions never change: publish a new version.', code: 'version-exists', errors: ['Contract orders.order-submitted:1.9 already exists with different content.'] }),
    }));
    await fill(user, 'orders.order-submitted', '1.9');
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Published versions never change');
    expect(screen.queryByRole('button', { name: /Confirm and publish/ })).not.toBeInTheDocument();
  });

  it('shows the refusal if the registry refuses at the moment of confirming, and no success', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts/publish', signedIn(publisher, {
      'POST /api/environments/prod/contracts/preview': () => json(previewed()),
      'POST /api/environments/prod/contracts': () => problem(409, { title: 'The schema is not the one that was previewed. Preview it again.', code: 'preview-changed' }),
    }));
    await fill(user);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    await user.click(await screen.findByRole('button', { name: 'Confirm and publish 1.11' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Preview it again.');
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });

  it('says plainly when the outcome is not known and not to assume either way', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts/publish', signedIn(publisher, {
      'POST /api/environments/prod/contracts/preview': () => json(previewed()),
      'POST /api/environments/prod/contracts': () => problem(502, { title: 'The registry did not answer, so it is not known whether the contract was published. Check the catalog before trying again.', code: 'registry-outcome-unknown' }),
    }));
    await fill(user);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    await user.click(await screen.findByRole('button', { name: 'Confirm and publish 1.11' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('not known whether the contract was published');
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });

  it('says there is nothing to publish when the same content is already there', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts/publish', signedIn(publisher, { 'POST /api/environments/prod/contracts/preview': () => json(previewed('alreadyRegistered')) }));
    await fill(user);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    expect(await screen.findByText(/already published with exactly this content/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Confirm and publish/ })).not.toBeInTheDocument();
  });

  it('shows the registry\'s reasons for an invalid schema as text', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts/publish', signedIn(publisher, {
      'POST /api/environments/prod/contracts/preview': () => problem(422, { title: 'The registry refused this contract.', code: 'invalid-contract', errors: ['schema: <script>alert(1)</script> is not a type'] }),
    }));
    await fill(user, 'orders.bad', '1.0', '{"type":"object"}');
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('<script>alert(1)</script> is not a type');
    expect(document.querySelector('script')).toBeNull();
  });

  it.each([
    ['a name that is not a contract name', 'Orders', '1.0', '{"type":"object"}', /name must be lowercase/],
    ['a version that is not a dotted number', 'orders.x', 'one', '{"type":"object"}', /dotted number/],
    ['a schema that is not JSON', 'orders.x', '1.0', '{not json', /not valid JSON/],
    ['a schema that is not an object', 'orders.x', '1.0', '[1,2]', /must be a JSON object/],
  ])('refuses %s before anything is sent, without repeating what was typed', async (_label, name, version, schema, message) => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/contracts/publish', signedIn(publisher));
    await fill(user, name, version, schema);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(message);
    expect(screen.getByRole('alert')).not.toHaveTextContent('{not json');
    expect(posts(h)).toHaveLength(0);
  });

  it('refuses a schema that is too large with a clear message and sends nothing', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/contracts/publish', signedIn(publisher));
    await user.type(await screen.findByLabelText('Contract name'), 'orders.big');
    await user.type(screen.getByLabelText('New version'), '1.0');
    await user.click(screen.getByLabelText(/Schema \(JSON Schema/));
    await user.paste(`{"description":"${'x'.repeat(60_100)}"}`);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('larger than the dashboard accepts');
    expect(posts(h)).toHaveLength(0);
  });

  it('shows the host\'s 413 as the same clear message', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts/publish', signedIn(publisher, { 'POST /api/environments/prod/contracts/preview': () => problem(413, { title: 'Request body too large.' }) }));
    await fill(user);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('larger than the dashboard accepts in one request');
  });

  it('loads a schema from a file, and refuses a file that is too large', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts/publish', signedIn(publisher));
    const file = await screen.findByLabelText('Or load the schema from a file');
    await user.upload(file, new File([schemaText], 'schema.json', { type: 'application/json' }));
    await waitFor(() => { expect(screen.getByLabelText(/Schema \(JSON Schema/)).toHaveValue(schemaText); });

    await user.upload(file, new File(['x'.repeat(60_100)], 'big.json', { type: 'application/json' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('larger than the dashboard accepts');
    expect(screen.getByLabelText(/Schema \(JSON Schema/)).toHaveValue(schemaText);   // the refused file changed nothing
  });

  it('returns to sign-in and shows nothing when the session ends while publishing', async () => {
    const user = userEvent.setup();
    const h = renderApp('/e/prod/contracts/publish', signedIn(publisher, { 'POST /api/environments/prod/contracts/preview': () => new Response(null, { status: 401 }) }));
    await fill(user);
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    await waitFor(() => { expect(h.goToSignIn).toHaveBeenCalledWith('/e/prod/contracts/publish'); });
    expect(screen.queryByLabelText('Contract name')).not.toBeInTheDocument();
  });
});

describe('accessibility', () => {
  const run = async () => (await axe.run(document.body, { rules: { 'color-contrast': { enabled: false } } })).violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.html).join(' | ')}`);

  it('has no axe violations on the list, a version and the publish page', async () => {
    renderApp('/e/prod/contracts', signedIn(publisher));
    await screen.findByRole('link', { name: 'orders.order-submitted' });
    expect(await run()).toEqual([]);
  });

  it('has no axe violations on a version page', async () => {
    renderApp('/e/prod/contracts/orders.order-submitted/1.9', signedIn(['viewer'], {
      'GET /api/environments/prod/contracts/orders.order-submitted/1.9': () => json(contractDetail()),
      'GET /api/environments/prod/contracts/orders.order-submitted/changes': () => json(changes()),
    }));
    await screen.findByLabelText('Schema of orders.order-submitted 1.9');
    await screen.findByRole('region', { name: 'Compatibility of version 1.9' });
    expect(await run()).toEqual([]);
  });

  it('has no axe violations on the publish page after a check', async () => {
    const user = userEvent.setup();
    renderApp('/e/prod/contracts/publish', signedIn(publisher, { 'POST /api/environments/prod/contracts/preview': () => json(previewed()) }));
    await user.type(await screen.findByLabelText('Contract name'), 'orders.order-submitted');
    await user.type(screen.getByLabelText('New version'), '1.11');
    await user.click(screen.getByLabelText(/Schema \(JSON Schema/));
    await user.paste('{"type":"object"}');
    await user.click(screen.getByRole('button', { name: 'Check with the registry' }));
    await screen.findByRole('button', { name: 'Confirm and publish 1.11' });
    expect(await run()).toEqual([]);
  });
});
