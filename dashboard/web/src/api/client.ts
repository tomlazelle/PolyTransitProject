import type { z } from 'zod';
import {
  catalogSchema, changesSchema, contractDetailSchema, destinationsSchema, failedDetailSchema, failedListSchema, metricsSchema, overviewSchema, previewSchema, problemSchema, publishedSchema, replayPreviewSchema, repairCheckSchema, repairResultSchema, replayRunSchema, replayStartedSchema, revealedSchema, sessionSchema,
  type Catalog, type Changes, type ContractDetail, type Destinations, type FailedDetail, type FailedList, type Metrics, type Overview, type Preview, type Problem, type Published, type RepairCheck, type RepairResult, type ReplayPreview, type ReplayRun, type Revealed, type Session,
} from './schemas';

/** The session is gone or was never there (401). The UI returns to sign-in and shows no data. */
export class UnauthorizedError extends Error {
  constructor() {
    super('Signed out.');
    this.name = 'UnauthorizedError';
  }
}

/** The environment is unknown or not visible to this user (the API answers both the same way). */
export class NotFoundError extends Error {
  constructor() {
    super('Not found.');
    this.name = 'NotFoundError';
  }
}

/** The answer did not have the expected shape. The message never includes the answer. */
export class UnexpectedResponseError extends Error {
  constructor() {
    super('The answer did not have the expected shape.');
    this.name = 'UnexpectedResponseError';
  }
}

export class RequestFailedError extends Error {
  readonly status: number;
  /** What the host said about the refusal, when it said it in the expected form. */
  readonly problem: Problem | null;
  constructor(status: number, problem: Problem | null = null) {
    super(`The request failed (${status.toString()}).`);
    this.name = 'RequestFailedError';
    this.status = status;
    this.problem = problem;
  }
}

/** A candidate contract: what is previewed and, with the hash the preview returned, published. */
export interface ContractCandidate {
  name: string;
  version: string;
  schema: unknown;
}

export interface CatalogSearch {
  q?: string;
  namespace?: string;
}

/** What narrows the failed-message list. Each is optional; `token` continues a list the host already took (the other fields are then ignored). */
export interface FailedSearch {
  provider?: string;
  destination?: string;
  application?: string;
  contract?: string;
  stage?: string;
  messageId?: string;
  token?: string;
}

export interface ApiClient {
  getSession(): Promise<Session>;
  /** `refresh` asks the host for new figures; it may still answer with a shared one that is a few seconds old. */
  getOverview(environment: string, refresh?: boolean): Promise<Overview>;
  /** Queue depth and rates from the environment's optional monitoring sources. Advisory: never combined with the failed-message counts. */
  getMetrics(environment: string, refresh?: boolean): Promise<Metrics>;
  signOut(csrfToken: string): Promise<void>;
  getContracts(environment: string, search?: CatalogSearch): Promise<Catalog>;
  getContract(environment: string, name: string, version: string): Promise<ContractDetail>;
  getChanges(environment: string, name: string): Promise<Changes>;
  /** The configured destinations and what looking at each one does. No broker is asked. */
  getDestinations(environment: string): Promise<Destinations>;
  /** Looks at the failure destinations (this touches messages on SQS and RabbitMQ). A page carries no payloads. */
  getFailed(environment: string, search?: FailedSearch): Promise<FailedList>;
  getFailedMessage(environment: string, provider: string, destination: string, messageId: string): Promise<FailedDetail>;
  /** One message's payload, with sensitive values replaced. The host records it; only a payload-reader may. */
  revealPayload(environment: string, provider: string, destination: string, messageId: string, csrfToken: string): Promise<Revealed>;
  /** Checks an edited payload against a contract version and says what changed and where it would go. Nothing is sent. The host records it like a reveal; needs repairer and payload-reader. */
  checkRepair(environment: string, provider: string, destination: string, request: RepairRequest, csrfToken: string): Promise<RepairCheck>;
  /** Sends the repaired payload as a new message. `idempotencyKey` makes a repeated submission send once. */
  sendRepair(environment: string, provider: string, destination: string, request: RepairRequest, csrfToken: string): Promise<RepairResult>;
  /** What a replay of these messages would do, with nothing sent or settled. The host records it; only a replayer may. */
  previewReplay(environment: string, provider: string, destination: string, messageIds: string[], csrfToken: string): Promise<ReplayPreview>;
  /** Starts a replay in the background and returns its id; `acknowledgeValidation` says the operator read the warning about validation failures. */
  startReplay(environment: string, provider: string, destination: string, messageIds: string[], acknowledgeValidation: boolean, csrfToken: string): Promise<{ runId: string }>;
  getReplayRun(environment: string, runId: string): Promise<ReplayRun>;
  /** Stops a running replay between messages. */
  cancelReplay(environment: string, runId: string, csrfToken: string): Promise<ReplayRun>;
  /** Everything the registry would check, with nothing stored. */
  previewContract(environment: string, candidate: ContractCandidate, csrfToken: string): Promise<Preview>;
  /** Publishes what was previewed: `expectedHash` is the hash the preview returned. */
  publishContract(environment: string, candidate: ContractCandidate, expectedHash: string, csrfToken: string): Promise<Published>;
}

/** What is submitted for a repair: the message, the contract version to check against (no default), the edited payload as the JSON text the operator wrote (sent as it is: a number is never re-written by the browser) and, to send, a key that makes a repeat send once. */
export interface RepairRequest {
  originalMessageId: string;
  contractVersion: string;
  payload: string;
  idempotencyKey?: string;
}

export interface ApiClientOptions {
  fetch?: typeof fetch;
  /** Called on any 401, before the error is thrown: the app drops everything it holds and goes back to sign-in. */
  onUnauthorized: () => void;
}

const CSRF_HEADER = 'X-CSRF-TOKEN';

const contractsPath = (environment: string): string => `/api/environments/${encodeURIComponent(environment)}/contracts`;

const failedPath = (environment: string): string => `/api/environments/${encodeURIComponent(environment)}/failed`;

/** The message id is in the query: an id may hold a slash, which a path segment cannot carry safely. */
const messagePath = (environment: string, provider: string, destination: string, messageId: string, action = ''): string =>
  `${failedPath(environment)}/${encodeURIComponent(provider)}/${encodeURIComponent(destination)}${action}?messageId=${encodeURIComponent(messageId)}`;

const replayPath = (environment: string, provider: string, destination: string): string =>
  `${failedPath(environment)}/${encodeURIComponent(provider)}/${encodeURIComponent(destination)}/replay`;

const repairPath = (environment: string, provider: string, destination: string): string =>
  `${failedPath(environment)}/${encodeURIComponent(provider)}/${encodeURIComponent(destination)}/repair`;

const runPath = (environment: string, runId: string): string => `/api/environments/${encodeURIComponent(environment)}/replay-runs/${encodeURIComponent(runId)}`;

/**
 * The edited payload goes into the request as the text it was written as. Parsing it and writing it again would change numbers (a large integer loses digits, `10.10` becomes `10.1`) in a message the operator
 * never touched there. The text must be valid JSON: anything else is refused here, so it cannot add members to the request.
 */
const repairPost = (request: RepairRequest, csrfToken: string): RequestInit => {
  JSON.parse(request.payload);
  const { payload, ...rest } = request;
  const head = JSON.stringify(rest);
  return {
    method: 'POST',
    headers: { [CSRF_HEADER]: csrfToken, 'Content-Type': 'application/json' },
    body: `${head.slice(0, -1)},"payload":${payload}}`,
  };
};

const jsonPost = (body: unknown, csrfToken: string): RequestInit => ({
  method: 'POST',
  headers: { [CSRF_HEADER]: csrfToken, 'Content-Type': 'application/json' },
  body: JSON.stringify(body),
});

export function createApiClient({ fetch: fetchImpl = (input, init) => fetch(input, init), onUnauthorized }: ApiClientOptions): ApiClient {
  async function send(path: string, init: RequestInit = {}): Promise<Response> {
    let response: Response;
    try {
      // 'manual': a redirect to an identity provider can never be followed by a script. It is read as "signed out".
      const headers = new Headers(init.headers);
      headers.set('Accept', 'application/json');
      response = await fetchImpl(path, { ...init, credentials: 'same-origin', redirect: 'manual', headers });
    } catch {
      throw new RequestFailedError(0);
    }
    if (response.status === 401 || response.type === 'opaqueredirect') {
      onUnauthorized();
      throw new UnauthorizedError();
    }
    if (response.status === 404) throw new NotFoundError();
    if (!response.ok) throw new RequestFailedError(response.status, await readProblem(response));
    return response;
  }

  async function readProblem(response: Response): Promise<Problem | null> {
    try {
      const parsed = problemSchema.safeParse(await response.json());
      return parsed.success ? parsed.data : null;
    } catch {
      return null;
    }
  }

  async function readJson<S extends z.ZodType>(response: Response, schema: S): Promise<z.output<S>> {
    let body: unknown;
    try {
      body = await response.json();
    } catch {
      throw new UnexpectedResponseError();
    }
    const parsed = schema.safeParse(body);
    if (!parsed.success) throw new UnexpectedResponseError();
    return parsed.data;
  }

  return {
    async getSession() {
      return readJson(await send('/api/session'), sessionSchema);
    },
    async getOverview(environment, refresh = false) {
      const query = refresh ? '?refresh=true' : '';
      return readJson(await send(`/api/environments/${encodeURIComponent(environment)}/overview${query}`), overviewSchema);
    },
    async getMetrics(environment, refresh = false) {
      return readJson(await send(`/api/environments/${encodeURIComponent(environment)}/metrics${refresh ? '?refresh=true' : ''}`), metricsSchema);
    },
    async getContracts(environment, search = {}) {
      const query = new URLSearchParams();
      if (search.q) query.set('q', search.q);
      if (search.namespace) query.set('namespace', search.namespace);
      const suffix = query.size > 0 ? `?${query.toString()}` : '';
      return readJson(await send(`${contractsPath(environment)}${suffix}`), catalogSchema);
    },
    async getContract(environment, name, version) {
      return readJson(await send(`${contractsPath(environment)}/${encodeURIComponent(name)}/${encodeURIComponent(version)}`), contractDetailSchema);
    },
    async getChanges(environment, name) {
      return readJson(await send(`${contractsPath(environment)}/${encodeURIComponent(name)}/changes`), changesSchema);
    },
    async previewContract(environment, candidate, csrfToken) {
      return readJson(await send(`${contractsPath(environment)}/preview`, jsonPost(candidate, csrfToken)), previewSchema);
    },
    async publishContract(environment, candidate, expectedHash, csrfToken) {
      return readJson(await send(contractsPath(environment), jsonPost({ ...candidate, expectedHash }, csrfToken)), publishedSchema);
    },
    async getDestinations(environment) {
      return readJson(await send(`/api/environments/${encodeURIComponent(environment)}/destinations`), destinationsSchema);
    },
    async getFailed(environment, search = {}) {
      const query = new URLSearchParams();
      for (const key of ['provider', 'destination', 'application', 'contract', 'stage', 'messageId', 'token'] as const) {
        const value = search[key];
        if (value) query.set(key, value);
      }
      const suffix = query.size > 0 ? `?${query.toString()}` : '';
      return readJson(await send(`${failedPath(environment)}${suffix}`), failedListSchema);
    },
    async getFailedMessage(environment, provider, destination, messageId) {
      return readJson(await send(messagePath(environment, provider, destination, messageId)), failedDetailSchema);
    },
    async revealPayload(environment, provider, destination, messageId, csrfToken) {
      return readJson(await send(messagePath(environment, provider, destination, messageId, '/reveal'), { method: 'POST', headers: { [CSRF_HEADER]: csrfToken } }), revealedSchema);
    },
    async checkRepair(environment, provider, destination, request, csrfToken) {
      return readJson(await send(`${repairPath(environment, provider, destination)}/check`, repairPost(request, csrfToken)), repairCheckSchema);
    },
    async sendRepair(environment, provider, destination, request, csrfToken) {
      return readJson(await send(repairPath(environment, provider, destination), repairPost(request, csrfToken)), repairResultSchema);
    },
    async previewReplay(environment, provider, destination, messageIds, csrfToken) {
      return readJson(await send(`${replayPath(environment, provider, destination)}/preview`, jsonPost({ messageIds }, csrfToken)), replayPreviewSchema);
    },
    async startReplay(environment, provider, destination, messageIds, acknowledgeValidation, csrfToken) {
      return readJson(await send(replayPath(environment, provider, destination), jsonPost({ messageIds, acknowledgeValidation }, csrfToken)), replayStartedSchema);
    },
    async getReplayRun(environment, runId) {
      return readJson(await send(runPath(environment, runId)), replayRunSchema);
    },
    async cancelReplay(environment, runId, csrfToken) {
      return readJson(await send(`${runPath(environment, runId)}/cancel`, { method: 'POST', headers: { [CSRF_HEADER]: csrfToken } }), replayRunSchema);
    },
    async signOut(csrfToken) {
      try {
        await send('/auth/logout', { method: 'POST', headers: { [CSRF_HEADER]: csrfToken } });
      } catch (error) {
        if (!(error instanceof UnauthorizedError)) throw error;   // already signed out is the goal
      }
    },
  };
}
