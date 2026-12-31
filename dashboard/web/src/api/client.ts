import type { z } from 'zod';
import { overviewSchema, sessionSchema, type Overview, type Session } from './schemas';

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
  constructor(status: number) {
    super(`The request failed (${status.toString()}).`);
    this.name = 'RequestFailedError';
    this.status = status;
  }
}

export interface ApiClient {
  getSession(): Promise<Session>;
  /** `refresh` asks the host for new figures; it may still answer with a shared one that is a few seconds old. */
  getOverview(environment: string, refresh?: boolean): Promise<Overview>;
  signOut(csrfToken: string): Promise<void>;
}

export interface ApiClientOptions {
  fetch?: typeof fetch;
  /** Called on any 401, before the error is thrown: the app drops everything it holds and goes back to sign-in. */
  onUnauthorized: () => void;
}

const CSRF_HEADER = 'X-CSRF-TOKEN';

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
    if (!response.ok) throw new RequestFailedError(response.status);
    return response;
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
    async signOut(csrfToken) {
      try {
        await send('/auth/logout', { method: 'POST', headers: { [CSRF_HEADER]: csrfToken } });
      } catch (error) {
        if (!(error instanceof UnauthorizedError)) throw error;   // already signed out is the goal
      }
    },
  };
}
