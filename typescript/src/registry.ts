import type { ContractIdentity } from "./contracts.js";
import { StartupError } from "./errors.js";

export interface RegistryContract {
  name: string;
  version: string;
  schemaType: string;
  schemaVersion: string;
  schema: object;
  hash: string;
}

/**
 * A bearer token, or a (sync or async) function returning one. A function is called before every request, so a rotated token
 * is picked up without a restart. The token is never logged or put in an error message.
 */
export type RegistryToken = string | (() => string | undefined | Promise<string | undefined>);

/** The registry has no such contract. */
export class ContractNotRegisteredError extends StartupError {
  /** Lets a refresh tell "not registered (yet)" from "could not ask". */
  readonly notFound = true;
}

/** The registry answered, but not with a usable contract. */
export class InvalidRegistryResponseError extends StartupError {
  /** Lets a refresh tell "rejected" from "could not ask". */
  readonly rejected = true;
}

/** Fetches contracts from the Contract Registry (protocol section 8). Used at startup only, never per message. */
export class RegistryClient {
  private readonly base: string;
  constructor(baseUrl: string, private readonly timeoutMs = 10_000, private readonly token?: RegistryToken) {
    this.base = baseUrl.replace(/\/+$/, "");
  }

  async get(identity: ContractIdentity): Promise<RegistryContract> {
    let res: Response;
    const token = (typeof this.token === "function" ? await this.token() : this.token)?.trim(); // a mounted secret usually ends in a newline
    // Checked here so fetch never sees (and reports) a bad value: the message must not contain the token.
    if (token && !/^[\x21-\x7e]+$/.test(token))
      throw new StartupError("The configured registry token contains whitespace or non-ASCII characters and is not a valid bearer token.");
    const headers: Record<string, string> = token ? { authorization: `Bearer ${token}` } : {};
    try {
      res = await fetch(`${this.base}/contracts/${identity.name}/${identity.version}`, { headers, signal: AbortSignal.timeout(this.timeoutMs) });
    } catch (ex) {
      throw new StartupError(`Contract registry unreachable while loading ${identity}: ${(ex as Error).message}`, true, { cause: ex });
    }
    if (res.status === 404) throw new ContractNotRegisteredError(`Contract ${identity} is not registered in the contract registry.`);
    if (res.status === 401)
      throw new StartupError(
        `Contract registry rejected the credentials for ${identity} (HTTP 401): the token is missing, expired or not valid for the registry. Pass registryToken.`,
      );
    if (res.status === 403)
      throw new StartupError(
        `Contract registry refused access to ${identity} (HTTP 403): the token needs the contracts:read scope and the contract's namespace.`,
      );
    if (res.status !== 200) throw new StartupError(`Contract registry returned ${res.status} for ${identity}.`, res.status >= 500);
    let body: RegistryContract;
    try {
      body = (await res.json()) as RegistryContract;
    } catch (ex) {
      throw new InvalidRegistryResponseError(`Contract registry returned malformed JSON for ${identity}.`, false, { cause: ex });
    }
    if (typeof body !== "object" || body === null) throw new InvalidRegistryResponseError(`Contract registry returned a malformed contract for ${identity}.`);
    if (body.schemaType !== "json-schema" || body.schemaVersion !== "2020-12")
      throw new InvalidRegistryResponseError(`Contract ${identity} uses unsupported schema ${body.schemaType}/${body.schemaVersion}.`);
    return body;
  }
}
