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

/** Fetches contracts from the Contract Registry (protocol section 8). Used at startup only, never per message. */
export class RegistryClient {
  private readonly base: string;
  constructor(baseUrl: string, private readonly timeoutMs = 10_000) {
    this.base = baseUrl.replace(/\/+$/, "");
  }

  async get(identity: ContractIdentity): Promise<RegistryContract> {
    let res: Response;
    try {
      res = await fetch(`${this.base}/contracts/${identity.name}/${identity.version}`, { signal: AbortSignal.timeout(this.timeoutMs) });
    } catch (ex) {
      throw new StartupError(`Contract registry unreachable while loading ${identity}: ${(ex as Error).message}`, true, { cause: ex });
    }
    if (res.status === 404) throw new StartupError(`Contract ${identity} is not registered in the contract registry.`);
    if (res.status !== 200) throw new StartupError(`Contract registry returned ${res.status} for ${identity}.`, res.status >= 500);
    const body = (await res.json()) as RegistryContract;
    if (body.schemaType !== "json-schema" || body.schemaVersion !== "2020-12")
      throw new StartupError(`Contract ${identity} uses unsupported schema ${body.schemaType}/${body.schemaVersion}.`);
    return body;
  }
}
