import { Ajv2020 } from "ajv/dist/2020.js";
import addFormats from "ajv-formats";
import type { ValidationError } from "./errors.js";

const NAME = /^[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$/;
const VERSION = /^\d+(\.\d+)+$/;

/** `name:version` (protocol section 1). */
export class ContractIdentity {
  constructor(public readonly name: string, public readonly version: string) {
    if (!NAME.test(name)) throw new Error(`Invalid contract name '${name}': use lowercase dotted segments, e.g. orders.order-submitted.`);
    if (!VERSION.test(version)) throw new Error(`Invalid contract version '${version}': use dotted numbers, e.g. 1.0.`);
  }

  static parse(text: string): ContractIdentity {
    const i = text.indexOf(":");
    if (i < 0) throw new Error(`Contract '${text}' must be written name:version.`);
    return new ContractIdentity(text.slice(0, i), text.slice(i + 1));
  }

  equals(other: ContractIdentity): boolean {
    return this.name === other.name && this.version === other.version;
  }

  toString(): string {
    return `${this.name}:${this.version}`;
  }
}

function toPath(pointer: string): string {
  if (!pointer) return "$";
  let path = "$";
  for (const raw of pointer.split("/").filter(Boolean)) {
    const seg = raw.replaceAll("~1", "/").replaceAll("~0", "~");
    path += /^\d+$/.test(seg) ? `[${seg}]` : `.${seg}`;
  }
  return path;
}

/** JSON Schema 2020-12 validator with `format` assertion (uuid, date-time, ...). */
export class SchemaValidator {
  private readonly validateFn: ReturnType<Ajv2020["compile"]>;

  constructor(schema: object) {
    // A private Ajv per contract: schemas with the same $id can be compiled again without clashing.
    const ajv = new Ajv2020({ allErrors: true, strict: false });
    addFormats.default(ajv);
    try {
      this.validateFn = ajv.compile(schema);
    } catch (ex) {
      throw new Error(`Invalid JSON Schema: ${(ex as Error).message}`);
    }
  }

  validate(instance: unknown): ValidationError[] {
    if (this.validateFn(instance)) return [];
    const out: ValidationError[] = [];
    for (const e of this.validateFn.errors ?? []) {
      let path = toPath(e.instancePath);
      if (e.keyword === "required") path += `.${(e.params as { missingProperty: string }).missingProperty}`;
      if (e.keyword === "additionalProperties") path += `.${(e.params as { additionalProperty: string }).additionalProperty}`;
      const item = { path, message: e.message ?? "invalid" };
      if (!out.some((o) => o.path === item.path && o.message === item.message)) out.push(item);
    }
    return out;
  }
}

export interface Contract {
  identity: ContractIdentity;
  hash: string;
  validator: SchemaValidator;
}
