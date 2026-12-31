import { z } from 'zod';

// Everything the API says is parsed here before it reaches a component. An answer that does not fit is rejected whole (UnexpectedResponseError):
// the UI never renders part of something it does not understand. Unknown extra fields are dropped, so a newer API does not break an older UI.

const count = z.number().int().nonnegative();
const text = z.string().max(2000);

export const roleSchema = z.string().max(100);

export const sessionSchema = z.object({
  user: z.object({ name: text.nullish() }),
  /** What the signed-in user holds. The page uses it only to decide what to offer; the host decides what is allowed. */
  roles: z.array(roleSchema),
  environments: z.array(z.object({
    name: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/),
    /** Whether this environment has a contract registry to read and publish through. */
    registryConfigured: z.boolean(),
  })),
  csrfToken: z.string().min(1),
});
export type Session = z.infer<typeof sessionSchema>;

export const qualitySchema = z.enum(['exact', 'approximate', 'boundedScan']);
export type CountQuality = z.infer<typeof qualitySchema>;

export const failureSourceSchema = z.enum(['consumerParking', 'transferDeadLetter', 'subscriptionDeliveryDeadLetter']);
export type FailureSource = z.infer<typeof failureSourceSchema>;

const stageCount = z.object({
  value: count,
  quality: qualitySchema,
  method: text.min(1),
  sampledAt: z.iso.datetime({ offset: true }),
});
export type StageCount = z.infer<typeof stageCount>;

const stageBase = { source: failureSourceSchema, destinationCount: count };

// A stage with no number carries no `failed`: unsupported, not configured and error are never a zero.
export const stageSchema = z.discriminatedUnion('status', [
  z.object({ ...stageBase, status: z.literal('ok'), failed: stageCount }),
  z.object({ ...stageBase, status: z.literal('unsupported'), reason: text.nullish() }),
  z.object({ ...stageBase, status: z.literal('notConfigured'), reason: text.nullish() }),
  z.object({ ...stageBase, status: z.literal('error'), error: z.object({ kind: z.string().max(100), message: text }) }),
]);
export type Stage = z.infer<typeof stageSchema>;

export const providerSchema = z.object({
  provider: z.string().min(1).max(100),
  health: z.enum(['ok', 'degraded', 'unavailable', 'unknown']),
  stages: z.array(stageSchema),
});
export type ProviderOverview = z.infer<typeof providerSchema>;

export const overviewSchema = z.object({
  environment: z.string(),
  generatedAt: z.iso.datetime({ offset: true }),
  providers: z.array(providerSchema),
});
export type Overview = z.infer<typeof overviewSchema>;

// ---- the contract catalog (US-011) -------------------------------------------------------------------------------------------------------------

const contractName = z.string().regex(/^[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$/).max(200);
const contractVersion = z.string().regex(/^\d+(\.\d+)+$/).max(50);
const hash = z.string().min(1).max(200);
/** Registry text (a finding, a reason): shown as text, never as markup, and bounded. */
const registryText = z.string().max(1000);

export const catalogSchema = z.object({
  contracts: z.array(z.object({
    name: contractName,
    namespace: z.string().max(200),
    latest: contractVersion,
    versions: z.array(z.object({ version: contractVersion, schemaType: z.string().max(50), schemaVersion: z.string().max(50), hash })),
  })),
  namespaces: z.array(z.string().max(200)),
  total: count,
  truncated: z.boolean(),
});
export type Catalog = z.infer<typeof catalogSchema>;

export const verdictSchema = z.enum(['compatible', 'incompatible', 'indeterminate']);
export type Verdict = z.infer<typeof verdictSchema>;

export const compatibilitySchema = z.object({
  mode: z.string().max(50).nullable(),
  against: z.string().max(50).nullable(),
  verdict: verdictSchema.nullable(),
  findings: z.array(z.object({
    direction: z.string().max(50).nullable(),
    path: registryText.nullable(),
    code: z.string().max(100).nullable(),
    verdict: verdictSchema.nullable(),
    message: registryText.nullable(),
  })),
});
export type Compatibility = z.infer<typeof compatibilitySchema>;

export const contractDetailSchema = z.object({
  contract: z.object({
    name: contractName, version: contractVersion, schemaType: z.string().max(50), schemaVersion: z.string().max(50), hash,
    /** Any JSON. It is only ever shown as text. */
    schema: z.unknown(),
  }),
  example: z.object({ example: z.unknown(), source: z.string().max(200).nullable(), verified: z.boolean().nullable() }).nullable(),
  exampleAvailable: z.boolean(),
});
export type ContractDetail = z.infer<typeof contractDetailSchema>;

const names = z.array(registryText);
export const changesSchema = z.object({
  name: contractName,
  versions: z.array(z.object({
    version: contractVersion,
    hash,
    previous: contractVersion.nullable(),
    summary: z.object({ propertiesAdded: names, propertiesRemoved: names, requiredAdded: names, requiredRemoved: names }).nullable(),
    compatibility: compatibilitySchema.nullable(),
  })),
});
export type Changes = z.infer<typeof changesSchema>;

export const previewSchema = z.object({
  name: contractName,
  version: contractVersion,
  outcome: z.enum(['created', 'alreadyRegistered']),
  hash,
  compatibility: compatibilitySchema.nullable(),
  comparedWithPrevious: z.boolean(),
});
export type Preview = z.infer<typeof previewSchema>;

export const publishedSchema = z.object({ name: contractName, version: contractVersion, hash, created: z.boolean() });
export type Published = z.infer<typeof publishedSchema>;

/** What the host says when it refuses or cannot do something. `title` is the host's own fixed wording; `errors` is the registry's, so it is only ever shown as text. */
export const problemSchema = z.object({
  title: z.string().max(500).optional(),
  code: z.string().max(100).optional(),
  errors: z.array(registryText).max(20).optional(),
  compatibility: compatibilitySchema.optional(),
});
export type Problem = z.infer<typeof problemSchema>;
