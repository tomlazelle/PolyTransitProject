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

// ---- queue metrics (US-015) ---------------------------------------------------------------------------------------------------------------------

const metricCount = z.number().int().nonnegative().nullable();

/** One queue figure from a monitoring source. `asOf` is the time of the data point, not of the request. A value the source does not give is null, never zero. */
export const metricSchema = z.object({
  provider: z.string().max(100),
  destination: z.string().max(300),
  entity: z.string().max(600),
  depth: metricCount,
  inFlight: metricCount,
  ratePerSecond: z.number().nonnegative().nullable(),
  asOf: z.iso.datetime({ offset: true }),
  stale: z.boolean(),
});
export type QueueMetric = z.infer<typeof metricSchema>;

export const metricSourceSchema = z.object({
  name: z.string().max(100),
  type: z.enum(['rabbitmqmanagement', 'azuremonitor', 'cloudwatch']),
  status: z.enum(['ok', 'unavailable']),
  freshnessLimitSeconds: z.number().int().positive(),
  asOf: z.iso.datetime({ offset: true }).nullable(),
  error: z.object({ kind: z.string().max(50), message: z.string().max(500) }).nullable(),
  metrics: z.array(metricSchema).max(500),
});
export type MetricSource = z.infer<typeof metricSourceSchema>;

export const metricsSchema = z.object({
  environment: z.string(),
  generatedAt: z.iso.datetime({ offset: true }),
  sources: z.array(metricSourceSchema).max(8),
});
export type Metrics = z.infer<typeof metricsSchema>;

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

// ---- failed messages (US-012) --------------------------------------------------------------------------------------------------------------------

export const inspectionEffectSchema = z.enum(['none', 'getAndRequeue', 'receiveAndRelease']);
export type InspectionEffect = z.infer<typeof inspectionEffectSchema>;

export const stageNameSchema = z.enum(['publishToSubscription', 'consumerProcessing', 'validation', 'forwarding', 'unknown']);
export type StageName = z.infer<typeof stageNameSchema>;

const capability = z.object({ allowed: z.boolean(), reason: text.nullish() });

/** The configured destinations: config only, no broker is asked. The page uses them to know what looking will do before it looks. */
export const destinationsSchema = z.object({
  environment: z.string(),
  destinations: z.array(z.object({
    provider: z.string().min(1).max(100),
    id: z.string().min(1).max(256),
    kind: z.enum(['event', 'command']),
    source: failureSourceSchema,
    contract: z.string().max(256).nullish(),
    application: z.string().max(256).nullish(),
    inspectionEffect: inspectionEffectSchema,
    capabilities: z.object({ inspect: capability, replay: capability, repairAndSend: capability }),
  })),
});
export type Destinations = z.infer<typeof destinationsSchema>;

const idText = z.string().max(2000);

/** One row of the list. There is no payload here, by design: the host never sends one in a list. */
export const failedRowSchema = z.object({
  provider: z.string().min(1).max(100),
  destination: idText,
  nativeAddress: idText,
  kind: z.enum(['event', 'command']),
  source: failureSourceSchema,
  messageId: idText.nullable(),
  contract: idText.nullable(),
  contractVersion: z.string().max(50).nullable(),
  stage: stageNameSchema,
  consumerApplication: idText.nullable(),
  sourceApplication: idText.nullable(),
  reason: z.string().max(2000).nullable(),
  lastFailedAt: z.iso.datetime({ offset: true }).nullable(),
  attempts: count.nullable(),
  replayCount: count,
  payloadRetrievable: z.boolean(),
  sizeBytes: count,
  effect: inspectionEffectSchema,
});
export type FailedRow = z.infer<typeof failedRowSchema>;

export const destinationScanSchema = z.object({
  provider: z.string().max(100),
  destination: idText,
  nativeAddress: idText,
  effect: inspectionEffectSchema,
  examined: count,
  incomplete: z.boolean(),
  notExamined: z.boolean(),
  errorKind: z.string().max(100).nullable(),
  error: text.nullable(),
});
export type DestinationScan = z.infer<typeof destinationScanSchema>;

export const failedListSchema = z.object({
  environment: z.string(),
  items: z.array(failedRowSchema),
  nextToken: z.string().max(100).nullable(),
  total: count,
  /** True when the caller is not a payload-reader: the free-text reason is not sent. */
  textWithheld: z.boolean(),
  scan: z.object({
    takenAt: z.iso.datetime({ offset: true }),
    examined: count,
    incomplete: z.boolean(),
    limit: count,
    destinations: z.array(destinationScanSchema),
  }),
});
export type FailedList = z.infer<typeof failedListSchema>;

const long = z.string().max(20_000);

export const failedDetailSchema = z.object({
  item: z.object({
    provider: z.string().min(1).max(100),
    destination: idText,
    nativeAddress: idText,
    originalDestination: idText,
    messageId: idText.nullable(),
    contract: idText.nullable(),
    contractVersion: z.string().max(50).nullable(),
    kind: z.enum(['event', 'command']),
    source: failureSourceSchema,
    stage: stageNameSchema,
    sourceApplication: idText.nullable(),
    consumerApplication: idText.nullable(),
    textWithheld: z.boolean(),
    reason: long.nullable(),
    description: long.nullable(),
    diagnostics: long.nullable(),
    firstFailedAt: z.iso.datetime({ offset: true }).nullable(),
    lastFailedAt: z.iso.datetime({ offset: true }).nullable(),
    attempts: count.nullable(),
    correlationId: idText.nullable(),
    causationId: idText.nullable(),
    traceParent: idText.nullable(),
    replayCount: count,
    lastReplayedAt: z.iso.datetime({ offset: true }).nullable(),
    replayedFrom: idText.nullable(),
    payloadRetrievable: z.boolean(),
    sizeBytes: count,
    inspectionEffect: inspectionEffectSchema,
  }),
  registration: z.object({
    state: z.enum(['registered', 'not-registered', 'unknown', 'registry-not-configured', 'no-contract']),
    contract: z.string().max(256).nullish(),
    version: z.string().max(50).nullish(),
  }),
  incomplete: z.boolean(),
});
export type FailedDetail = z.infer<typeof failedDetailSchema>;

/** A revealed payload. It lives in one component's state while its detail view is open and nowhere else. */
export const revealedSchema = z.object({
  messageId: idText,
  payload: z.string().max(2_000_000),
  sizeBytes: count,
  redactions: count,
  redactionConfigured: z.boolean(),
  diagnostics: long.nullable(),
});
export type Revealed = z.infer<typeof revealedSchema>;

// ---- replay (US-013) ---------------------------------------------------------------------------------------------------------------------------

export const replayOutcomeSchema = z.enum(['wouldReplay', 'replayed', 'skippedLocked', 'notFound', 'unreplayable', 'failed', 'incomplete', 'unknown']);
export type ReplayOutcome = z.infer<typeof replayOutcomeSchema>;

const replayItemSchema = z.object({
  messageId: z.string().min(1).max(600),
  outcome: replayOutcomeSchema,
  target: z.string().max(2000).nullable(),
  detail: z.string().max(2000).nullable(),
  stage: stageNameSchema.nullable(),
  warnings: z.array(z.string().max(1000)).max(10),
});
export type ReplayItem = z.infer<typeof replayItemSchema>;

export const replayPreviewSchema = z.object({
  dryRun: z.literal(true),
  items: z.array(replayItemSchema).max(200),
  incomplete: z.boolean(),
  requiresAcknowledgement: z.boolean(),
  validationIds: z.array(z.string().max(600)).max(200),
  batchLimit: count,
});
export type ReplayPreview = z.infer<typeof replayPreviewSchema>;

const runId = z.string().regex(/^[A-Za-z0-9_-]{16,64}$/);

export const replayStartedSchema = z.object({ runId, state: z.literal('running'), startedAt: z.iso.datetime({ offset: true }) });

export const replayRunSchema = z.object({
  runId,
  state: z.enum(['running', 'finished']),
  cancelRequested: z.boolean(),
  provider: z.string().max(100),
  destination: idText,
  startedAt: z.iso.datetime({ offset: true }),
  messageCount: count,
  finishedAt: z.iso.datetime({ offset: true }).nullable(),
  items: z.array(replayItemSchema).max(200),
  incomplete: z.boolean().nullable(),
  cancelled: z.boolean().nullable(),
  auditRecorded: z.boolean().nullable(),
  duplicateWarning: z.string().max(1000).nullable(),
});
export type ReplayRun = z.infer<typeof replayRunSchema>;

// ---- repair and repost (US-014) ---------------------------------------------------------------------------------------------------------------

const diffEntrySchema = z.object({
  path: z.string().max(1000),
  kind: z.enum(['changed', 'added', 'removed']),
  before: z.string().max(2100).nullable(),
  after: z.string().max(2100).nullable(),
});
export type DiffEntry = z.infer<typeof diffEntrySchema>;

/** What a check found: whether the edited payload satisfies the chosen contract version, what changed, and where the new message would go. Nothing was sent. */
export const repairCheckSchema = z.object({
  valid: z.boolean(),
  errors: z.array(z.object({ path: z.string().max(1000), message: z.string().max(2000) })).max(50),
  errorsTruncated: z.boolean(),
  changed: z.boolean(),
  diff: z.array(diffEntrySchema).max(500),
  diffTruncated: z.boolean(),
  contract: z.object({ name: z.string().max(256), version: z.string().max(50) }),
  target: z.string().max(2000),
  destination: z.string().max(2000),
  originalMessageId: z.string().max(600),
});
export type RepairCheck = z.infer<typeof repairCheckSchema>;

export const repairResultSchema = z.object({
  outcome: z.enum(['accepted', 'rejected', 'unknown']),
  originalMessageId: z.string().max(600),
  newMessageId: z.string().max(100),
  target: z.string().max(2000),
  detail: z.string().max(2000),
  originalSettled: z.boolean(),
  duplicateWarning: z.string().max(1000).nullable(),
  auditRecorded: z.boolean(),
});
export type RepairResult = z.infer<typeof repairResultSchema>;
