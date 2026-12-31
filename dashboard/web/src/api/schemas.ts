import { z } from 'zod';

// Everything the API says is parsed here before it reaches a component. An answer that does not fit is rejected whole (UnexpectedResponseError):
// the UI never renders part of something it does not understand. Unknown extra fields are dropped, so a newer API does not break an older UI.

const count = z.number().int().nonnegative();
const text = z.string().max(2000);

export const sessionSchema = z.object({
  user: z.object({ name: text.nullish() }),
  environments: z.array(z.object({ name: z.string().regex(/^[a-z0-9][a-z0-9-]{0,62}$/) })),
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
