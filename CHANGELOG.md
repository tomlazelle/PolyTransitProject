# Changelog

## Unreleased

### Added
- Queue-type policies `classic` (default) and `quorum` for consumer, invalid and error queues, with per-contract overrides (PT-401, [docs/topology.md](docs/topology.md)).
- `TopologyConflictException` (.NET) / `TopologyConflictError` (Python, TypeScript) when an existing queue conflicts with the configured policy. Queues are never altered or deleted.

### Changed (may fail startup of existing deployments)
- .NET: `RabbitMq:PrefetchCount` and `RabbitMq:ConsumerConcurrency` from configuration used to be ignored and now take effect.
- Prefetch must be an integer from 1 to 65535 (0 and larger values were accepted before).
- .NET: `ConsumerConcurrency` must not exceed `PrefetchCount`; `RabbitMq:Port`, `PrefetchCount` and `ConsumerConcurrency` read from configuration throw when unparsable instead of being ignored.
- .NET: `IOutboxStore` Mark/Release methods return whether the claim was held; `ReleaseAsync` takes an `attempted` flag (PT-303, before any release).
