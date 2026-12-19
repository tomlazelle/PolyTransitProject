using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Compatibility;
using PolyTransit.ContractRegistry.Api.Models;
using PolyTransit.ContractRegistry.Api.Notifications;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Api.Validation;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Api.Services;

public enum RegisterOutcome { Created, AlreadyRegistered, Conflict, Invalid, Incompatible }

public sealed record RegisterResult(
    RegisterOutcome Outcome,
    ContractDefinition? Contract = null,
    IReadOnlyCollection<string>? Errors = null,
    CompatibilityReport? Compatibility = null);

public sealed class ContractService(
    IContractRepository repository, ISchemaValidator schemaValidator, CompatibilityPolicy policy,
    IContractNotifier? notifier = null, RegistryLimits? limits = null)
{
    private readonly RegistryLimits _limits = limits ?? new RegistryLimits();

    public const string SupportedSchemaType = "json-schema";
    public const string SupportedSchemaVersion = "2020-12";

    public async Task<RegisterResult> RegisterAsync(RegisterContractRequest request, CancellationToken ct, bool dryRun = false)
    {
        var result = await RegisterCoreAsync(request, ct, dryRun);
        // Announced after the registration lock is released, so a slow broker never delays other registrations.
        if (result.Outcome == RegisterOutcome.Created && !dryRun && result.Contract is not null && notifier is not null)
            await notifier.PublishedAsync(result.Contract, ct);
        return result;
    }

    private async Task<RegisterResult> RegisterCoreAsync(RegisterContractRequest request, CancellationToken ct, bool dryRun)
    {
        var errors = new List<string>();
        ContractIdentity? identity = null;

        if (string.IsNullOrWhiteSpace(request.Name)) errors.Add("name is required.");
        if (string.IsNullOrWhiteSpace(request.Version)) errors.Add("version is required.");
        if (request.Name is { Length: > RegistryLimits.MaxNameLength }) errors.Add($"name is longer than {RegistryLimits.MaxNameLength} characters.");
        if (request.Version is { Length: > RegistryLimits.MaxVersionLength }) errors.Add($"version is longer than {RegistryLimits.MaxVersionLength} characters.");
        if (errors.Count == 0)
        {
            try { identity = new ContractIdentity(request.Name!, request.Version!); }
            catch (ArgumentException ex) { errors.Add(ex.Message); }
        }
        if (request.SchemaType != SupportedSchemaType)
            errors.Add($"schemaType must be '{SupportedSchemaType}'.");
        if (request.SchemaVersion != SupportedSchemaVersion)
            errors.Add($"schemaVersion must be '{SupportedSchemaVersion}'.");
        if (request.Schema is null)
            errors.Add("schema is required.");
        else
            errors.AddRange(Validate(request.Schema.Value, "schema"));

        if (errors.Count > 0 || identity is null)
            return new RegisterResult(RegisterOutcome.Invalid, Errors: errors);

        var schema = request.Schema!.Value.Clone();
        var candidate = new ContractDefinition(
            identity, request.SchemaType!, request.SchemaVersion!, schema, SchemaHasher.Hash(schema));

        // Registering is serialized so the predecessor chosen for the compatibility check is still the latest at insert time.
        // (The registry's SQLite store is single-node, so an in-process lock is the boundary.)
        await _registerLock.WaitAsync(ct);
        try
        {
        var existing = await repository.GetAsync(identity, ct);
        if (existing is not null)
            return Existing(existing, candidate);

        var alias = (await repository.GetAllAsync(ct)).FirstOrDefault(c =>
            c.Identity.Name == identity.Name && c.Identity.Version != identity.Version
            && CompatibilityChecker.CompareVersions(c.Identity.Version, identity.Version) == 0);
        if (alias is not null)
            return new RegisterResult(RegisterOutcome.Invalid,
                Errors: [$"version {identity.Version} is numerically equal to the existing {alias.Identity}; use one spelling."]);

        // Enforced compatibility: against the highest earlier version of the same contract.
        var mode = policy.ModeFor(identity.Name);
        if (mode != CompatibilityMode.None)
        {
            var previous = (await repository.GetAllAsync(ct))
                .Where(c => c.Identity.Name == identity.Name
                            && CompatibilityChecker.CompareVersions(c.Identity.Version, identity.Version) < 0)
                .MaxBy(c => c.Identity.Version, Comparer<string>.Create(CompatibilityChecker.CompareVersions));
            if (previous is not null)
            {
                var report = CompatibilityChecker.Check(mode, previous.Identity.Version, previous.Schema, schema);
                if (!report.IsCompatible)
                    return new RegisterResult(RegisterOutcome.Incompatible, Compatibility: report,
                        Errors: [$"{identity} is not {mode.ToString().ToLowerInvariant()}-compatible with {previous.Identity} ({report.Verdict.ToString().ToLowerInvariant()})."]);
            }
        }

        if (dryRun) return new RegisterResult(RegisterOutcome.Created, candidate); // would be created; nothing stored

        try
        {
            await repository.AddAsync(candidate, ct);
            return new RegisterResult(RegisterOutcome.Created, candidate);
        }
        catch (DuplicateContractException)
        {
            // Lost a race with a concurrent registration.
            var winner = await repository.GetAsync(identity, ct);
            return winner is null ? throw new InvalidOperationException("Duplicate reported but not found.") : Existing(winner, candidate);
        }
        }
        finally { _registerLock.Release(); }
    }

    /// <summary>The size check first (a schema over the limit is never given to the validator), then the meta-schema.</summary>
    private IEnumerable<string> Validate(JsonElement schema, string label) =>
        RegistryLimits.CountNodes(schema, _limits.MaxSchemaNodes) > _limits.MaxSchemaNodes
            ? [$"{label}: has more than {_limits.MaxSchemaNodes} JSON values (Registry:Limits:MaxSchemaNodes)."]
            : schemaValidator.Validate(schema).Select(e => $"{label}: {e}");

    private readonly SemaphoreSlim _registerLock = new(1, 1);

    // Identical content is idempotent (seeding can be re-run); different content is a conflict.
    private static RegisterResult Existing(ContractDefinition existing, ContractDefinition candidate) =>
        existing.Hash == candidate.Hash
            ? new RegisterResult(RegisterOutcome.AlreadyRegistered, existing)
            : new RegisterResult(RegisterOutcome.Conflict, existing,
                [$"Contract {existing.Identity} already exists with different content. Publish a new version instead."]);

    public Task<ContractDefinition?> GetAsync(ContractIdentity identity, CancellationToken ct) =>
        repository.GetAsync(identity, ct);

    public Task<IReadOnlyCollection<ContractDefinition>> GetAllAsync(CancellationToken ct) =>
        repository.GetAllAsync(ct);

    public Task<IReadOnlyCollection<ContractDefinition>> GetVersionsAsync(string name, CancellationToken ct) =>
        repository.GetByNameAsync(name, ct);

    /// <summary>Non-mutating: compares a candidate schema with a published version (default: the latest).</summary>
    public async Task<(CompatibilityReport? Report, IReadOnlyCollection<string> Errors, bool NotFound)> CheckCompatibilityAsync(
        string name, JsonElement? candidate, string? against, CompatibilityMode? mode, CancellationToken ct,
        JsonElement? previousSchema = null)
    {
        var errors = new List<string>();
        if (candidate is null) errors.Add("schema is required.");
        else errors.AddRange(Validate(candidate.Value, "schema"));
        if (errors.Count > 0) return (null, errors, false);

        // A caller-supplied previous schema (for example an unpublished earlier version in the same change) replaces the lookup.
        if (previousSchema is { } supplied)
        {
            var supplyErrors = Validate(supplied, "previousSchema").ToList();
            if (supplyErrors.Count > 0) return (null, supplyErrors, false);
            var chosen = mode ?? policy.ModeFor(name);
            if (mode is null && chosen == CompatibilityMode.None) chosen = CompatibilityMode.Backward;
            return (CompatibilityChecker.Check(chosen, against ?? "(supplied)", supplied, candidate!.Value), [], false);
        }

        var versions = (await repository.GetAllAsync(ct)).Where(c => c.Identity.Name == name).ToList();
        ContractDefinition? basis;
        if (against is null)
            basis = versions.MaxBy(c => c.Identity.Version, Comparer<string>.Create(CompatibilityChecker.CompareVersions));
        else
            basis = versions.FirstOrDefault(c => c.Identity.Version == against);
        if (basis is null) return (null, [], true);

        // Asked for "none": nothing to check. Mode omitted: the contract's configured mode, or backward when that is none.
        var effective = mode ?? policy.ModeFor(name);
        if (mode is null && effective == CompatibilityMode.None) effective = CompatibilityMode.Backward;
        return (CompatibilityChecker.Check(effective, basis.Identity.Version, basis.Schema, candidate!.Value), [], false);
    }
}
