using System.Text.Json;
using System.Text.RegularExpressions;
using PolyTransit.Contracts;

namespace PolyTransit.Client.Contracts;

/// <summary>What a runtime contract refresh did (docs/contract-refresh.md). Anything but <see cref="Loaded"/> leaves the loaded set exactly as it was.</summary>
public enum RefreshOutcome
{
    /// <summary>A new entry was added.</summary>
    Loaded,
    /// <summary>The registry agrees with what is loaded.</summary>
    Unchanged,
    /// <summary>A loaded (immutable) version has different content in the registry; what is loaded was kept.</summary>
    Conflict,
    /// <summary>Wrong identity, schema type or hash.</summary>
    Rejected,
    /// <summary>The schema does not compile.</summary>
    InvalidSchema,
    /// <summary>The registry has no such contract (yet).</summary>
    NotFound,
    /// <summary>The registry could not be asked, or refused to answer.</summary>
    Unavailable,
}

public sealed record RefreshResult(ContractIdentity Identity, RefreshOutcome Outcome, string? Reason = null, string? Hash = null)
{
    public bool Ok => Outcome is RefreshOutcome.Loaded or RefreshOutcome.Unchanged;

    /// <summary>The wire spelling used by the conformance vectors.</summary>
    public string OutcomeName => OutcomeNames.Of(Outcome);
}

internal static class OutcomeNames
{
    public static string Of(RefreshOutcome o) => o switch
    {
        RefreshOutcome.InvalidSchema => "invalidSchema",
        RefreshOutcome.NotFound => "notFound",
        _ => o.ToString().ToLowerInvariant(),
    };
}

/// <summary>Other versions of the consumed contract a consumer was explicitly configured to accept.</summary>
public interface IAcceptedContractVersions
{
    /// <summary>The loaded contract, or null.</summary>
    ContractDescriptor? Lookup(ContractIdentity identity);

    /// <summary>True when <paramref name="identity"/> was configured but may not be loaded yet.</summary>
    bool IsConfigured(ContractIdentity identity);

    /// <summary>Ask for a background refresh of a configured contract that is not loaded.</summary>
    void Nudge(ContractIdentity identity);
}

public static partial class ContractRefresh
{
    [GeneratedRegex("^sha256:[0-9a-f]{64}$")]
    private static partial Regex HashPattern();

    public sealed record Decision(RefreshOutcome Outcome, string? Reason = null, JsonSchemaMessageValidator? Validator = null);

    /// <summary>Pure decision for one fetched contract (conformance/refresh). The compiled validator is returned when loaded.</summary>
    public static Decision Decide(
        ContractIdentity identity, string? loadedHash, string? name, string? version, string? schemaType, string? schemaVersion,
        string? hash, JsonElement schema, string? expectedHash = null)
    {
        if (name != identity.Name) return new(RefreshOutcome.Rejected, $"The registry answered with name '{name}' for {identity}.");
        if (version != identity.Version) return new(RefreshOutcome.Rejected, $"The registry answered with version '{version}' for {identity}.");
        if (schemaType != "json-schema" || schemaVersion != "2020-12")
            return new(RefreshOutcome.Rejected, $"{identity} uses an unsupported schema {schemaType}/{schemaVersion}.");
        if (hash is null || !HashPattern().IsMatch(hash)) return new(RefreshOutcome.Rejected, $"The registry returned no valid hash for {identity}.");
        if (expectedHash is not null && hash != expectedHash)
            return new(RefreshOutcome.Rejected,
                $"The hash for {identity} differs from the one in the notification (notification {expectedHash}, registry {hash}).");
        if (loadedHash is not null)
            return hash == loadedHash
                ? new(RefreshOutcome.Unchanged)
                : new(RefreshOutcome.Conflict,
                    $"{identity} is immutable but the registry now has different content (loaded {loadedHash}, registry {hash}); keeping what is loaded.");
        try
        {
            return new(RefreshOutcome.Loaded, null, JsonSchemaMessageValidator.Create(schema));
        }
        catch (InvalidContractSchemaException ex)
        {
            return new(RefreshOutcome.InvalidSchema, $"{identity} has a schema that does not compile: {ex.Message}");
        }
    }
}
