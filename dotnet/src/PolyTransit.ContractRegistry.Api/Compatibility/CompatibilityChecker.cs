using System.Numerics;
using System.Text.Json;

namespace PolyTransit.ContractRegistry.Api.Compatibility;

public static class CompatibilityChecker
{
    /// <summary>Compares a candidate schema with a published one under <paramref name="mode"/>. Pure and deterministic.</summary>
    public static CompatibilityReport Check(CompatibilityMode mode, string against, JsonElement previous, JsonElement candidate)
    {
        var findings = new List<CompatibilityFinding>();
        if (mode is CompatibilityMode.Backward or CompatibilityMode.Full)
            findings.AddRange(SchemaSubset.Check(previous, candidate, "the previous version", "the candidate", "backward"));
        if (mode is CompatibilityMode.Forward or CompatibilityMode.Full)
            findings.AddRange(SchemaSubset.Check(candidate, previous, "the candidate", "the previous version", "forward"));

        var verdict = findings.Any(f => f.Verdict == CompatibilityVerdict.Incompatible) ? CompatibilityVerdict.Incompatible
            : findings.Count > 0 ? CompatibilityVerdict.Indeterminate
            : CompatibilityVerdict.Compatible;
        return new CompatibilityReport(mode, against, verdict, findings);
    }

    /// <summary>Compares dotted numeric versions ("1.0" &lt; "1.10" &lt; "2").</summary>
    public static int CompareVersions(string x, string y)
    {
        var a = x.Split('.').Select(BigInteger.Parse).ToArray(); // components have no size limit
        var b = y.Split('.').Select(BigInteger.Parse).ToArray();
        for (var i = 0; i < Math.Max(a.Length, b.Length); i++)
        {
            var c = (i < a.Length ? a[i] : BigInteger.Zero).CompareTo(i < b.Length ? b[i] : BigInteger.Zero);
            if (c != 0) return c;
        }
        return 0;
    }
}

/// <summary>
/// Which mode is enforced when a new version is registered: <c>Compatibility:Mode</c> (default <c>none</c>, so existing
/// registries behave as before) with optional per-contract overrides in <c>Compatibility:Contracts:&lt;name&gt;</c>.
/// An unrecognised value is a configuration error and fails startup: a typo must not silently switch enforcement off.
/// </summary>
public sealed class CompatibilityPolicy
{
    private readonly CompatibilityMode _default;
    private readonly Dictionary<string, CompatibilityMode> _overrides = new(StringComparer.Ordinal);

    public CompatibilityPolicy(IConfiguration configuration)
    {
        _default = ParseSetting("Compatibility:Mode", configuration["Compatibility:Mode"]) ?? CompatibilityMode.None;
        foreach (var child in configuration.GetSection("Compatibility:Contracts").GetChildren())
            if (ParseSetting($"Compatibility:Contracts:{child.Key}", child.Value) is { } mode)
                _overrides[child.Key] = mode;
    }

    public CompatibilityMode ModeFor(string contractName) =>
        _overrides.TryGetValue(contractName, out var mode) ? mode : _default;

    /// <summary>Null when absent; throws when present but not one of none, backward, forward, full.</summary>
    private static CompatibilityMode? ParseSetting(string key, string? value)
    {
        if (string.IsNullOrWhiteSpace(value)) return null;
        return Parse(value) ?? throw new InvalidOperationException(
            $"Configuration '{key}' is '{value}', which is not a compatibility mode. Use none, backward, forward or full.");
    }

    public static CompatibilityMode? Parse(string? value) =>
        Enum.TryParse<CompatibilityMode>(value, ignoreCase: true, out var mode) && Enum.IsDefined(mode) ? mode : null;
}
