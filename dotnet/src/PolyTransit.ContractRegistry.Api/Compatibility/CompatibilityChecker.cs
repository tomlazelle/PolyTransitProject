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
        var a = x.Split('.').Select(int.Parse).ToArray();
        var b = y.Split('.').Select(int.Parse).ToArray();
        for (var i = 0; i < Math.Max(a.Length, b.Length); i++)
        {
            var c = (i < a.Length ? a[i] : 0).CompareTo(i < b.Length ? b[i] : 0);
            if (c != 0) return c;
        }
        return 0;
    }
}

/// <summary>
/// Which mode is enforced when a new version is registered: <c>Compatibility:Mode</c> (default <c>none</c>, so existing
/// registries behave as before) with optional per-contract overrides in <c>Compatibility:Contracts:&lt;name&gt;</c>.
/// </summary>
public sealed class CompatibilityPolicy(IConfiguration configuration)
{
    public CompatibilityMode ModeFor(string contractName) =>
        Parse(configuration[$"Compatibility:Contracts:{contractName}"]) ?? Parse(configuration["Compatibility:Mode"]) ?? CompatibilityMode.None;

    public static CompatibilityMode? Parse(string? value) =>
        Enum.TryParse<CompatibilityMode>(value, ignoreCase: true, out var mode) && Enum.IsDefined(mode) ? mode : null;
}
