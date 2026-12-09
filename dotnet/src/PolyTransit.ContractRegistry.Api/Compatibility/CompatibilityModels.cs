namespace PolyTransit.ContractRegistry.Api.Compatibility;

/// <summary>
/// <c>Backward</c>: the candidate accepts everything the previous version accepted (consumers upgraded first).
/// <c>Forward</c>: the previous version accepts everything the candidate accepts (producers upgraded first).
/// <c>Full</c>: both. <c>None</c>: nothing is checked.
/// </summary>
public enum CompatibilityMode { None, Backward, Forward, Full }

/// <summary>Never claims more than it proved: anything it cannot decide is <c>Indeterminate</c>, never <c>Compatible</c>.</summary>
public enum CompatibilityVerdict { Compatible, Incompatible, Indeterminate }

/// <param name="Direction"><c>backward</c> or <c>forward</c>: which check produced this finding.</param>
/// <param name="Path">JSON Pointer into the schema where the difference sits (<c>/properties/total</c>).</param>
/// <param name="Code">Stable machine-readable code, e.g. <c>required-added</c>, <c>type-narrowed</c>.</param>
public sealed record CompatibilityFinding(
    string Direction, string Path, string Code, CompatibilityVerdict Verdict, string Message);

public sealed record CompatibilityReport(
    CompatibilityMode Mode, string Against, CompatibilityVerdict Verdict, IReadOnlyList<CompatibilityFinding> Findings)
{
    public bool IsCompatible => Verdict == CompatibilityVerdict.Compatible;
}
