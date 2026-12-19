using System.Text.Json;

namespace PolyTransit.ContractRegistry.Api.Services;

/// <summary>
/// Bounds on untrusted input (docs/registry-security.md, "Request limits"). Schemas are small in practice; a request that can only be an attempt to use
/// CPU or memory is refused with a clear 4xx. <c>Registry:Limits:MaxBodyBytes</c> (default 1 MiB) and <c>Registry:Limits:MaxSchemaNodes</c>
/// (default 20,000 JSON values) are configurable; the name and version lengths are fixed.
/// </summary>
public sealed record RegistryLimits(long MaxBodyBytes = 1_048_576, int MaxSchemaNodes = 20_000)
{
    public const int MaxNameLength = 200;
    public const int MaxVersionLength = 50;

    public static RegistryLimits From(IConfiguration configuration)
    {
        var section = configuration.GetSection("Registry:Limits");
        return new RegistryLimits(Positive(section["MaxBodyBytes"], 1_048_576, "Registry:Limits:MaxBodyBytes"), (int)Math.Min(Positive(section["MaxSchemaNodes"], 20_000, "Registry:Limits:MaxSchemaNodes"), int.MaxValue));
    }

    private static long Positive(string? value, long fallback, string setting) =>
        string.IsNullOrWhiteSpace(value) ? fallback
        : long.TryParse(value, out var parsed) && parsed > 0 ? parsed
        : throw new InvalidOperationException($"{setting} must be a positive integer, got '{value}'.");

    /// <summary>The number of JSON values in <paramref name="schema"/>, stopping once it exceeds <paramref name="limit"/>.</summary>
    public static int CountNodes(JsonElement schema, int limit)
    {
        var count = 0;
        void Walk(JsonElement e)
        {
            if (++count > limit) return;
            if (e.ValueKind == JsonValueKind.Object)
                foreach (var p in e.EnumerateObject()) { Walk(p.Value); if (count > limit) return; }
            else if (e.ValueKind == JsonValueKind.Array)
                foreach (var item in e.EnumerateArray()) { Walk(item); if (count > limit) return; }
        }
        Walk(schema);
        return count;
    }
}
