using System.Text.Json;
using Json.Schema;
using PolyTransit.Contracts;

namespace PolyTransit.ContractCli;

/// <summary>A contract file at <c>&lt;root&gt;/&lt;domain&gt;/&lt;message-name&gt;/&lt;version&gt;.json</c> defining <c>domain.message-name:version</c>.</summary>
public sealed record ContractFile(string Path, string Relative, string Name, string Version, JsonElement? Schema, IReadOnlyList<string> Errors)
{
    public string Identity => $"{Name}:{Version}";
}

public static class ContractFiles
{
    public static IReadOnlyList<ContractFile> Load(string root)
    {
        if (!Directory.Exists(root)) throw new DirectoryNotFoundException($"Contracts directory '{root}' does not exist.");
        var files = new List<ContractFile>();
        foreach (var path in Directory.EnumerateFiles(root, "*.json", SearchOption.AllDirectories))
            files.Add(Parse(root, path));
        // Numeric version order within a contract, so each version is judged against its true predecessor.
        return files.OrderBy(f => f.Name, StringComparer.Ordinal).ThenBy(f => f.Version, Comparer<string>.Create(CompareVersions))
            .ThenBy(f => f.Version, StringComparer.Ordinal).ToList();
    }

    public static int CompareVersions(string x, string y)
    {
        var a = x.Split('.'); var b = y.Split('.');
        for (var i = 0; i < Math.Max(a.Length, b.Length); i++)
        {
            var p = i < a.Length ? a[i] : "0"; var q = i < b.Length ? b[i] : "0";
            if (!System.Numerics.BigInteger.TryParse(p, out var n) || !System.Numerics.BigInteger.TryParse(q, out var m))
                return string.CompareOrdinal(x, y);
            var c = n.CompareTo(m);
            if (c != 0) return c;
        }
        return 0;
    }

    private static ContractFile Parse(string root, string path)
    {
        var relative = System.IO.Path.GetRelativePath(root, path);
        var segments = relative.Split(System.IO.Path.DirectorySeparatorChar);
        var errors = new List<string>();
        var name = string.Join('.', segments[..^1]);
        var version = System.IO.Path.GetFileNameWithoutExtension(segments[^1]);
        if (segments.Length < 3)
        {
            errors.Add("The file must be at <domain>/<message-name>/<version>.json.");
            return new ContractFile(path, relative, name, version, null, errors);
        }
        try { _ = new ContractIdentity(name, version); }
        catch (ArgumentException ex) { errors.Add(ex.Message); }

        JsonElement? schema = null;
        try
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(path));
            schema = doc.RootElement.Clone();
        }
        catch (JsonException ex) { errors.Add($"Not valid JSON: {ex.Message}"); }

        if (schema is { } s)
        {
            if (s.ValueKind is not (JsonValueKind.Object or JsonValueKind.True or JsonValueKind.False))
                errors.Add("The schema must be a JSON object.");
            else
            {
                if (s.ValueKind == JsonValueKind.Object)
                {
                    if (s.TryGetProperty("$id", out var id) && !(id.ValueKind == JsonValueKind.String && id.GetString() == $"{name}:{version}"))
                        errors.Add($"$id is {id.GetRawText()} but the file defines '{name}:{version}'.");
                    if (s.TryGetProperty("$schema", out var dialect)
                        && !(dialect.ValueKind == JsonValueKind.String && dialect.GetString() == "https://json-schema.org/draft/2020-12/schema"))
                        errors.Add($"$schema must be \"https://json-schema.org/draft/2020-12/schema\", not {dialect.GetRawText()}.");
                }
                var results = MetaSchemas.Draft202012.Evaluate(s, new EvaluationOptions { OutputFormat = OutputFormat.List });
                if (!results.IsValid)
                {
                    var detail = (results.Details ?? []).Where(d => d.Errors is { Count: > 0 })
                        .SelectMany(d => d.Errors!.Select(e => $"{d.InstanceLocation}: {e.Value}")).ToList();
                    errors.AddRange(detail.Count > 0 ? detail.Select(d => $"Invalid JSON Schema 2020-12 at {d}") : ["Not a valid JSON Schema (2020-12)."]);
                }
            }
        }
        return new ContractFile(path, relative, name, version, schema, errors);
    }
}
