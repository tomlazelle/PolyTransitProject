using System.Text.Json;
using System.Text.Json.Nodes;
using Json.Schema;

namespace PolyTransit.ContractRegistry.Api.Catalog;

/// <summary>
/// Builds a sample payload for a contract's JSON Schema (2020-12) from the schema alone: the schema's own <c>examples</c>, <c>const</c>,
/// <c>default</c> or <c>enum</c> when present, otherwise a deterministic synthetic value. It never reads stored messages, so an example can
/// reveal nothing but what the schema itself says. <see cref="Result.Verified"/> is true only when the sample really validates.
/// </summary>
public static class ExampleGenerator
{
    public sealed record Result(JsonNode? Example, string Source, bool Verified);

    private const int MaxDepth = 8;
    private const int MaxNodes = 2000;   // a published schema must not be able to make one request build an enormous sample
    private sealed class Budget { public int Left = MaxNodes; public bool Exhausted; }

    public static Result Generate(JsonElement schema)
    {
        var budget = new Budget();
        var (node, fromSchema) = Build(schema, schema, 0, new HashSet<string>(), budget);
        var source = fromSchema ? "schema" : "generated";
        // A sample cut short by the budget is never presented as correct, and is not worth checking.
        return new Result(node, source, !budget.Exhausted && Validates(schema, node));
    }

    private static bool Validates(JsonElement schema, JsonNode? example)
    {
        // A regular expression in a published schema could be written to run for a very long time, and .NET offers no way to stop one that is
        // already running. So a schema with a pattern is never evaluated here: its sample is shown as unverified instead.
        if (UsesPattern(schema)) return false;
        try
        {
            var compiled = JsonSchema.FromText(schema.GetRawText(), new BuildOptions { SchemaRegistry = new SchemaRegistry() });
            using var doc = JsonDocument.Parse(example?.ToJsonString() ?? "null");
            return compiled.Evaluate(doc.RootElement, new EvaluationOptions { RequireFormatValidation = true }).IsValid;
        }
        catch (Exception)
        {
            return false; // a sample we cannot check is not presented as correct
        }
    }

    private static bool UsesPattern(JsonElement node)
    {
        if (node.ValueKind == JsonValueKind.Object)
        {
            foreach (var p in node.EnumerateObject())
            {
                if (p.Name == "pattern" && p.Value.ValueKind == JsonValueKind.String) return true;
                if (p.Name == "patternProperties" && p.Value.ValueKind == JsonValueKind.Object) return true;
                if (UsesPattern(p.Value)) return true;
            }
        }
        else if (node.ValueKind == JsonValueKind.Array)
            foreach (var item in node.EnumerateArray()) if (UsesPattern(item)) return true;
        return false;
    }

    // Returns the value, and whether it came from the schema's own examples/const/default/enum.
    private static (JsonNode? Node, bool FromSchema) Build(JsonElement root, JsonElement schema, int depth, HashSet<string> refs, Budget budget)
    {
        if (budget.Left-- <= 0) { budget.Exhausted = true; return (null, false); }
        if (schema.ValueKind is JsonValueKind.True or JsonValueKind.False || schema.ValueKind != JsonValueKind.Object || depth > MaxDepth)
            return (null, false);

        if (schema.TryGetProperty("$ref", out var reference) && reference.ValueKind == JsonValueKind.String)
        {
            var target = reference.GetString()!;
            if (!refs.Add(target) || Resolve(root, target) is not { } resolved) return (null, false);   // a cycle or a reference we cannot follow
            try { return Build(root, resolved, depth + 1, refs, budget); }
            finally { refs.Remove(target); }
        }
        if (schema.TryGetProperty("const", out var constant)) return (JsonNode.Parse(constant.GetRawText()), true);
        if (schema.TryGetProperty("examples", out var examples) && examples.ValueKind == JsonValueKind.Array && examples.GetArrayLength() > 0)
            return (JsonNode.Parse(examples[0].GetRawText()), true);
        if (schema.TryGetProperty("default", out var def)) return (JsonNode.Parse(def.GetRawText()), true);
        if (schema.TryGetProperty("enum", out var values) && values.ValueKind == JsonValueKind.Array && values.GetArrayLength() > 0)
            return (JsonNode.Parse(values[0].GetRawText()), true);

        if (schema.TryGetProperty("allOf", out var all) && all.ValueKind == JsonValueKind.Array)
        {
            var merged = new JsonObject();
            JsonNode? scalar = null;   // allOf of non-object parts (a string with a format and a length, say): the first part that yields a value
            var own = ObjectFrom(root, schema, depth, refs, budget);
            foreach (var part in all.EnumerateArray())
            {
                var built = Build(root, part, depth + 1, refs, budget).Node;
                if (built is JsonObject o) Merge(merged, o);
                else scalar ??= built;
            }
            if (own is not null) Merge(merged, own);
            if (merged.Count > 0) return (merged, false);
            if (scalar is not null) return (scalar, false);
        }
        foreach (var keyword in new[] { "oneOf", "anyOf" })
            if (schema.TryGetProperty(keyword, out var options) && options.ValueKind == JsonValueKind.Array && options.GetArrayLength() > 0)
                return Build(root, options[0], depth + 1, refs, budget);

        var type = TypeOf(schema);
        return type switch
        {
            "object" => (ObjectFrom(root, schema, depth, refs, budget) ?? new JsonObject(), false),
            "array" => (ArrayFrom(root, schema, depth, refs, budget), false),
            "string" => (JsonValue.Create(StringFrom(schema)), false),
            "integer" => (JsonValue.Create(NumberFrom(schema, integer: true)), false),
            "number" => (JsonValue.Create(NumberFrom(schema, integer: false)), false),
            "boolean" => (JsonValue.Create(true), false),
            "null" => (null, false),
            _ => (null, false),
        };
    }

    private static string? TypeOf(JsonElement schema)
    {
        if (schema.TryGetProperty("type", out var t))
        {
            if (t.ValueKind == JsonValueKind.String) return t.GetString();
            if (t.ValueKind == JsonValueKind.Array)
                return t.EnumerateArray().Select(x => x.GetString()).FirstOrDefault(x => x is not null and not "null") ?? "null";
        }
        if (schema.TryGetProperty("properties", out _)) return "object";
        if (schema.TryGetProperty("items", out _) || schema.TryGetProperty("prefixItems", out _)) return "array";
        return null;
    }

    private static JsonObject? ObjectFrom(JsonElement root, JsonElement schema, int depth, HashSet<string> refs, Budget budget)
    {
        if (!schema.TryGetProperty("properties", out var props) || props.ValueKind != JsonValueKind.Object) return null;
        var result = new JsonObject();
        foreach (var p in props.EnumerateObject())
            result[p.Name] = Build(root, p.Value, depth + 1, refs, budget).Node;
        return result;
    }

    private static JsonNode ArrayFrom(JsonElement root, JsonElement schema, int depth, HashSet<string> refs, Budget budget)
    {
        var result = new JsonArray();
        if (schema.TryGetProperty("prefixItems", out var prefix) && prefix.ValueKind == JsonValueKind.Array)
            foreach (var item in prefix.EnumerateArray()) result.Add(Build(root, item, depth + 1, refs, budget).Node);
        var min = schema.TryGetProperty("minItems", out var m) && m.TryGetInt32(out var mi) ? Math.Min(mi, 5) : 0;
        var count = Math.Max(min, result.Count == 0 && schema.TryGetProperty("items", out _) ? 1 : 0);
        if (schema.TryGetProperty("items", out var items) && items.ValueKind == JsonValueKind.Object)
            while (result.Count < count) result.Add(Build(root, items, depth + 1, refs, budget).Node);
        return result;
    }

    private static string StringFrom(JsonElement schema)
    {
        var format = schema.TryGetProperty("format", out var f) ? f.GetString() : null;
        var text = format switch
        {
            "uuid" => "3fa85f64-5717-4562-b3fc-2c963f66afa6",
            "date-time" => "2026-01-01T00:00:00Z",
            "date" => "2026-01-01",
            "time" => "00:00:00Z",
            "duration" => "PT1H",
            "email" => "user@example.com",
            "hostname" => "example.com",
            "ipv4" => "192.0.2.1",
            "ipv6" => "2001:db8::1",
            "uri" or "iri" => "https://example.com/",
            "uri-reference" or "iri-reference" => "/example",
            _ => "string",
        };
        if (schema.TryGetProperty("minLength", out var min) && min.TryGetInt32(out var n) && n > text.Length && format is null)
            text = text.PadRight(Math.Min(n, 1000), 'x');
        if (schema.TryGetProperty("maxLength", out var max) && max.TryGetInt32(out var x) && x >= 0 && x < text.Length && format is null)
            text = text[..x];
        return text;
    }

    private static double NumberFrom(JsonElement schema, bool integer)
    {
        double lower = double.NegativeInfinity, upper = double.PositiveInfinity;
        if (Number(schema, "minimum") is { } min) lower = Math.Max(lower, integer ? Math.Ceiling(min) : min);
        if (Number(schema, "exclusiveMinimum") is { } exMin) lower = Math.Max(lower, integer ? Math.Floor(exMin) + 1 : exMin + 1);
        if (Number(schema, "maximum") is { } max) upper = Math.Min(upper, integer ? Math.Floor(max) : max);
        if (Number(schema, "exclusiveMaximum") is { } exMax) upper = Math.Min(upper, integer ? Math.Ceiling(exMax) - 1 : exMax - 1);
        var value = 0.0;
        if (value < lower) value = lower;
        if (value > upper) value = upper;
        if (Number(schema, "multipleOf") is { } step and > 0)
        {
            value = Math.Ceiling(value / step) * step;
            if (value > upper) value = Math.Floor(upper / step) * step;
        }
        return value;
    }

    private static double? Number(JsonElement schema, string name) =>
        schema.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetDouble(out var d) ? d : null;

    private static void Merge(JsonObject into, JsonObject from)
    {
        foreach (var (key, value) in from.ToList())
        {
            from.Remove(key);
            if (into[key] is JsonObject existing && value is JsonObject incoming) Merge(existing, incoming);
            else into[key] = value;
        }
    }

    // Only same-document references ("#", "#/$defs/x") are followed; anything else yields no value rather than a network call.
    private static JsonElement? Resolve(JsonElement root, string reference)
    {
        if (!reference.StartsWith('#')) return null;
        var current = root;
        foreach (var raw in reference.TrimStart('#').Split('/', StringSplitOptions.RemoveEmptyEntries))
        {
            var part = Uri.UnescapeDataString(raw).Replace("~1", "/").Replace("~0", "~");
            if (current.ValueKind == JsonValueKind.Array && int.TryParse(part, out var index) && index >= 0 && index < current.GetArrayLength()) current = current[index];
            else if (current.ValueKind != JsonValueKind.Object || !current.TryGetProperty(part, out current)) return null;
        }
        return current;
    }
}
