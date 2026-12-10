using System.Text.Json;

namespace PolyTransit.ContractCli.CodeGen;

/// <summary>One reason a schema cannot be generated. <see cref="Pointer"/> is a JSON Pointer into the schema.</summary>
public sealed record GenError(string Code, string Pointer, string Message)
{
    public override string ToString() => $"{(Pointer.Length == 0 ? "/" : Pointer)} {Code}: {Message}";
}

public enum ScalarKind { String, Uuid, DateTime, Int32, Int64, Number, Boolean }

public abstract record TypeModel;
public sealed record ScalarType(ScalarKind Kind) : TypeModel;
public sealed record EnumType(string Name, IReadOnlyList<string> Values, string? Doc) : TypeModel;
public sealed record ArrayType(TypeModel Item) : TypeModel;
public sealed record ObjectType(string Name, string? Doc, bool AllowsExtra, IReadOnlyList<PropertyModel> Properties) : TypeModel;

/// <param name="Wire">The property name on the wire. It is never changed; generated code maps to and from it.</param>
/// <param name="Required">Listed in the schema's <c>required</c>. An optional property is omitted from the wire when it has no value.</param>
/// <param name="Nullable">The schema allows <c>null</c> (<c>"type": ["string", "null"]</c>). A required nullable property is written as <c>null</c>.</param>
public sealed record PropertyModel(string Wire, TypeModel Type, bool Required, bool Nullable, string? Doc);

/// <summary>
/// Reads the supported subset of JSON Schema 2020-12 into a small language-neutral model. Anything outside the subset is
/// reported (never skipped) so a generated type can never be looser or tighter than the contract without saying so.
/// </summary>
public static class SchemaReader
{
    // Keywords with no effect on the shape of a type. The contract is still validated at runtime, so these are safe to ignore.
    private static readonly HashSet<string> Ignored =
    [
        "$comment", "title", "default", "examples", "deprecated", "readOnly", "writeOnly",
        "minLength", "maxLength", "pattern", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf",
        "minItems", "maxItems", "uniqueItems", "minProperties", "maxProperties",
    ];

    private static readonly HashSet<string> Handled = ["type", "enum", "format", "description", "items", "properties", "required", "additionalProperties"];

    public static ObjectType? ReadRoot(JsonElement schema, string typeName, List<GenError> errors)
    {
        if (schema.ValueKind != JsonValueKind.Object) { errors.Add(new("unsupported-root", "", "The schema must be a JSON object.")); return null; }
        var t = ReadNode(schema, "", typeName, errors, out var nullable);
        if (t is not ObjectType o)
        {
            if (t is not null || errors.Count == 0) errors.Add(new("unsupported-root", "", "The root of a contract must be an object schema (\"type\": \"object\")."));
            return null;
        }
        if (nullable) errors.Add(new("unsupported-root", "/type", "The root of a contract cannot be nullable."));
        return errors.Count == 0 ? o : null;
    }

    private static void CheckKeyword(string name, string pointer, List<GenError> errors)
    {
        if (Ignored.Contains(name) || Handled.Contains(name)) return;
        errors.Add(new("unsupported-keyword", $"{pointer}/{Escape(name)}",
            $"'{name}' is not supported by code generation (supported: type, enum, format, description, properties, required, items, additionalProperties, and the validation keywords, which are only enforced by the contract at runtime)."));
    }

    private static string Escape(string s) => s.Replace("~", "~0").Replace("/", "~1");

    private static TypeModel? ReadNode(JsonElement node, string pointer, string nameHint, List<GenError> errors, out bool nullable)
    {
        nullable = false;
        if (node.ValueKind != JsonValueKind.Object)
        {
            errors.Add(new("unsupported-schema", pointer, "A boolean schema cannot be generated."));
            return null;
        }
        foreach (var p in node.EnumerateObject())
            if (!(pointer.Length == 0 && p.Name is "$schema" or "$id")) CheckKeyword(p.Name, pointer, errors);

        if (!node.TryGetProperty("type", out var typeEl)) { errors.Add(new("missing-type", pointer, "The schema has no \"type\".")); return null; }
        string? type = null;
        if (typeEl.ValueKind == JsonValueKind.String) type = typeEl.GetString();
        else if (typeEl.ValueKind == JsonValueKind.Array)
        {
            var names = typeEl.EnumerateArray().Select(e => e.ValueKind == JsonValueKind.String ? e.GetString() : null).ToList();
            if (names.Count == 2 && names.Contains("null") && names.Any(n => n is not null and not "null")) { nullable = true; type = names.First(n => n != "null"); }
        }
        if (type is not ("string" or "integer" or "number" or "boolean" or "object" or "array"))
        {
            errors.Add(new("unsupported-type", $"{pointer}/type",
                $"{typeEl.GetRawText()} is not supported: use one of string, integer, number, boolean, object, array, optionally with \"null\" as [\"<type>\", \"null\"]."));
            return null;
        }

        var doc = node.TryGetProperty("description", out var d) && d.ValueKind == JsonValueKind.String ? d.GetString() : null;

        if (node.TryGetProperty("enum", out var en))
        {
            var values = new List<string>();
            var ok = type == "string" && !nullable && en.ValueKind == JsonValueKind.Array && en.GetArrayLength() > 0;
            if (ok) foreach (var v in en.EnumerateArray())
                if (v.ValueKind == JsonValueKind.String) values.Add(v.GetString()!); else ok = false;
            if (!ok || values.Distinct(StringComparer.Ordinal).Count() != values.Count)
            {
                errors.Add(new("unsupported-enum", $"{pointer}/enum", "Only a non-empty list of distinct strings on a non-nullable \"type\": \"string\" is supported."));
                return null;
            }
            return new EnumType(nameHint, values, doc);
        }

        switch (type)
        {
            case "string":
                var format = node.TryGetProperty("format", out var f) && f.ValueKind == JsonValueKind.String ? f.GetString() : null;
                return new ScalarType(format switch { "uuid" => ScalarKind.Uuid, "date-time" => ScalarKind.DateTime, _ => ScalarKind.String });
            case "boolean": return new ScalarType(ScalarKind.Boolean);
            case "number": return new ScalarType(ScalarKind.Number);
            case "integer": return new ScalarType(FitsInt32(node) ? ScalarKind.Int32 : ScalarKind.Int64);
            case "array":
                if (!node.TryGetProperty("items", out var items)) { errors.Add(new("unsupported-array", pointer, "An array needs \"items\" so the element type is known.")); return null; }
                var item = ReadNode(items, $"{pointer}/items", nameHint + "Item", errors, out var itemNullable);
                if (itemNullable) { errors.Add(new("unsupported-type", $"{pointer}/items/type", "Nullable array elements are not supported.")); return null; }
                return item is null ? null : new ArrayType(item);
            default: return ReadObject(node, pointer, nameHint, doc, errors);
        }
    }

    private static bool FitsInt32(JsonElement node) =>
        node.TryGetProperty("minimum", out var lo) && lo.TryGetInt32(out _) && node.TryGetProperty("maximum", out var hi) && hi.TryGetInt32(out _);

    private static TypeModel? ReadObject(JsonElement node, string pointer, string name, string? doc, List<GenError> errors)
    {
        var before = errors.Count;
        var allowsExtra = true;
        if (node.TryGetProperty("additionalProperties", out var ap))
        {
            if (ap.ValueKind is JsonValueKind.True) allowsExtra = true;
            else if (ap.ValueKind is JsonValueKind.False) allowsExtra = false;
            else errors.Add(new("unsupported-additional-properties", $"{pointer}/additionalProperties", "Only true or false is supported; a schema here would make a typed map."));
        }
        if (!node.TryGetProperty("properties", out var props) || props.ValueKind != JsonValueKind.Object)
        {
            if (!(node.TryGetProperty("properties", out _)) && !allowsExtra)
                return new ObjectType(name, doc, false, []);
            errors.Add(new("unsupported-object", pointer, "An object needs \"properties\" (a free-form object or a map has no fixed shape to generate)."));
            return null;
        }

        var required = new HashSet<string>(StringComparer.Ordinal);
        if (node.TryGetProperty("required", out var req))
        {
            if (req.ValueKind != JsonValueKind.Array || req.EnumerateArray().Any(r => r.ValueKind != JsonValueKind.String))
                errors.Add(new("unsupported-required", $"{pointer}/required", "\"required\" must be an array of strings."));
            else foreach (var r in req.EnumerateArray()) required.Add(r.GetString()!);
        }
        foreach (var r in required.Where(r => !props.TryGetProperty(r, out _)).OrderBy(r => r, StringComparer.Ordinal))
            errors.Add(new("unsupported-required", $"{pointer}/required", $"'{r}' is required but not listed under \"properties\", so it has no type."));

        var list = new List<PropertyModel>();
        foreach (var p in props.EnumerateObject())
        {
            var t = ReadNode(p.Value, $"{pointer}/properties/{Escape(p.Name)}", name + Naming.Pascal(p.Name), errors, out var nullable);
            if (t is null) continue;
            var pdoc = p.Value.TryGetProperty("description", out var d) && d.ValueKind == JsonValueKind.String ? d.GetString() : null;
            list.Add(new PropertyModel(p.Name, t, required.Contains(p.Name), nullable, pdoc));
        }
        return errors.Count > before ? null : new ObjectType(name, doc, allowsExtra, list);
    }
}
