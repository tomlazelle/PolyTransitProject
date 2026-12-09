using System.Text.Json;

namespace PolyTransit.ContractRegistry.Api.Compatibility;

/// <summary>
/// Decides, conservatively, whether every instance valid under schema A is also valid under schema B ("A is a subset of B")
/// for a documented subset of JSON Schema 2020-12 (docs/compatibility.md). It is not a general proof procedure:
/// a difference it cannot reason about is reported <see cref="CompatibilityVerdict.Indeterminate"/>, never silently accepted.
/// </summary>
public sealed class SchemaSubset(string aName, string bName, string direction)
{
    private static readonly HashSet<string> Annotations = new(StringComparer.Ordinal)
    {
        "$schema", "$id", "$comment", "$defs", "title", "description", "examples", "default", "deprecated", "readOnly", "writeOnly",
    };

    private static readonly HashSet<string> Supported = new(StringComparer.Ordinal)
    {
        "type", "enum", "const", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf",
        "minLength", "maxLength", "pattern", "format", "properties", "required", "additionalProperties",
        "minProperties", "maxProperties", "items", "minItems", "maxItems", "uniqueItems",
    };

    private readonly List<CompatibilityFinding> _findings = [];

    /// <summary>Findings showing A is not provably a subset of B. Empty means it is.</summary>
    public static IReadOnlyList<CompatibilityFinding> Check(
        JsonElement a, JsonElement b, string aName, string bName, string direction)
    {
        var checker = new SchemaSubset(aName, bName, direction);
        checker.Node(a, b, "");
        return checker._findings;
    }

    private void Add(List<CompatibilityFinding> into, string path, string code, CompatibilityVerdict verdict, string message) =>
        into.Add(new CompatibilityFinding(direction, path, code, verdict, message));

    private static bool IsObject(JsonElement e) => e.ValueKind == JsonValueKind.Object;

    private static bool Has(JsonElement e, string key, out JsonElement value)
    {
        value = default;
        return IsObject(e) && e.TryGetProperty(key, out value);
    }

    private static bool HasUnsupported(JsonElement e) =>
        IsObject(e) && e.EnumerateObject().Any(p => !Supported.Contains(p.Name) && !Annotations.Contains(p.Name));

    private void Node(JsonElement a, JsonElement b, string path)
    {
        if (b.ValueKind == JsonValueKind.True || a.ValueKind == JsonValueKind.False) return;
        if (b.ValueKind == JsonValueKind.False)
        {
            Add(_findings, path, "schema-forbidden",
                HasUnsupported(a) ? CompatibilityVerdict.Indeterminate : CompatibilityVerdict.Incompatible,
                $"{bName} allows no value here, but {aName} does.");
            return;
        }
        if (!IsObject(a) && a.ValueKind != JsonValueKind.True) return;
        if (!IsObject(b)) return;
        if (a.ValueKind == JsonValueKind.True) a = JsonDocument.Parse("{}").RootElement;
        if (JsonEquals(a, b)) return;

        var local = new List<CompatibilityFinding>();
        var aValues = Values(a);
        var narrower = HasUnsupported(a) || aValues is not null; // A may exclude things this analysis cannot see

        TypeCheck(a, b, path, local, aValues);
        Numbers(a, b, path, local);
        StringKeywords(a, b, path, local);
        ObjectKeywords(a, b, path, local);
        ArrayKeywords(a, b, path, local);

        // A finding we could not be sure of must not look like a proven break.
        foreach (var f in local)
            _findings.Add(narrower && f.Verdict == CompatibilityVerdict.Incompatible
                ? f with { Verdict = CompatibilityVerdict.Indeterminate,
                           Message = f.Message + " (the previous constraints may still exclude it; not provable here)" }
                : f);

        EnumCheck(a, b, path, aValues);

        // Keywords outside the supported subset that B imposes and A does not impose identically.
        foreach (var p in b.EnumerateObject())
        {
            if (Supported.Contains(p.Name) || Annotations.Contains(p.Name)) continue;
            if (Has(a, p.Name, out var av) && JsonEquals(av, p.Value)) continue;
            Add(_findings, path, "unsupported-keyword", CompatibilityVerdict.Indeterminate,
                $"'{p.Name}' in {bName} is outside the supported JSON Schema subset and differs from {aName}; compatibility cannot be decided.");
        }
    }

    // ---- type / enum / const ----

    private static List<JsonElement>? Values(JsonElement e)
    {
        if (Has(e, "const", out var c)) return [c];
        if (Has(e, "enum", out var en) && en.ValueKind == JsonValueKind.Array) return en.EnumerateArray().ToList();
        return null;
    }

    private static string KindOf(JsonElement v) => v.ValueKind switch
    {
        JsonValueKind.String => "string",
        JsonValueKind.Number => v.TryGetInt64(out _) ? "integer" : (Math.Abs(v.GetDouble() % 1) < double.Epsilon ? "integer" : "number"),
        JsonValueKind.True or JsonValueKind.False => "boolean",
        JsonValueKind.Null => "null",
        JsonValueKind.Array => "array",
        _ => "object",
    };

    private static HashSet<string>? Types(JsonElement e, List<JsonElement>? values)
    {
        if (Has(e, "type", out var t))
        {
            var set = t.ValueKind == JsonValueKind.Array
                ? t.EnumerateArray().Select(x => x.GetString() ?? "").ToHashSet()
                : [t.GetString() ?? ""];
            return set;
        }
        return values?.Select(KindOf).ToHashSet();
    }

    private static bool Fits(string aType, HashSet<string> bTypes) =>
        bTypes.Contains(aType) || (aType == "integer" && bTypes.Contains("number"));

    private void TypeCheck(JsonElement a, JsonElement b, string path, List<CompatibilityFinding> into, List<JsonElement>? aValues)
    {
        if (!Has(b, "type", out _)) return;
        var bTypes = Types(b, null)!;
        var aTypes = Types(a, aValues);
        if (aTypes is null)
        {
            Add(into, path, "type-narrowed", CompatibilityVerdict.Incompatible,
                $"{aName} accepts any type, but {bName} only accepts {string.Join("|", bTypes.Order())}.");
            return;
        }
        var extra = aTypes.Where(t => !Fits(t, bTypes)).Order().ToList();
        if (extra.Count > 0)
            Add(into, path, "type-narrowed", CompatibilityVerdict.Incompatible,
                $"{aName} accepts type {string.Join("|", extra)}, which {bName} does not.");
    }

    private void EnumCheck(JsonElement a, JsonElement b, string path, List<JsonElement>? aValues)
    {
        var bValues = Values(b);
        if (bValues is null) return;
        if (aValues is null)
        {
            Add(_findings, path, "enum-added", CompatibilityVerdict.Incompatible,
                $"{bName} restricts the value to {Show(bValues)}, but {aName} allows other values.");
            return;
        }
        var missing = aValues.Where(v => !bValues.Any(x => JsonEquals(v, x))).ToList();
        if (missing.Count > 0)
            Add(_findings, path, "enum-narrowed", CompatibilityVerdict.Incompatible,
                $"{aName} allows {Show(missing)}, which {bName} does not.");
    }

    private static string Show(IEnumerable<JsonElement> values) => string.Join(", ", values.Select(v => v.GetRawText()));

    // ---- numbers, strings ----

    private static double? Num(JsonElement e, string key) =>
        Has(e, key, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : null;

    /// <summary>Lower bound as (value, exclusive).</summary>
    private static (double V, bool Excl)? Lower(JsonElement e)
    {
        (double, bool)? best = null;
        if (Num(e, "minimum") is { } m) best = (m, false);
        if (Num(e, "exclusiveMinimum") is { } x && (best is null || x >= best.Value.Item1)) best = (x, true);
        return best;
    }

    private static (double V, bool Excl)? Upper(JsonElement e)
    {
        (double, bool)? best = null;
        if (Num(e, "maximum") is { } m) best = (m, false);
        if (Num(e, "exclusiveMaximum") is { } x && (best is null || x <= best.Value.Item1)) best = (x, true);
        return best;
    }

    private void Numbers(JsonElement a, JsonElement b, string path, List<CompatibilityFinding> into)
    {
        if (Lower(b) is { } bl)
        {
            var al = Lower(a);
            if (al is null || al.Value.V < bl.V || (al.Value.V == bl.V && bl.Excl && !al.Value.Excl))
                Add(into, path, "minimum-raised", CompatibilityVerdict.Incompatible,
                    $"{bName} requires a value {(bl.Excl ? ">" : ">=")} {bl.V}, but {aName} allows lower values.");
        }
        if (Upper(b) is { } bu)
        {
            var au = Upper(a);
            if (au is null || au.Value.V > bu.V || (au.Value.V == bu.V && bu.Excl && !au.Value.Excl))
                Add(into, path, "maximum-lowered", CompatibilityVerdict.Incompatible,
                    $"{bName} requires a value {(bu.Excl ? "<" : "<=")} {bu.V}, but {aName} allows higher values.");
        }
        if (Num(b, "multipleOf") is { } bm)
        {
            var am = Num(a, "multipleOf");
            if (am is null)
                Add(into, path, "multipleOf-added", CompatibilityVerdict.Incompatible, $"{bName} requires a multiple of {bm}, but {aName} does not.");
            else if (am != bm)
                Add(into, path, "multipleOf-changed", CompatibilityVerdict.Indeterminate, $"multipleOf changed from {am} to {bm}; not decided.");
        }
    }

    private void StringKeywords(JsonElement a, JsonElement b, string path, List<CompatibilityFinding> into)
    {
        Bound(a, b, "minLength", path, into, atLeast: true, "string length");
        Bound(a, b, "maxLength", path, into, atLeast: false, "string length");
        if (Has(b, "pattern", out var bp) && !(Has(a, "pattern", out var ap) && JsonEquals(ap, bp)))
            Add(into, path, "pattern-changed",
                Has(a, "pattern", out _) ? CompatibilityVerdict.Indeterminate : CompatibilityVerdict.Incompatible,
                Has(a, "pattern", out _)
                    ? "The pattern changed; regular-expression inclusion is not decided."
                    : $"{bName} adds a pattern that {aName} does not have.");
        if (Has(b, "format", out var bf) && !(Has(a, "format", out var af) && JsonEquals(af, bf)))
            Add(into, path, "format-changed",
                Has(a, "format", out _) ? CompatibilityVerdict.Indeterminate : CompatibilityVerdict.Incompatible,
                Has(a, "format", out _)
                    ? "The format changed; format inclusion is not decided."
                    : $"{bName} adds format '{bf}', which {aName} does not require.");
    }

    /// <summary>For minX the A bound must be >= B's; for maxX it must be &lt;= B's. A missing bound in A is looser.</summary>
    private void Bound(JsonElement a, JsonElement b, string key, string path, List<CompatibilityFinding> into, bool atLeast, string what)
    {
        if (Num(b, key) is not { } bv) return;
        var av = Num(a, key);
        var ok = av is { } x && (atLeast ? x >= bv : x <= bv);
        if (!ok)
            Add(into, path, atLeast ? $"{key}-raised" : $"{key}-lowered", CompatibilityVerdict.Incompatible,
                $"{bName} limits {what} ({key} {bv}), but {aName} {(av is null ? "does not" : $"allows {av}")}.");
    }

    // ---- objects, arrays ----

    private void ObjectKeywords(JsonElement a, JsonElement b, string path, List<CompatibilityFinding> into)
    {
        Bound(a, b, "minProperties", path, into, atLeast: true, "property count");
        Bound(a, b, "maxProperties", path, into, atLeast: false, "property count");

        var aRequired = Strings(a, "required");
        foreach (var r in Strings(b, "required").Where(r => !aRequired.Contains(r)))
            Add(into, path, "required-added", CompatibilityVerdict.Incompatible,
                $"{bName} requires '{r}', but {aName} does not, so messages valid before can lack it.");

        var aProps = Props(a);
        var bProps = Props(b);
        var aAddl = Has(a, "additionalProperties", out var aa) ? aa : JsonTrue;
        var bAddl = Has(b, "additionalProperties", out var ba) ? ba : JsonTrue;

        foreach (var name in aProps.Keys.Union(bProps.Keys).Order(StringComparer.Ordinal))
        {
            var inA = aProps.TryGetValue(name, out var aSchema);
            var inB = bProps.TryGetValue(name, out var bSchema);
            if (!inA) aSchema = aAddl;
            if (!inB) bSchema = bAddl;
            var pointer = $"{path}/properties/{Escape(name)}";
            if (!inB && bSchema.ValueKind == JsonValueKind.False && aSchema.ValueKind != JsonValueKind.False)
            {
                Add(into, pointer, "property-removed", CompatibilityVerdict.Incompatible,
                    $"{aName} allows property '{name}', but {bName} forbids additional properties and no longer defines it.");
                continue;
            }
            Node(aSchema, bSchema, pointer);
        }

        // Properties neither side names fall under additionalProperties.
        if (!(aAddl.ValueKind == JsonValueKind.True && bAddl.ValueKind == JsonValueKind.True))
        {
            var unnamed = new SchemaSubset(aName, bName, direction);
            unnamed.Node(aAddl, bAddl, $"{path}/additionalProperties");
            foreach (var f in unnamed._findings)
                _findings.Add(f with { Code = f.Code == "schema-forbidden" ? "additionalProperties-narrowed" : f.Code });
        }
    }

    private void ArrayKeywords(JsonElement a, JsonElement b, string path, List<CompatibilityFinding> into)
    {
        Bound(a, b, "minItems", path, into, atLeast: true, "item count");
        Bound(a, b, "maxItems", path, into, atLeast: false, "item count");
        if (Has(b, "uniqueItems", out var bu) && bu.ValueKind == JsonValueKind.True
            && !(Has(a, "uniqueItems", out var au) && au.ValueKind == JsonValueKind.True))
            Add(into, path, "uniqueItems-added", CompatibilityVerdict.Incompatible, $"{bName} requires unique items; {aName} does not.");
        if (Has(b, "items", out var bi))
            Node(Has(a, "items", out var ai) ? ai : JsonTrue, bi, $"{path}/items");
    }

    // ---- helpers ----

    private static readonly JsonElement JsonTrue = JsonDocument.Parse("true").RootElement;

    private static List<string> Strings(JsonElement e, string key) =>
        Has(e, key, out var v) && v.ValueKind == JsonValueKind.Array
            ? v.EnumerateArray().Select(x => x.GetString() ?? "").ToList() : [];

    private static Dictionary<string, JsonElement> Props(JsonElement e) =>
        Has(e, "properties", out var v) && IsObject(v)
            ? v.EnumerateObject().ToDictionary(p => p.Name, p => p.Value) : [];

    private static string Escape(string s) => s.Replace("~", "~0").Replace("/", "~1");

    /// <summary>Structural JSON equality: object key order is irrelevant; numbers compare by value.</summary>
    public static bool JsonEquals(JsonElement x, JsonElement y)
    {
        if (x.ValueKind != y.ValueKind)
            return (x.ValueKind is JsonValueKind.True or JsonValueKind.False) && x.ValueKind == y.ValueKind;
        switch (x.ValueKind)
        {
            case JsonValueKind.Object:
                var xp = x.EnumerateObject().ToList();
                if (xp.Count != y.EnumerateObject().Count()) return false;
                return xp.All(p => y.TryGetProperty(p.Name, out var yv) && JsonEquals(p.Value, yv));
            case JsonValueKind.Array:
                var xa = x.EnumerateArray().ToList();
                var ya = y.EnumerateArray().ToList();
                return xa.Count == ya.Count && xa.Zip(ya).All(t => JsonEquals(t.First, t.Second));
            case JsonValueKind.Number: return x.GetDouble() == y.GetDouble();
            case JsonValueKind.String: return x.GetString() == y.GetString();
            default: return true;
        }
    }
}
