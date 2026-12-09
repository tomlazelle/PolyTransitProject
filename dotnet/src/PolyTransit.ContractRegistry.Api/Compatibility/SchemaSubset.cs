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
        "$schema", "$id", "$comment", "title", "description", "examples", "default", "deprecated", "readOnly", "writeOnly",
    };

    private static readonly HashSet<string> Supported = new(StringComparer.Ordinal)
    {
        "type", "enum", "const", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf",
        "minLength", "maxLength", "pattern", "format", "properties", "required", "additionalProperties",
        "minProperties", "maxProperties", "items", "minItems", "maxItems", "uniqueItems",
    };

    private readonly List<CompatibilityFinding> _findings = [];

    // True while inside a schema (or an ancestor) whose constraints this analysis cannot fully evaluate: a counterexample
    // found there might be excluded by something unseen, so a would-be proof of incompatibility is downgraded.
    private bool _uncertain;

    /// <summary>Findings showing A is not provably a subset of B. Empty means it is.</summary>
    public static IReadOnlyList<CompatibilityFinding> Check(
        JsonElement a, JsonElement b, string aName, string bName, string direction)
    {
        var checker = new SchemaSubset(aName, bName, direction);
        checker.Node(a, b, "");
        return checker._findings;
    }

    private void Add(string path, string code, CompatibilityVerdict verdict, string message)
    {
        if (_uncertain && verdict == CompatibilityVerdict.Incompatible)
        {
            verdict = CompatibilityVerdict.Indeterminate;
            message += " (other constraints on the previous side may still exclude it; not provable here)";
        }
        _findings.Add(new CompatibilityFinding(direction, path, code, verdict, message));
    }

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
            Add(path, "schema-forbidden",
                HasUnsupported(a) ? CompatibilityVerdict.Indeterminate : CompatibilityVerdict.Incompatible,
                $"{bName} allows no value here, but {aName} does.");
            return;
        }
        if (!IsObject(a) && a.ValueKind != JsonValueKind.True) return;
        if (!IsObject(b)) return;
        if (a.ValueKind == JsonValueKind.True) a = JsonDocument.Parse("{}").RootElement;
        if (JsonEquals(a, b)) return;

        var aValues = Values(a);
        var aTypes = Types(a, aValues);
        var unsupported = HasUnsupported(a) || HasUnsupported(b);

        // Whatever A also constrains beyond what this analysis models may exclude a counterexample.
        var inherited = _uncertain;
        _uncertain = inherited || HasUnsupported(a) || aValues is not null || Has(a, "pattern", out _) || Has(a, "format", out _);
        var imprecise = _imprecise;
        _imprecise = false;
        try
        {
            TypeCheck(a, b, path, aTypes);
            if (May(aTypes, "number", "integer")) Numbers(a, b, path);
            if (May(aTypes, "string")) StringKeywords(a, b, path);
            if (May(aTypes, "object")) ObjectKeywords(a, b, path);
            if (May(aTypes, "array")) ArrayKeywords(a, b, path);
        }
        finally { _uncertain = inherited; }

        EnumCheck(a, b, path, aValues, aTypes, inherited);

        if (_imprecise)
            Add(path, "number-out-of-range", CompatibilityVerdict.Indeterminate,
                "A numeric keyword is outside the exactly comparable range (decimal); compatibility cannot be decided.");
        _imprecise = imprecise;

        // Keywords outside the supported subset: identical text is not enough, because their meaning depends on sibling
        // keywords (unevaluatedProperties, prefixItems/items, $ref and $defs, ...). Any such node that differs is undecided.
        if (unsupported)
        {
            var names = a.EnumerateObject().Concat(b.EnumerateObject())
                .Select(x => x.Name).Where(n => !Supported.Contains(n) && !Annotations.Contains(n)).Distinct().Order().ToList();
            Add(path, "unsupported-keyword", CompatibilityVerdict.Indeterminate,
                $"{string.Join(", ", names.Select(n => $"'{n}'"))} is outside the supported JSON Schema subset and this schema changed; compatibility cannot be decided.");
        }
    }

    private bool _imprecise;

    private static bool May(HashSet<string>? types, params string[] kinds) =>
        types is null || kinds.Any(types.Contains);

    // ---- type / enum / const ----

    private static List<JsonElement>? Values(JsonElement e)
    {
        var hasEnum = Has(e, "enum", out var en) && en.ValueKind == JsonValueKind.Array;
        if (Has(e, "const", out var c))
            return hasEnum && !en.EnumerateArray().Any(x => JsonEquals(x, c)) ? [] : [c]; // const and enum both apply
        return hasEnum ? en.EnumerateArray().ToList() : null;
    }

    private static string KindOf(JsonElement v) => v.ValueKind switch
    {
        JsonValueKind.String => "string",
        JsonValueKind.Number => v.TryGetDecimal(out var d) ? (d % 1 == 0 ? "integer" : "number") : (v.TryGetInt64(out _) ? "integer" : "number"),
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

    private void TypeCheck(JsonElement a, JsonElement b, string path, HashSet<string>? aTypes)
    {
        if (!Has(b, "type", out _)) return;
        var bTypes = Types(b, null)!;
        if (aTypes is null)
        {
            Add(path, "type-narrowed", CompatibilityVerdict.Incompatible,
                $"{aName} accepts any type, but {bName} only accepts {string.Join("|", bTypes.Order())}.");
            return;
        }
        var extra = aTypes.Where(t => !Fits(t, bTypes)).Order().ToList();
        if (extra.Count > 0)
            Add(path, "type-narrowed", CompatibilityVerdict.Incompatible,
                $"{aName} accepts type {string.Join("|", extra)}, which {bName} does not.");
    }

    private void EnumCheck(JsonElement a, JsonElement b, string path, List<JsonElement>? aValues, HashSet<string>? aTypes, bool inherited)
    {
        var bValues = Values(b);
        if (bValues is null) return;
        // Only type, enum/const and annotations constrain A: then every listed value of the right type is really allowed.
        var certain = !inherited && !HasUnsupported(a)
            && a.EnumerateObject().All(x => x.Name is "type" or "enum" or "const" || Annotations.Contains(x.Name));
        var found = certain ? CompatibilityVerdict.Incompatible : CompatibilityVerdict.Indeterminate;
        if (aValues is null)
        {
            Add(path, "enum-added", found,
                $"{bName} restricts the value to {Show(bValues)}, but {aName} allows other values.");
            return;
        }
        var missing = aValues.Where(v => (aTypes is null || Fits(KindOf(v), aTypes)) && !bValues.Any(x => JsonEquals(v, x))).ToList();
        if (missing.Count > 0)
            Add(path, "enum-narrowed", found, $"{aName} allows {Show(missing)}, which {bName} does not.");
    }

    private static string Show(IEnumerable<JsonElement> values) => string.Join(", ", values.Select(v => v.GetRawText()));

    // ---- numbers, strings ----

    private decimal? Num(JsonElement e, string key)
    {
        if (!Has(e, key, out var v) || v.ValueKind != JsonValueKind.Number) return null;
        if (v.TryGetDecimal(out var d)) return d;
        _imprecise = true;
        return null;
    }

    /// <summary>Lower bound as (value, exclusive).</summary>
    private (decimal V, bool Excl)? Lower(JsonElement e)
    {
        (decimal, bool)? best = null;
        if (Num(e, "minimum") is { } m) best = (m, false);
        if (Num(e, "exclusiveMinimum") is { } x && (best is null || x >= best.Value.Item1)) best = (x, true);
        return best;
    }

    private (decimal V, bool Excl)? Upper(JsonElement e)
    {
        (decimal, bool)? best = null;
        if (Num(e, "maximum") is { } m) best = (m, false);
        if (Num(e, "exclusiveMaximum") is { } x && (best is null || x <= best.Value.Item1)) best = (x, true);
        return best;
    }

    private void Numbers(JsonElement a, JsonElement b, string path)
    {
        if (Lower(b) is { } bl)
        {
            var al = Lower(a);
            if (al is null || al.Value.V < bl.V || (al.Value.V == bl.V && bl.Excl && !al.Value.Excl))
                Add(path, "minimum-raised", CompatibilityVerdict.Incompatible,
                    $"{bName} requires a value {(bl.Excl ? ">" : ">=")} {bl.V}, but {aName} allows lower values.");
        }
        if (Upper(b) is { } bu)
        {
            var au = Upper(a);
            if (au is null || au.Value.V > bu.V || (au.Value.V == bu.V && bu.Excl && !au.Value.Excl))
                Add(path, "maximum-lowered", CompatibilityVerdict.Incompatible,
                    $"{bName} requires a value {(bu.Excl ? "<" : "<=")} {bu.V}, but {aName} allows higher values.");
        }
        if (Num(b, "multipleOf") is { } bm)
        {
            var am = Num(a, "multipleOf");
            if (am is null)
                Add(path, "multipleOf-added", CompatibilityVerdict.Incompatible, $"{bName} requires a multiple of {bm}, but {aName} does not.");
            else if (am != bm)
                Add(path, "multipleOf-changed", CompatibilityVerdict.Indeterminate, $"multipleOf changed from {am} to {bm}; not decided.");
        }
    }

    private void StringKeywords(JsonElement a, JsonElement b, string path)
    {
        Bound(a, b, "minLength", path, atLeast: true, "string length");
        Bound(a, b, "maxLength", path, atLeast: false, "string length");
        if (Has(b, "pattern", out var bp) && !(Has(a, "pattern", out var ap) && JsonEquals(ap, bp)))
            Add(path, "pattern-changed",
                Has(a, "pattern", out _) ? CompatibilityVerdict.Indeterminate : CompatibilityVerdict.Incompatible,
                Has(a, "pattern", out _)
                    ? "The pattern changed; regular-expression inclusion is not decided."
                    : $"{bName} adds a pattern that {aName} does not have.");
        if (Has(b, "format", out var bf) && !(Has(a, "format", out var af) && JsonEquals(af, bf)))
            Add(path, "format-changed",
                Has(a, "format", out _) ? CompatibilityVerdict.Indeterminate : CompatibilityVerdict.Incompatible,
                Has(a, "format", out _)
                    ? "The format changed; format inclusion is not decided."
                    : $"{bName} adds format '{bf}', which {aName} does not require.");
    }

    /// <summary>For minX the A bound must be >= B's; for maxX it must be &lt;= B's. A missing bound in A is looser.</summary>
    private void Bound(JsonElement a, JsonElement b, string key, string path, bool atLeast, string what)
    {
        if (Num(b, key) is not { } bv) return;
        var av = Num(a, key);
        var ok = av is { } x && (atLeast ? x >= bv : x <= bv);
        if (!ok)
            Add(path, atLeast ? $"{key}-raised" : $"{key}-lowered", CompatibilityVerdict.Incompatible,
                $"{bName} limits {what} ({key} {bv}), but {aName} {(av is null ? "does not" : $"allows {av}")}.");
    }

    // ---- objects, arrays ----

    private void ObjectKeywords(JsonElement a, JsonElement b, string path)
    {
        Bound(a, b, "minProperties", path, atLeast: true, "property count");
        Bound(a, b, "maxProperties", path, atLeast: false, "property count");

        var aRequired = Strings(a, "required");
        foreach (var r in Strings(b, "required").Where(r => !aRequired.Contains(r)))
            Add(path, "required-added", CompatibilityVerdict.Incompatible,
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
                Add(pointer, "property-removed", CompatibilityVerdict.Incompatible,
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

    private void ArrayKeywords(JsonElement a, JsonElement b, string path)
    {
        Bound(a, b, "minItems", path, atLeast: true, "item count");
        Bound(a, b, "maxItems", path, atLeast: false, "item count");
        if (Has(b, "uniqueItems", out var bu) && bu.ValueKind == JsonValueKind.True
            && !(Has(a, "uniqueItems", out var au) && au.ValueKind == JsonValueKind.True))
            Add(path, "uniqueItems-added", CompatibilityVerdict.Incompatible, $"{bName} requires unique items; {aName} does not.");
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
            case JsonValueKind.Number:
                return x.TryGetDecimal(out var dx) && y.TryGetDecimal(out var dy) ? dx == dy : x.GetRawText() == y.GetRawText();
            case JsonValueKind.String: return x.GetString() == y.GetString();
            default: return true;
        }
    }
}
