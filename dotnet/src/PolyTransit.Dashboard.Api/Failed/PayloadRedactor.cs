using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace PolyTransit.Dashboard.Api.Failed;

/// <summary>
/// One configured sensitive path, such as <c>$.card.number</c> or <c>$.items[*].secret</c>. Segments are property names (matched without regard to case, so <c>Card</c> and <c>card</c> are both caught)
/// or <c>*</c> (any property or array element); <c>[*]</c> after a name, or on its own at the root, selects array elements. A name segment reaching an array applies to every element, so <c>$.items.secret</c> and <c>$.items[*].secret</c> mean the same.
/// </summary>
public sealed class RedactionPath
{
    // A property name is anything but the characters that structure a path (dots, brackets and the wildcard) and control characters, so "$secret", "card number" and non-ASCII names can be written.
    private static readonly Regex Name = new(@"^[^.\[\]*\p{Cc}]{1,64}\z", RegexOptions.Compiled);

    private RedactionPath(string text, string[] segments)
    {
        Text = text;
        Segments = segments;
    }

    public string Text { get; }

    internal string[] Segments { get; }

    public static bool TryParse(string? text, out RedactionPath? path, out string error)
    {
        path = null;
        error = "";
        if (string.IsNullOrWhiteSpace(text) || text.Length > 256) { error = "is empty or too long"; return false; }
        var rest = text.Trim();
        if (rest == "$") { error = "names no property (it would redact the whole payload)"; return false; }
        if (rest.StartsWith("$.", StringComparison.Ordinal)) rest = rest[2..];
        else if (rest.StartsWith("$[", StringComparison.Ordinal)) rest = rest[1..];   // "$[*].x": the root is an array
        var segments = new List<string>();
        foreach (var part in rest.Split('.'))
        {
            // "name", "*", "name[*]", "[*]" and "name[*][*]": a name (optional) followed by any number of array wildcards.
            var name = part;
            var arrays = 0;
            while (name.EndsWith("[*]", StringComparison.Ordinal)) { name = name[..^3]; arrays++; }
            if (name == "*") { if (arrays > 0) { error = "may not put [*] after *"; return false; } segments.Add("*"); continue; }
            if (name.Length == 0 && arrays == 0) { error = "has an empty segment"; return false; }
            if (name.Length > 0 && !Name.IsMatch(name)) { error = "has a property name that is empty, too long or holds a dot, bracket, '*' or control character"; return false; }
            if (name.Length > 0) segments.Add(name);
            for (var i = 0; i < arrays; i++) segments.Add("*");
        }
        if (segments.Count > 20) { error = "has more than 20 segments"; return false; }
        path = new RedactionPath(text.Trim(), [.. segments]);
        return true;
    }
}

/// <summary>What redacting one text found: the text to show (null when it must be withheld), how many values were replaced, and why it was withheld.</summary>
public sealed record RedactionOutcome(string? Text, int Redactions, bool Withheld);

/// <summary>
/// Replaces the values at configured JSON paths with <c>[redacted]</c> on the server, so the browser never receives the original. A payload that cannot be parsed cannot be checked, so when any path is configured it is
/// withheld rather than shown unredacted. With no path configured nothing is changed.
/// </summary>
public sealed class PayloadRedactor(IReadOnlyList<RedactionPath> paths)
{
    public const string Replacement = "[redacted]";
    private const int MaxDepth = 64;

    private static readonly JsonSerializerOptions Compact = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
    private static readonly JsonSerializerOptions Pretty = new() { WriteIndented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    public static PayloadRedactor None { get; } = new([]);

    public bool Configured => paths.Count > 0;

    public int PathCount => paths.Count;

    /// <summary>The payload as it may be shown.</summary>
    public RedactionOutcome RedactPayload(string payload)
    {
        if (!Configured) return new RedactionOutcome(payload, 0, false);
        return TryRedact(payload, indent: true, out var text, out var count) ? new RedactionOutcome(text, count, false) : new RedactionOutcome(null, 0, true);
    }

    /// <summary>
    /// Diagnostics can quote values from the message. Diagnostics that are JSON are redacted like a payload; free text cannot be checked against JSON paths and is returned as it is (the paths describe JSON, and
    /// failure reasons are written by the consumers: they must not put secrets in them).
    /// </summary>
    public string? RedactDiagnostics(string? diagnostics)
    {
        if (diagnostics is null || !Configured) return diagnostics;
        var trimmed = diagnostics.TrimStart();
        if (trimmed.Length == 0 || (trimmed[0] != '{' && trimmed[0] != '[')) return diagnostics;
        return TryRedact(diagnostics, indent: false, out var text, out _) ? text : "[diagnostics withheld: they could not be checked against the redaction rules]";
    }

    private bool TryRedact(string json, bool indent, out string text, out int count)
    {
        text = "";
        count = 0;
        // Everything that touches the parsed tree is inside the try: the tree is built lazily, so a duplicate property name is only noticed when an object is first walked.
        // A payload with two properties of the same name cannot be redacted with confidence (readers disagree about which one counts), so it is withheld.
        try
        {
            var root = JsonNode.Parse(json, new JsonNodeOptions { PropertyNameCaseInsensitive = false }, new JsonDocumentOptions { MaxDepth = MaxDepth });
            if (root is null) return false;
            var redactions = 0;
            foreach (var path in paths) redactions += Apply(root, path.Segments, 0);
            text = indent ? root.ToJsonString(Pretty) : root.ToJsonString(Compact);
            count = redactions;
            return true;
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException or InvalidOperationException) { return false; }
    }

    private static int Apply(JsonNode node, string[] segments, int index)
    {
        var last = index == segments.Length - 1;
        var segment = segments[index];
        var count = 0;
        switch (node)
        {
            case JsonArray array:
                // "*" selects the elements themselves; a name goes through the array to what it holds.
                for (var i = 0; i < array.Count; i++)
                {
                    if (segment == "*")
                    {
                        if (last) { array[i] = JsonValue.Create(Replacement); count++; }
                        else if (array[i] is { } element) count += Apply(element, segments, index + 1);
                    }
                    else if (array[i] is { } element) count += Apply(element, segments, index);
                }
                break;
            case JsonObject obj:
                foreach (var name in obj.Select(p => p.Key).ToList())
                {
                    if (segment != "*" && !string.Equals(name, segment, StringComparison.OrdinalIgnoreCase)) continue;
                    if (last) { obj[name] = JsonValue.Create(Replacement); count++; }
                    else if (obj[name] is { } child) count += Apply(child, segments, index + 1);
                }
                break;
        }
        return count;
    }
}
