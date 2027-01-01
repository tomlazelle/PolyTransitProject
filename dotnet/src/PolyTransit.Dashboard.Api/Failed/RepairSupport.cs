using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace PolyTransit.Dashboard.Api.Failed;

/// <summary>One changed place in a payload, as text. Values are cut at <see cref="RepairDiff.MaxValueChars"/>: a diff is for a person to read, not to rebuild the message from.</summary>
public sealed record DiffEntry(string Path, string Kind, string? Before, string? After);

/// <summary>What changed between two payloads, by JSON path.</summary>
public sealed record DiffResult(IReadOnlyList<DiffEntry> Entries, bool Truncated);

public static class RepairDiff
{
    public const int MaxEntries = 500;
    public const int MaxValueChars = 2000;
    public const int MaxDepth = 64;

    private static readonly Regex Simple = new(@"^[A-Za-z_][A-Za-z0-9_]*\z", RegexOptions.Compiled);
    private static readonly JsonSerializerOptions Compact = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    public static DiffResult Between(JsonNode? before, JsonNode? after)
    {
        var entries = new List<DiffEntry>();
        var truncated = false;
        Walk("$", before, after, entries, ref truncated, 0);
        return new DiffResult(entries, truncated);
    }

    private static void Walk(string path, JsonNode? before, JsonNode? after, List<DiffEntry> entries, ref bool truncated, int depth)
    {
        if (truncated) return;
        if (before is JsonObject bo && after is JsonObject ao && depth < MaxDepth)
        {
            foreach (var key in bo.Select(p => p.Key).Union(ao.Select(p => p.Key)).Order(StringComparer.Ordinal))
            {
                var has = bo.ContainsKey(key);
                var hasAfter = ao.ContainsKey(key);
                Walk(Child(path, key), has ? bo[key] : null, hasAfter ? ao[key] : null, entries, ref truncated, depth + 1, has, hasAfter);
                if (truncated) return;
            }
            return;
        }
        if (before is JsonArray ba && after is JsonArray aa && depth < MaxDepth)
        {
            for (var i = 0; i < Math.Max(ba.Count, aa.Count); i++)
            {
                Walk($"{path}[{i}]", i < ba.Count ? ba[i] : null, i < aa.Count ? aa[i] : null, entries, ref truncated, depth + 1, i < ba.Count, i < aa.Count);
                if (truncated) return;
            }
            return;
        }
        Walk(path, before, after, entries, ref truncated, depth, true, true);
    }

    private static void Walk(string path, JsonNode? before, JsonNode? after, List<DiffEntry> entries, ref bool truncated, int depth, bool hadBefore, bool hadAfter)
    {
        if (truncated) return;
        if (hadBefore && hadAfter && depth < MaxDepth && (before is JsonObject && after is JsonObject || before is JsonArray && after is JsonArray)) { Walk(path, before, after, entries, ref truncated, depth); return; }
        if (hadBefore && hadAfter && Text(before) == Text(after)) return;
        if (entries.Count >= MaxEntries) { truncated = true; return; }
        entries.Add(new DiffEntry(path, !hadBefore ? "added" : !hadAfter ? "removed" : "changed", hadBefore ? Cut(Text(before)) : null, hadAfter ? Cut(Text(after)) : null));
    }

    private static string Child(string path, string key) => Simple.IsMatch(key) ? $"{path}.{key}" : $"{path}[{JsonSerializer.Serialize(key, Compact)}]";

    private static string Text(JsonNode? node) => node is null ? "null" : node.ToJsonString(Compact);

    private static string Cut(string text) => text.Length <= MaxValueChars ? text : text[..MaxValueChars] + "…";
}

/// <summary>What restoring redacted values found: how many markers stand where the original was not redacted, and the real values that were put back (so that nothing quoting them is shown).</summary>
public sealed record RestoreResult(JsonNode? Payload, int Strays, IReadOnlyList<string> Hidden);

/// <summary>
/// A payload the operator sees has its sensitive values replaced by <c>[redacted]</c>. Editing that copy must not send the marker: wherever the edited payload still says <c>[redacted]</c> exactly where the original was redacted
/// (the same property, the same position in a list of the same length), the original value is put back. A value the operator typed over the marker is theirs and is kept. A marker anywhere else is a <b>stray</b>: an item moved or
/// removed in a list, a property that did not exist, a marker typed by hand. The host cannot know what it stood for, so the repair is refused.
/// </summary>
public static class RedactionRestore
{
    public static RestoreResult Apply(JsonNode? original, JsonNode? redactedOriginal, JsonNode? edited)
    {
        var strays = 0;
        var hidden = new List<string>();
        var result = Walk(original, redactedOriginal, edited, ref strays, hidden, 0);
        return new RestoreResult(result, strays, hidden);
    }

    private static JsonNode? Walk(JsonNode? original, JsonNode? redactedOriginal, JsonNode? edited, ref int strays, List<string> hidden, int depth)
    {
        if (edited is JsonValue v && IsMarker(v))
        {
            if (redactedOriginal is JsonValue rv && IsMarker(rv))
            {
                Collect(original, hidden);   // a JSON null has no node: it is restored as null
                return original?.DeepClone();
            }
            strays++;
            return edited;
        }
        if (depth >= RepairDiff.MaxDepth) { strays += Count(edited); return edited; }
        if (edited is JsonObject eo)
        {
            var aligned = original is JsonObject && redactedOriginal is JsonObject;
            var oo = original as JsonObject;
            var ro = redactedOriginal as JsonObject;
            foreach (var key in eo.Select(p => p.Key).ToList())
            {
                if (!aligned || !oo!.ContainsKey(key) || !ro!.ContainsKey(key)) { strays += Count(eo[key]); continue; }
                var restored = Walk(oo[key], ro[key], eo[key], ref strays, hidden, depth + 1);
                if (!ReferenceEquals(restored, eo[key])) eo[key] = restored;
            }
        }
        else if (edited is JsonArray ea)
        {
            var aligned = original is JsonArray oa0 && redactedOriginal is JsonArray ra0 && oa0.Count == ea.Count && ra0.Count == ea.Count;
            for (var i = 0; i < ea.Count; i++)
            {
                if (!aligned) { strays += Count(ea[i]); continue; }
                var restored = Walk(((JsonArray)original!)[i], ((JsonArray)redactedOriginal!)[i], ea[i], ref strays, hidden, depth + 1);
                if (!ReferenceEquals(restored, ea[i])) ea[i] = restored;
            }
        }
        return edited;
    }

    /// <summary>Every marker in a subtree that has no counterpart to take its value from.</summary>
    private static int Count(JsonNode? node) => node switch
    {
        JsonValue v => IsMarker(v) ? 1 : 0,
        JsonObject o => o.Sum(p => Count(p.Value)),
        JsonArray a => a.Sum(Count),
        _ => 0,
    };

    /// <summary>Every scalar of a restored subtree, as text, so that an error quoting one can be recognised.</summary>
    private static void Collect(JsonNode? node, List<string> into)
    {
        switch (node)
        {
            case JsonValue v: into.Add(v.TryGetValue<string>(out var s) ? s : v.ToJsonString()); break;
            case JsonObject o: foreach (var p in o) Collect(p.Value, into); break;
            case JsonArray a: foreach (var i in a) Collect(i, into); break;
        }
    }

    private static bool IsMarker(JsonValue value) => value.TryGetValue<string>(out var s) && s == PayloadRedactor.Replacement;
}

/// <summary>What a repair answered, kept so that sending the same submission again returns it instead of sending twice.</summary>
public sealed record RepairAnswer(int Status, string Json);

/// <summary>
/// The idempotency ledger (US-014, AC 9): one entry per submission, by who sent it and the key they chose. A second request with the same key gets the first one's answer, also while the first is still running;
/// the same key with different content is refused. Only an answer for a message that was sent (or may have been) is kept: a refusal before the send frees the key so that the operator can fix the edit and try again.
/// It lives in this process's memory, like the replay runs: one host instance, a restart forgets it (the deterministic new message id still makes a repeat harmless to consumers that deduplicate).
/// </summary>
public sealed class RepairLedger(TimeProvider clock)
{
    public const int MaxEntries = 1000;
    public static readonly TimeSpan KeepFor = TimeSpan.FromHours(1);

    private readonly object _gate = new();
    private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);

    public sealed class Entry(string key, string fingerprint, DateTimeOffset at)
    {
        private readonly TaskCompletionSource<RepairAnswer> _answer = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal string Key { get; } = key;
        public string Fingerprint { get; } = fingerprint;
        public DateTimeOffset StartedAt { get; } = at;
        public DateTimeOffset? KeptUntil { get; internal set; }
        public Task<RepairAnswer> Answer => _answer.Task;
        internal void Set(RepairAnswer answer) => _answer.TrySetResult(answer);
    }

    public enum Start { New, Existing, Full }

    public static string KeyOf(string owner, string environment, string provider, string destination, string originalMessageId, string idempotencyKey) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\n', owner, environment, provider, destination, originalMessageId, idempotencyKey))));

    public (Start Result, Entry? Entry) Begin(string key, string fingerprint)
    {
        lock (_gate)
        {
            var now = clock.GetUtcNow();
            foreach (var expired in _entries.Where(e => e.Value.KeptUntil is { } until && until <= now).Select(e => e.Key).ToList()) _entries.Remove(expired);
            if (_entries.TryGetValue(key, out var existing)) return (Start.Existing, existing);
            if (_entries.Count >= MaxEntries) return (Start.Full, null);
            var entry = new Entry(key, fingerprint, now);
            _entries[key] = entry;
            return (Start.New, entry);
        }
    }

    /// <summary>The message was sent (or may have been): the answer is kept and given to anyone who repeats the submission.</summary>
    public void Complete(Entry entry, RepairAnswer answer)
    {
        lock (_gate) entry.KeptUntil = clock.GetUtcNow() + KeepFor;
        entry.Set(answer);
    }

    /// <summary>Nothing was sent: whoever waited gets the refusal, and the key is free again.</summary>
    public void Abandon(Entry entry, RepairAnswer answer)
    {
        lock (_gate) { if (_entries.TryGetValue(entry.Key, out var current) && ReferenceEquals(current, entry)) _entries.Remove(entry.Key); }
        entry.Set(answer);
    }
}
