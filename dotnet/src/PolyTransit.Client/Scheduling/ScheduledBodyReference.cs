using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using PolyTransit.Scheduling;

namespace PolyTransit.Client.Scheduling;

/// <summary>
/// The small document a provider keeps in place of a large body: which store holds it, under which key, and how to check it came back intact.
/// A canonical envelope never starts with this property, so a reference is recognised by its first bytes alone.
/// </summary>
internal static class ScheduledBodyReference
{
    private static readonly byte[] Prefix = Encoding.UTF8.GetBytes("{\"polytransit.bodyRef\":1,");

    public static byte[] Create(string store, string key, ReadOnlyMemory<byte> body) =>
        JsonSerializer.SerializeToUtf8Bytes(new Dictionary<string, object>
        {
            ["polytransit.bodyRef"] = 1, ["store"] = store, ["key"] = key, ["size"] = body.Length,
            ["sha256"] = Convert.ToHexString(SHA256.HashData(body.Span)).ToLowerInvariant(),
        });

    public static bool IsReference(ReadOnlySpan<byte> body) => body.StartsWith(Prefix);

    public static (string Store, string Key, long Size, string Sha256) Parse(ReadOnlySpan<byte> body)
    {
        try
        {
            using var doc = JsonDocument.Parse(body.ToArray());
            var r = doc.RootElement;
            var store = r.GetProperty("store").GetString();
            var key = r.GetProperty("key").GetString();
            var hash = r.GetProperty("sha256").GetString();
            if (string.IsNullOrEmpty(store) || string.IsNullOrEmpty(key) || string.IsNullOrEmpty(hash))
                throw new ScheduledBodyUnavailableException("The stored body reference is incomplete.");
            return (store, key, r.GetProperty("size").GetInt64(), hash);
        }
        catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException or FormatException)
        {
            throw new ScheduledBodyUnavailableException("The stored body reference is malformed.", ex);
        }
    }
}
