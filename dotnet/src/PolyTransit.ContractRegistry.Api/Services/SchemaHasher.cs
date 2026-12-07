using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PolyTransit.ContractRegistry.Api.Services;

/// <summary>SHA-256 over a canonical form: object keys sorted ordinally, no insignificant whitespace.</summary>
public static class SchemaHasher
{
    // Relaxed escaping keeps characters such as '+', '<' and non-ASCII letters literal, so the canonical text is what another
    // language would naturally produce. (Not full RFC 8785; the hash is an opaque content identity, see docs/protocol.md.)
    private static readonly JsonSerializerOptions Literal = new()
    {
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    public static string Hash(JsonElement schema)
    {
        var canonical = Canonicalize(JsonNode.Parse(schema.GetRawText()));
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes(canonical));
        return "sha256:" + Convert.ToHexStringLower(bytes);
    }

    private static string Canonicalize(JsonNode? node)
    {
        var sb = new StringBuilder();
        Write(node, sb);
        return sb.ToString();
    }

    private static void Write(JsonNode? node, StringBuilder sb)
    {
        switch (node)
        {
            case JsonObject obj:
                sb.Append('{');
                var first = true;
                foreach (var kv in obj.OrderBy(k => k.Key, StringComparer.Ordinal))
                {
                    if (!first) sb.Append(',');
                    first = false;
                    sb.Append(JsonSerializer.Serialize(kv.Key, Literal)).Append(':');
                    Write(kv.Value, sb);
                }
                sb.Append('}');
                break;
            case JsonArray arr:
                sb.Append('[');
                for (var i = 0; i < arr.Count; i++)
                {
                    if (i > 0) sb.Append(',');
                    Write(arr[i], sb);
                }
                sb.Append(']');
                break;
            case null:
                sb.Append("null");
                break;
            default:
                sb.Append(node.ToJsonString(Literal));
                break;
        }
    }
}
