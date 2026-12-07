using System.Text.Json;
using PolyTransit.Contracts;
using PolyTransit.Messages;

namespace PolyTransit.Client.Consuming;

/// <summary>A parsed envelope whose payload is still raw JSON text (validated before any typed deserialization).</summary>
public sealed record ParsedEnvelope(
    Guid MessageId,
    ContractIdentity Contract,
    DateTimeOffset Timestamp,
    string? CorrelationId,
    string? CausationId,
    string Source,
    ReadOnlyMemory<byte> PayloadBytes);

public sealed record EnvelopeReadResult(ParsedEnvelope? Envelope, string? Reason, IReadOnlyCollection<ValidationError>? Errors)
{
    public bool IsValid => Envelope is not null;
}

/// <summary>Reads the language-neutral envelope (protocol v1) tolerantly: unknown extra fields are ignored.</summary>
public static class EnvelopeReader
{
    public static EnvelopeReadResult Read(ReadOnlyMemory<byte> body, IReadOnlyDictionary<string, string> headers)
    {
        // 1. protocol version (header)
        if (!headers.TryGetValue(MessageHeaders.ProtocolVersion, out var protocol))
            return Fail("Protocol failure: missing protocol version header.", MessageHeaders.ProtocolVersion, "header is required");
        if (protocol != MessageEnvelope.ProtocolVersion.ToString())
            return Fail($"Protocol failure: unsupported messaging protocol version '{protocol}'.",
                MessageHeaders.ProtocolVersion, $"expected {MessageEnvelope.ProtocolVersion}");

        // 2. envelope
        JsonDocument doc;
        try { doc = JsonDocument.Parse(body); }
        catch (JsonException ex) { return Fail("Protocol failure: body is not valid JSON.", "$", ex.Message); }

        using (doc)
        {
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
                return Fail("Protocol failure: envelope must be a JSON object.", "$", "expected object");

            var errors = new List<ValidationError>();
            var messageId = default(Guid);
            var timestamp = default(DateTimeOffset);

            var messageIdOk = TryGuid(root, "messageId", errors, out messageId);
            var type = RequiredString(root, "messageType", errors);
            var version = RequiredString(root, "contractVersion", errors);
            var tsOk = TryTimestamp(root, "timestamp", errors, out timestamp);
            var source = RequiredString(root, "source", errors);
            var correlation = OptionalString(root, "correlationId", errors);
            var causation = OptionalString(root, "causationId", errors);
            if (!root.TryGetProperty("payload", out var payload))
                errors.Add(new ValidationError("$.payload", "required property missing"));

            ContractIdentity? contract = null;
            if (type is not null && version is not null)
            {
                try { contract = new ContractIdentity(type, version); }
                catch (ArgumentException ex) { errors.Add(new ValidationError("$.messageType", ex.Message)); }
            }

            if (errors.Count > 0 || !messageIdOk || !tsOk || contract is null || source is null)
                return new EnvelopeReadResult(null, "Protocol failure: malformed envelope.", errors);

            return new EnvelopeReadResult(
                new ParsedEnvelope(messageId, contract, timestamp, correlation, causation, source,
                    System.Text.Encoding.UTF8.GetBytes(payload.GetRawText())),
                null, null);
        }
    }

    private static EnvelopeReadResult Fail(string reason, string path, string message) =>
        new(null, reason, [new ValidationError(path, message)]);

    private static bool TryGuid(JsonElement root, string name, List<ValidationError> errors, out Guid value)
    {
        value = default;
        var s = RequiredString(root, name, errors);
        if (s is null) return false;
        if (Guid.TryParse(s, out value)) return true;
        errors.Add(new ValidationError($"$.{name}", "expected UUID"));
        return false;
    }

    private static bool TryTimestamp(JsonElement root, string name, List<ValidationError> errors, out DateTimeOffset value)
    {
        value = default;
        var s = RequiredString(root, name, errors);
        if (s is null) return false;
        if (DateTimeOffset.TryParse(s, System.Globalization.CultureInfo.InvariantCulture,
                System.Globalization.DateTimeStyles.RoundtripKind, out value)) return true;
        errors.Add(new ValidationError($"$.{name}", "expected ISO-8601 date-time"));
        return false;
    }

    private static string? RequiredString(JsonElement root, string name, List<ValidationError> errors)
    {
        if (!root.TryGetProperty(name, out var el))
        {
            errors.Add(new ValidationError($"$.{name}", "required property missing"));
            return null;
        }
        if (el.ValueKind != JsonValueKind.String || string.IsNullOrWhiteSpace(el.GetString()))
        {
            errors.Add(new ValidationError($"$.{name}", "expected non-empty string"));
            return null;
        }
        return el.GetString();
    }

    private static string? OptionalString(JsonElement root, string name, List<ValidationError> errors)
    {
        if (!root.TryGetProperty(name, out var el) || el.ValueKind == JsonValueKind.Null) return null;
        if (el.ValueKind == JsonValueKind.String) return el.GetString();
        errors.Add(new ValidationError($"$.{name}", "expected string or null"));
        return null;
    }
}
