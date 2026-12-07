using System.Text.Json;
using Json.Schema;
using PolyTransit.Contracts;

namespace PolyTransit.Client.Contracts;

/// <summary>JSON Schema (2020-12) implementation of <see cref="IMessageValidator"/>. The only place the library is used.</summary>
public sealed class JsonSchemaMessageValidator : IMessageValidator
{
    // format (uuid, date-time, ...) is asserted, not just annotated, so "format":"uuid" really rejects non-UUIDs.
    private static readonly EvaluationOptions Options = new()
    {
        OutputFormat = OutputFormat.List,
        RequireFormatValidation = true,
    };

    private static readonly HashSet<string> AggregateKeywords =
        ["properties", "patternProperties", "items", "prefixItems", "allOf", "$ref", "$dynamicRef", "dependentSchemas"];

    private readonly JsonSchema _schema;

    private JsonSchemaMessageValidator(JsonSchema schema) => _schema = schema;

    /// <exception cref="InvalidContractSchemaException">The document is not a usable JSON Schema.</exception>
    public static JsonSchemaMessageValidator Create(JsonElement schema)
    {
        try
        {
            if (schema.ValueKind is not (JsonValueKind.Object or JsonValueKind.True or JsonValueKind.False))
                throw new InvalidContractSchemaException("schema must be a JSON object.");

            var meta = MetaSchemas.Draft202012.Evaluate(schema, new EvaluationOptions { OutputFormat = OutputFormat.List });
            if (!meta.IsValid)
                throw new InvalidContractSchemaException("schema does not conform to the JSON Schema 2020-12 metaschema.");

            var validator = new JsonSchemaMessageValidator(JsonSchema.FromText(
                schema.GetRawText(),
                // Each contract gets a private registry: the library's global one rejects a second schema with the same $id.
                new BuildOptions { SchemaRegistry = new SchemaRegistry() }));
            // Probe evaluation surfaces problems such as unresolvable $ref now rather than on the first message.
            validator.Validate("null"u8.ToArray());
            return validator;
        }
        catch (InvalidContractSchemaException)
        {
            throw;
        }
        catch (Exception ex)
        {
            throw new InvalidContractSchemaException(ex.Message, ex);
        }
    }

    public ValidationResult Validate(ReadOnlyMemory<byte> payload)
    {
        JsonElement instance;
        try
        {
            using var doc = JsonDocument.Parse(payload);
            instance = doc.RootElement.Clone();
        }
        catch (JsonException ex)
        {
            return ValidationResult.Invalid([new ValidationError("$", $"payload is not valid JSON: {ex.Message}")]);
        }

        var results = _schema.Evaluate(instance, Options);
        if (results.IsValid) return ValidationResult.Valid;

        var all = (results.Details ?? [])
            .Where(d => !d.IsValid && d.Errors is { Count: > 0 })
            .SelectMany(d => d.Errors!.Select(e => (Keyword: e.Key, Error: new ValidationError(ToPath(d.InstanceLocation.ToString()), e.Value))))
            .ToList();
        // Applicator keywords only restate that a child failed; the child's own error is the useful one.
        var errors = all.Where(e => !AggregateKeywords.Contains(e.Keyword)).Select(e => e.Error).Distinct().ToList();
        if (errors.Count == 0) errors = all.Select(e => e.Error).Distinct().ToList();
        if (errors.Count == 0) errors.Add(new ValidationError("$", "payload does not satisfy the contract."));
        return ValidationResult.Invalid(errors);
    }

    // "/orderId" -> "$.orderId", "/items/0/sku" -> "$.items[0].sku", "" -> "$"
    internal static string ToPath(string pointer)
    {
        if (string.IsNullOrEmpty(pointer) || pointer == "#") return "$";
        var path = "$";
        foreach (var raw in pointer.TrimStart('#').Split('/', StringSplitOptions.RemoveEmptyEntries))
        {
            var seg = raw.Replace("~1", "/").Replace("~0", "~");
            path += int.TryParse(seg, out var i) ? $"[{i}]" : $".{seg}";
        }
        return path;
    }
}

public sealed class InvalidContractSchemaException : Exception
{
    public InvalidContractSchemaException(string message, Exception? inner = null) : base(message, inner) { }
}
