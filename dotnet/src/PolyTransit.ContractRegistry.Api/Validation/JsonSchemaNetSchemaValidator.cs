using System.Text.Json;
using Json.Schema;

namespace PolyTransit.ContractRegistry.Api.Validation;

public sealed class JsonSchemaNetSchemaValidator : ISchemaValidator
{
    public IReadOnlyCollection<string> Validate(JsonElement schema)
    {
        if (schema.ValueKind is not (JsonValueKind.Object or JsonValueKind.True or JsonValueKind.False))
            return ["Schema must be a JSON object."];

        var results = MetaSchemas.Draft202012.Evaluate(schema, new EvaluationOptions { OutputFormat = OutputFormat.List });
        if (results.IsValid) return Array.Empty<string>();

        var errors = (results.Details ?? [])
            .Where(d => d.Errors is { Count: > 0 })
            .SelectMany(d => d.Errors!.Select(e => $"{d.InstanceLocation}: {e.Value}"))
            .ToList();
        return errors.Count > 0 ? errors : ["Schema is not a valid JSON Schema (2020-12)."];
    }
}
