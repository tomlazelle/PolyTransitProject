using System.Text.Json;

namespace PolyTransit.Messages;

/// <summary>
/// Language-neutral wire envelope (protocol v1). Payload is kept as raw JSON so it can be
/// validated against the contract schema before any typed deserialization.
/// </summary>
public sealed record MessageEnvelope
{
    public const int ProtocolVersion = 1;

    public required Guid MessageId { get; init; }
    public required string MessageType { get; init; }
    public required string ContractVersion { get; init; }
    public required DateTimeOffset Timestamp { get; init; }
    public string? CorrelationId { get; init; }
    public string? CausationId { get; init; }
    public required string Source { get; init; }
    public required JsonElement Payload { get; init; }
}
