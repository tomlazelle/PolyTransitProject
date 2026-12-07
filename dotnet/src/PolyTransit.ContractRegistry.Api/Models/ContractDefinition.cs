using System.Text.Json;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Api.Models;

/// <summary>A published, immutable contract. <see cref="Hash"/> is content identity, not the version.</summary>
public sealed record ContractDefinition(
    ContractIdentity Identity,
    string SchemaType,
    string SchemaVersion,
    JsonElement Schema,
    string Hash);

public sealed record RegisterContractRequest(
    string? Name,
    string? Version,
    string? SchemaType,
    string? SchemaVersion,
    JsonElement? Schema);

public sealed record ContractResponse(
    string Name,
    string Version,
    string SchemaType,
    string SchemaVersion,
    JsonElement Schema,
    string Hash)
{
    public static ContractResponse From(ContractDefinition c) =>
        new(c.Identity.Name, c.Identity.Version, c.SchemaType, c.SchemaVersion, c.Schema, c.Hash);
}
