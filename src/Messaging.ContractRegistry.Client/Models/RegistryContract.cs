using System.Text.Json;
using Messaging.Contracts;

namespace Messaging.ContractRegistry.Client.Models;

/// <summary>A contract as published by the registry.</summary>
public sealed record RegistryContract(
    ContractIdentity Identity,
    string SchemaType,
    string SchemaVersion,
    JsonElement Schema,
    string Hash);
