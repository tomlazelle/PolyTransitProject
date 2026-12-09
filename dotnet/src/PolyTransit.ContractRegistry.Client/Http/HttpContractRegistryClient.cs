using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using PolyTransit.ContractRegistry.Client.Models;
using PolyTransit.Contracts;

namespace PolyTransit.ContractRegistry.Client.Http;

/// <summary>Fetches contracts over HTTP. Called only during runtime startup, never per message.</summary>
public sealed class HttpContractRegistryClient(HttpClient http) : IContractRegistryClient
{
    public async Task<RegistryContract?> GetContractAsync(ContractIdentity identity, CancellationToken ct)
    {
        var path = $"contracts/{Uri.EscapeDataString(identity.Name)}/{Uri.EscapeDataString(identity.Version)}";
        HttpResponseMessage response;
        try
        {
            response = await http.GetAsync(path, ct);
        }
        catch (HttpRequestException ex)
        {
            throw Unavailable(identity, ex.Message, ex);
        }
        catch (TaskCanceledException ex) when (!ct.IsCancellationRequested)
        {
            throw Unavailable(identity, "request timed out", ex);
        }

        using (response)
        {
            if (response.StatusCode == HttpStatusCode.NotFound) return null;
            if (response.StatusCode == HttpStatusCode.Unauthorized)
                throw new ContractRegistryAccessException(
                    $"Contract Registry at {http.BaseAddress} rejected the credentials while requesting {identity} (HTTP 401): " +
                    "the token is missing, expired or not valid for the registry. Configure ContractRegistry:Token or a token provider.");
            if (response.StatusCode == HttpStatusCode.Forbidden)
                throw new ContractRegistryAccessException(
                    $"Contract Registry at {http.BaseAddress} refused access to {identity} (HTTP 403): " +
                    "the token needs the contracts:read scope and the contract's namespace.");
            if (!response.IsSuccessStatusCode)
                throw Unavailable(identity, $"registry returned HTTP {(int)response.StatusCode}", null);

            Dto? dto;
            try
            {
                dto = await response.Content.ReadFromJsonAsync<Dto>(ct);
            }
            catch (JsonException ex)
            {
                throw new MalformedContractException($"Registry returned malformed JSON for {identity}.", ex);
            }
            return Map(identity, dto);
        }
    }

    private static RegistryContract Map(ContractIdentity requested, Dto? dto)
    {
        if (dto is null || string.IsNullOrWhiteSpace(dto.Name) || string.IsNullOrWhiteSpace(dto.Version)
            || string.IsNullOrWhiteSpace(dto.SchemaType) || string.IsNullOrWhiteSpace(dto.SchemaVersion)
            || string.IsNullOrWhiteSpace(dto.Hash) || dto.Schema is null)
            throw new MalformedContractException($"Registry returned an incomplete contract for {requested}.");

        ContractIdentity returned;
        try { returned = new ContractIdentity(dto.Name, dto.Version); }
        catch (ArgumentException ex)
        {
            throw new MalformedContractException($"Registry returned an invalid identity for {requested}: {ex.Message}", ex);
        }
        if (returned != requested)
            throw new MalformedContractException($"Registry returned {returned} when {requested} was requested.");

        return new RegistryContract(returned, dto.SchemaType, dto.SchemaVersion, dto.Schema.Value.Clone(), dto.Hash);
    }

    private ContractRegistryUnavailableException Unavailable(ContractIdentity id, string reason, Exception? inner) =>
        new($"Contract Registry at {http.BaseAddress} is unavailable while requesting {id}: {reason}", inner);

    private sealed record Dto(
        string? Name, string? Version, string? SchemaType, string? SchemaVersion, JsonElement? Schema, string? Hash);
}
