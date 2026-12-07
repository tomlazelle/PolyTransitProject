using System.Text;
using System.Text.Json;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.ContractRegistry.Client.Models;
using PolyTransit.Contracts;

namespace PolyTransit.Client.Tests;

public static class Schemas
{
    public const string OrderSubmitted = """
        {"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"orders.order-submitted:1.0",
         "type":"object","additionalProperties":false,"required":["orderId","total","submittedAt"],
         "properties":{"orderId":{"type":"string","format":"uuid"},"total":{"type":"number"},
                       "submittedAt":{"type":"string","format":"date-time"}}}
        """;

    public static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement.Clone();

    public static ReadOnlyMemory<byte> Bytes(string json) => Encoding.UTF8.GetBytes(json);
}

public sealed class FakeRegistryClient : IContractRegistryClient
{
    public Dictionary<ContractIdentity, RegistryContract> Contracts { get; } = new();
    public Dictionary<ContractIdentity, Exception> Failures { get; } = new();
    public int Calls;
    /// <summary>The first this-many calls throw <see cref="ContractRegistryUnavailableException"/> (registry still booting).</summary>
    public int UnavailableFirst;

    public FakeRegistryClient Add(string name, string version, string schema,
        string type = "json-schema", string schemaVersion = "2020-12")
    {
        var id = new ContractIdentity(name, version);
        Contracts[id] = new RegistryContract(id, type, schemaVersion, Schemas.Parse(schema), "sha256:test");
        return this;
    }

    public Task<RegistryContract?> GetContractAsync(ContractIdentity identity, CancellationToken ct)
    {
        var call = Interlocked.Increment(ref Calls);
        if (call <= UnavailableFirst) throw new ContractRegistryUnavailableException("registry is starting");
        if (Failures.TryGetValue(identity, out var ex)) throw ex;
        return Task.FromResult(Contracts.GetValueOrDefault(identity));
    }
}

public sealed class StubHandler(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
{
    public List<Uri> Requests { get; } = [];

    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
    {
        Requests.Add(request.RequestUri!);
        return Task.FromResult(respond(request));
    }
}
