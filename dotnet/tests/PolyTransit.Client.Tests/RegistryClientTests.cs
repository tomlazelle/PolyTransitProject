using System.Net;
using System.Text;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Contracts;

namespace PolyTransit.Client.Tests;

public class RegistryClientTests
{
    private static readonly ContractIdentity Id = new("orders.order-submitted", "1.0");

    private static HttpContractRegistryClient Client(StubHandler h) =>
        new(new HttpClient(h) { BaseAddress = new Uri("http://registry/") });

    private static HttpResponseMessage Json(HttpStatusCode code, string body) =>
        new(code) { Content = new StringContent(body, Encoding.UTF8, "application/json") };

    private const string Ok = """
        {"name":"orders.order-submitted","version":"1.0","schemaType":"json-schema","schemaVersion":"2020-12",
         "schema":{"type":"object"},"hash":"sha256:abc"}
        """;

    [Fact]
    public async Task Fetches_contract_from_expected_url()
    {
        var h = new StubHandler(_ => Json(HttpStatusCode.OK, Ok));
        var c = await Client(h).GetContractAsync(Id, default);
        Assert.Equal("http://registry/contracts/orders.order-submitted/1.0", h.Requests.Single().ToString());
        Assert.Equal(Id, c!.Identity);
        Assert.Equal("sha256:abc", c.Hash);
        Assert.Equal("object", c.Schema.GetProperty("type").GetString());
    }

    [Fact]
    public async Task Missing_contract_returns_null() =>
        Assert.Null(await Client(new StubHandler(_ => Json(HttpStatusCode.NotFound, "{}"))).GetContractAsync(Id, default));

    [Fact]
    public async Task Server_error_is_unavailable() =>
        await Assert.ThrowsAsync<ContractRegistryUnavailableException>(() =>
            Client(new StubHandler(_ => Json(HttpStatusCode.InternalServerError, "{}"))).GetContractAsync(Id, default));

    [Fact]
    public async Task Network_failure_is_unavailable() =>
        await Assert.ThrowsAsync<ContractRegistryUnavailableException>(() =>
            Client(new StubHandler(_ => throw new HttpRequestException("connection refused"))).GetContractAsync(Id, default));

    [Theory]
    [InlineData("not json")]
    [InlineData("{}")]
    [InlineData("""{"name":"orders.other","version":"1.0","schemaType":"json-schema","schemaVersion":"2020-12","schema":{},"hash":"h"}""")]
    [InlineData("""{"name":"orders.order-submitted","version":"1.0","schemaType":"json-schema","schemaVersion":"2020-12","hash":"h"}""")]
    public async Task Malformed_or_mismatched_body_is_malformed(string body) =>
        await Assert.ThrowsAsync<MalformedContractException>(() =>
            Client(new StubHandler(_ => Json(HttpStatusCode.OK, body))).GetContractAsync(Id, default));
}
