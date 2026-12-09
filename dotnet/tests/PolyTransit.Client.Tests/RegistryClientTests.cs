using System.Net;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Client.Hosting;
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

    [Theory]
    [InlineData(HttpStatusCode.Unauthorized, "rejected the credentials")]
    [InlineData(HttpStatusCode.Forbidden, "refused access")]
    public async Task Authorization_failures_are_a_distinct_non_retried_error(HttpStatusCode status, string expected)
    {
        var ex = await Assert.ThrowsAsync<ContractRegistryAccessException>(() =>
            Client(new StubHandler(_ => Json(status, "{}"))).GetContractAsync(Id, default));
        Assert.Contains(expected, ex.Message);
    }

    [Fact]
    public async Task Configured_token_is_sent_as_a_bearer_and_a_provider_is_asked_every_time()
    {
        var seen = new List<string?>();
        var tokens = new Queue<string>(["first-token", "rotated-token"]);
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        services.AddMessaging(o =>
        {
            o.ApplicationName = "t"; o.UseContractRegistry("http://registry");
            o.UseContractRegistryTokenProvider((_) => ValueTask.FromResult<string?>(tokens.Dequeue()));
        });
        services.AddHttpClient<IContractRegistryClient, HttpContractRegistryClient>()
            .ConfigurePrimaryHttpMessageHandler(() => new StubHandler(r =>
            {
                seen.Add(r.Headers.Authorization?.ToString());
                return Json(HttpStatusCode.OK, Ok);
            }));
        await using var provider = services.BuildServiceProvider();
        var client = provider.GetRequiredService<IContractRegistryClient>();
        await client.GetContractAsync(Id, default);
        await client.GetContractAsync(Id, default);
        Assert.Equal(["Bearer first-token", "Bearer rotated-token"], seen);

        var fixedToken = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        fixedToken.AddMessaging(o => { o.ApplicationName = "t"; o.UseContractRegistry("http://registry"); o.ContractRegistryToken = "static-token"; });
        seen.Clear();
        fixedToken.AddHttpClient<IContractRegistryClient, HttpContractRegistryClient>()
            .ConfigurePrimaryHttpMessageHandler(() => new StubHandler(r => { seen.Add(r.Headers.Authorization?.ToString()); return Json(HttpStatusCode.OK, Ok); }));
        await using var p2 = fixedToken.BuildServiceProvider();
        await p2.GetRequiredService<IContractRegistryClient>().GetContractAsync(Id, default);
        Assert.Equal(["Bearer static-token"], seen);
    }

    [Fact]
    public async Task Whitespace_is_trimmed_and_unsafe_tokens_fail_without_leaking_them()
    {
        var seen = new List<string?>();
        async Task<Exception?> Fetch(string token)
        {
            var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
            services.AddMessaging(o => { o.ApplicationName = "t"; o.UseContractRegistry("http://registry"); o.ContractRegistryToken = token; });
            services.AddHttpClient<IContractRegistryClient, HttpContractRegistryClient>()
                .ConfigurePrimaryHttpMessageHandler(() => new StubHandler(r => { seen.Add(r.Headers.Authorization?.ToString()); return Json(HttpStatusCode.OK, Ok); }));
            await using var provider = services.BuildServiceProvider();
            try { await provider.GetRequiredService<IContractRegistryClient>().GetContractAsync(Id, default); return null; }
            catch (Exception ex) { return ex; }
        }

        Assert.Null(await Fetch("abc.def.ghi\n"));
        Assert.Equal(["Bearer abc.def.ghi"], seen);
        foreach (var bad in new[] { "abc\r\nX-Evil: 1", "has space", "tøken" })
        {
            var ex = Assert.IsType<ContractRegistryAccessException>(await Fetch(bad));
            Assert.DoesNotContain("X-Evil", ex.Message);
            Assert.DoesNotContain(bad, ex.Message);
        }
        Assert.Single(seen);
    }

    [Fact]
    public async Task No_token_means_no_authorization_header()
    {
        var seen = new List<string?>();
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        services.AddMessaging(o => { o.ApplicationName = "t"; o.UseContractRegistry("http://registry"); });
        services.AddHttpClient<IContractRegistryClient, HttpContractRegistryClient>()
            .ConfigurePrimaryHttpMessageHandler(() => new StubHandler(r => { seen.Add(r.Headers.Authorization?.ToString()); return Json(HttpStatusCode.OK, Ok); }));
        await using var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IContractRegistryClient>().GetContractAsync(Id, default);
        Assert.Equal([null], seen);
    }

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
