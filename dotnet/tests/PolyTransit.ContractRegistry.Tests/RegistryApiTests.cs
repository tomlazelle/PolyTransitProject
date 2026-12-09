using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using PolyTransit.ContractRegistry.Api.Persistence;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace PolyTransit.ContractRegistry.Tests;

public class RegistryApiTests : IClassFixture<RegistryApiTests.Factory>
{
    public sealed class Factory : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?> { ["Auth:Mode"] = "Disabled" }));
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    private readonly HttpClient _client;
    public RegistryApiTests(Factory factory) => _client = factory.CreateClient();

    private const string OrderSchema = """
        {"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"orders.order-submitted:1.0",
         "type":"object","additionalProperties":false,"required":["orderId","total","submittedAt"],
         "properties":{"orderId":{"type":"string","format":"uuid"},"total":{"type":"number"},
                       "submittedAt":{"type":"string","format":"date-time"}}}
        """;

    private static JsonContent Body(string name, string version, string schema,
        string type = "json-schema", string schemaVersion = "2020-12") =>
        JsonContent.Create(new
        {
            name,
            version,
            schemaType = type,
            schemaVersion,
            schema = JsonDocument.Parse(schema).RootElement,
        });

    [Fact]
    public async Task Register_valid_schema_then_retrieve_it()
    {
        var post = await _client.PostAsync("/contracts", Body("orders.order-submitted", "1.0", OrderSchema));
        Assert.Equal(HttpStatusCode.Created, post.StatusCode);

        var get = await _client.GetAsync("/contracts/orders.order-submitted/1.0");
        Assert.Equal(HttpStatusCode.OK, get.StatusCode);
        var json = await get.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("orders.order-submitted", json.GetProperty("name").GetString());
        Assert.Equal("1.0", json.GetProperty("version").GetString());
        Assert.Equal("json-schema", json.GetProperty("schemaType").GetString());
        Assert.Equal("2020-12", json.GetProperty("schemaVersion").GetString());
        Assert.StartsWith("sha256:", json.GetProperty("hash").GetString());
        Assert.Equal("object", json.GetProperty("schema").GetProperty("type").GetString());
    }

    [Fact]
    public async Task Invalid_json_schema_is_rejected()
    {
        var resp = await _client.PostAsync("/contracts",
            Body("orders.bad-schema", "1.0", """{"type":"not-a-type"}"""));
        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await _client.GetAsync("/contracts/orders.bad-schema/1.0")).StatusCode);
    }

    [Fact]
    public async Task Schema_that_is_not_an_object_is_rejected()
    {
        var resp = await _client.PostAsync("/contracts", Body("orders.not-object", "1.0", "42"));
        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
    }

    [Theory]
    [InlineData("Orders", "1.0", "json-schema", "2020-12")]
    [InlineData("orders.x-y", "one", "json-schema", "2020-12")]
    [InlineData("orders.x-y", "1.0", "avro", "2020-12")]
    [InlineData("orders.x-y", "1.0", "json-schema", "draft-07")]
    public async Task Invalid_metadata_is_rejected(string name, string version, string type, string schemaVersion)
    {
        var resp = await _client.PostAsync("/contracts", Body(name, version, """{"type":"object"}""", type, schemaVersion));
        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
    }

    [Fact]
    public async Task Missing_contract_returns_404() =>
        Assert.Equal(HttpStatusCode.NotFound, (await _client.GetAsync("/contracts/orders.nope/1.0")).StatusCode);

    [Fact]
    public async Task Duplicate_name_version_with_different_schema_is_409_and_original_is_unchanged()
    {
        Assert.Equal(HttpStatusCode.Created,
            (await _client.PostAsync("/contracts", Body("orders.dup", "1.0", """{"type":"object"}"""))).StatusCode);

        var conflict = await _client.PostAsync("/contracts", Body("orders.dup", "1.0", """{"type":"string"}"""));
        Assert.Equal(HttpStatusCode.Conflict, conflict.StatusCode);

        var json = await (await _client.GetAsync("/contracts/orders.dup/1.0")).Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("object", json.GetProperty("schema").GetProperty("type").GetString());
    }

    [Fact]
    public async Task Resubmitting_identical_schema_is_idempotent_even_if_key_order_differs()
    {
        await _client.PostAsync("/contracts", Body("orders.same", "1.0", """{"type":"object","title":"t"}"""));
        var again = await _client.PostAsync("/contracts", Body("orders.same", "1.0", """{ "title":"t", "type":"object" }"""));
        Assert.Equal(HttpStatusCode.OK, again.StatusCode);
    }

    [Fact]
    public async Task New_version_of_same_contract_is_accepted()
    {
        await _client.PostAsync("/contracts", Body("orders.versioned", "1.0", """{"type":"object"}"""));
        var v2 = await _client.PostAsync("/contracts", Body("orders.versioned", "2.0", """{"type":"object","title":"x"}"""));
        Assert.Equal(HttpStatusCode.Created, v2.StatusCode);
    }

    [Fact]
    public async Task List_returns_registered_contracts()
    {
        await _client.PostAsync("/contracts", Body("orders.listed", "1.0", """{"type":"object"}"""));
        var list = await _client.GetFromJsonAsync<JsonElement>("/contracts");
        Assert.Contains(list.EnumerateArray(), c => c.GetProperty("name").GetString() == "orders.listed");
    }
}
