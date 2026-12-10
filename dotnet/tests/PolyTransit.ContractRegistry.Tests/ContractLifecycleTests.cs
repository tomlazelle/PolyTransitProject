using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Api.Services;

namespace PolyTransit.ContractRegistry.Tests;

/// <summary>
/// PT-511: the schema-first lifecycle (docs: the wiki's "Contract Lifecycle") as one executable story. The registry enforces JWT auth,
/// compatibility (backward) and immutability; a publisher identity and a runtime (read-only) identity are used throughout.
/// </summary>
public sealed class ContractLifecycleTests : IDisposable
{
    private sealed class Factory : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.UseEnvironment("Development");
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Auth:Mode"] = "Jwt", ["Auth:Jwt:SymmetricKey"] = RegistryAuthTests.Key, ["Auth:Jwt:Issuer"] = RegistryAuthTests.Issuer,
                ["Auth:Jwt:Audience"] = RegistryAuthTests.Audience, ["Compatibility:Mode"] = "backward",
            }));
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    private readonly Factory _factory = new();
    public void Dispose() => _factory.Dispose();

    private HttpClient As(string scope, string namespaces)
    {
        var client = _factory.CreateClient();
        var token = RegistryAuthTests.Token(JsonDocument.Parse($$"""{"state":"valid","scope":"{{scope}}","namespaces":"{{namespaces}}"}""").RootElement);
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return client;
    }

    private HttpClient Publisher => As("contracts:publish contracts:read", "orders");   // what CI holds
    private HttpClient Runtime => As("contracts:read", "orders");                       // what a service holds

    private const string V10 = """{"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"orders.order-submitted:1.0","type":"object","additionalProperties":false,"required":["orderId"],"properties":{"orderId":{"type":"string"},"note":{"type":"string"}}}""";
    // The same content with the keys in another order and different whitespace: one artifact.
    private const string V10Reordered = """{ "properties":{"note":{"type":"string"},"orderId":{"type":"string"}}, "required":["orderId"], "additionalProperties":false, "type":"object", "$id":"orders.order-submitted:1.0", "$schema":"https://json-schema.org/draft/2020-12/schema" }""";
    private const string V10Changed = """{"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"orders.order-submitted:1.0","type":"object","additionalProperties":false,"required":["orderId","total"],"properties":{"orderId":{"type":"string"},"total":{"type":"number"}}}""";
    // 1.1 demands a field 1.0 did not: not backward compatible.
    private const string V11Incompatible = """{"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"orders.order-submitted:1.1","type":"object","additionalProperties":false,"required":["orderId","total"],"properties":{"orderId":{"type":"string"},"note":{"type":"string"},"total":{"type":"number"}}}""";
    private const string V11Compatible = """{"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"orders.order-submitted:1.1","type":"object","additionalProperties":false,"required":["orderId"],"properties":{"orderId":{"type":"string"},"note":{"type":"string"},"total":{"type":"number"}}}""";

    private static JsonContent Body(string version, string schema, string name = "orders.order-submitted", string type = "json-schema") =>
        JsonContent.Create(new { name, version, schemaType = type, schemaVersion = "2020-12", schema = JsonDocument.Parse(schema).RootElement });

    private static async Task<JsonElement> Json(HttpResponseMessage r) => await r.Content.ReadFromJsonAsync<JsonElement>();

    [Fact]
    public async Task A_new_contract_is_created_201_with_the_hash_of_its_version_controlled_file_and_the_runtime_identity_can_read_it()
    {
        var created = await Publisher.PostAsync("/contracts", Body("1.0", V10));
        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        Assert.Equal("/contracts/orders.order-submitted/1.0", created.Headers.Location!.ToString());
        var hash = (await Json(created)).GetProperty("hash").GetString();
        Assert.Equal(SchemaHasher.Hash(JsonDocument.Parse(V10).RootElement), hash);   // what CI can recompute from the file

        var read = await Runtime.GetAsync("/contracts/orders.order-submitted/1.0");
        Assert.Equal(HttpStatusCode.OK, read.StatusCode);
        Assert.Equal(hash, (await Json(read)).GetProperty("hash").GetString());
    }

    [Fact]
    public async Task Registering_identical_content_again_is_200_idempotent_with_the_same_hash_whatever_the_key_order()
    {
        var first = await Json(await Publisher.PostAsync("/contracts", Body("1.0", V10)));
        var again = await Publisher.PostAsync("/contracts", Body("1.0", V10Reordered));
        Assert.Equal(HttpStatusCode.OK, again.StatusCode);
        Assert.Equal(first.GetProperty("hash").GetString(), (await Json(again)).GetProperty("hash").GetString());
    }

    [Fact]
    public async Task Different_content_for_a_published_version_is_409_and_the_published_content_is_unchanged()
    {
        var hash = (await Json(await Publisher.PostAsync("/contracts", Body("1.0", V10)))).GetProperty("hash").GetString();
        var conflict = await Publisher.PostAsync("/contracts", Body("1.0", V10Changed));
        Assert.Equal(HttpStatusCode.Conflict, conflict.StatusCode);
        Assert.Contains("different content", (await Json(conflict)).GetProperty("detail").GetString());
        Assert.Equal(hash, (await Json(await Runtime.GetAsync("/contracts/orders.order-submitted/1.0"))).GetProperty("hash").GetString());
    }

    [Fact]
    public async Task An_incompatible_new_version_is_409_incompatible_contract_and_nothing_is_stored_while_a_compatible_one_is_created()
    {
        await Publisher.PostAsync("/contracts", Body("1.0", V10));
        var bad = await Publisher.PostAsync("/contracts", Body("1.1", V11Incompatible));
        Assert.Equal(HttpStatusCode.Conflict, bad.StatusCode);
        var problem = await Json(bad);
        Assert.Equal("incompatible-contract", problem.GetProperty("code").GetString());
        Assert.Equal("incompatible", problem.GetProperty("compatibility").GetProperty("verdict").GetString());
        Assert.Equal(HttpStatusCode.NotFound, (await Runtime.GetAsync("/contracts/orders.order-submitted/1.1")).StatusCode);

        Assert.Equal(HttpStatusCode.Created, (await Publisher.PostAsync("/contracts", Body("1.1", V11Compatible))).StatusCode);
    }

    [Theory]
    [InlineData("name", "orders.order-submitted", "x", "json-schema")]            // version is not a version
    [InlineData("type", "orders.order-submitted", "1.0", "avro")]                  // unsupported schema type
    [InlineData("name2", "orders.Bad Name", "1.0", "json-schema")]                    // name is not a contract name
    public async Task A_malformed_definition_is_a_400_validation_problem_with_the_reasons_and_stores_nothing(string _, string name, string version, string type)
    {
        var response = await Publisher.PostAsync("/contracts", Body(version, V10, name, type));
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.True((await Json(response)).GetProperty("errors").GetProperty("contract").GetArrayLength() > 0);
        Assert.Empty(await Json(await Runtime.GetAsync("/contracts")) is { ValueKind: JsonValueKind.Array } list ? list.EnumerateArray() : []);
    }

    [Fact]
    public async Task A_schema_that_is_not_valid_JSON_Schema_is_a_400()
    {
        var response = await Publisher.PostAsync("/contracts", Body("1.0", """{"type":"object","properties":{"a":{"type":"nonsense"}}}"""));
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    // ---- dry run: the same rules as publication, and it never stores ----

    [Fact]
    public async Task Dry_run_applies_the_same_rules_returns_the_hash_and_never_stores()
    {
        var p = Publisher;
        var hash = SchemaHasher.Hash(JsonDocument.Parse(V10).RootElement);

        var would = await p.PostAsync("/contracts?dryRun=true", Body("1.0", V10));
        Assert.Equal(HttpStatusCode.OK, would.StatusCode);                                  // not 201: nothing was created
        var body = await Json(would);
        Assert.True(body.GetProperty("dryRun").GetBoolean());
        Assert.Equal(("created", hash), (body.GetProperty("outcome").GetString(), body.GetProperty("hash").GetString()));
        Assert.Equal(HttpStatusCode.NotFound, (await Runtime.GetAsync("/contracts/orders.order-submitted/1.0")).StatusCode);

        await p.PostAsync("/contracts", Body("1.0", V10));
        var same = await Json(await p.PostAsync("/contracts?dryRun=true", Body("1.0", V10Reordered)));
        Assert.Equal(("alreadyRegistered", hash), (same.GetProperty("outcome").GetString(), same.GetProperty("hash").GetString()));

        Assert.Equal(HttpStatusCode.Conflict, (await p.PostAsync("/contracts?dryRun=true", Body("1.0", V10Changed))).StatusCode);
        var incompatible = await p.PostAsync("/contracts?dryRun=true", Body("1.1", V11Incompatible));
        Assert.Equal(HttpStatusCode.Conflict, incompatible.StatusCode);
        Assert.Equal("incompatible-contract", (await Json(incompatible)).GetProperty("code").GetString());
        Assert.Equal(HttpStatusCode.BadRequest, (await p.PostAsync("/contracts?dryRun=true", Body("x", V10))).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await p.PostAsync("/contracts?dryRun=true", Body("1.1", V11Compatible))).StatusCode);

        Assert.Equal(HttpStatusCode.NotFound, (await Runtime.GetAsync("/contracts/orders.order-submitted/1.1")).StatusCode);   // still nothing stored
    }

    // ---- who may publish ----

    [Fact]
    public async Task The_runtime_identity_cannot_publish_or_dry_run_and_other_namespaces_and_anonymous_callers_are_refused()
    {
        foreach (var url in new[] { "/contracts", "/contracts?dryRun=true" })
        {
            var readOnly = await Runtime.PostAsync(url, Body("1.0", V10));
            Assert.Equal(HttpStatusCode.Forbidden, readOnly.StatusCode);
            Assert.Equal("forbidden", (await Json(readOnly)).GetProperty("code").GetString());

            Assert.Equal(HttpStatusCode.Forbidden, (await As("contracts:publish", "payments").PostAsync(url, Body("1.0", V10))).StatusCode);
            Assert.Equal(HttpStatusCode.Unauthorized, (await _factory.CreateClient().PostAsync(url, Body("1.0", V10))).StatusCode);
        }
        Assert.Equal(HttpStatusCode.NotFound, (await Publisher.GetAsync("/contracts/orders.order-submitted/1.0")).StatusCode);   // nothing got in
    }

    [Fact]
    public async Task The_publisher_credential_for_one_namespace_does_not_publish_another_and_a_manager_publishes_anywhere()
    {
        var payments = Body("1.0", V10.Replace("orders.order-submitted", "payments.payment-authorized"), "payments.payment-authorized");
        Assert.Equal(HttpStatusCode.Forbidden, (await Publisher.PostAsync("/contracts", payments)).StatusCode);
        var again = Body("1.0", V10.Replace("orders.order-submitted", "payments.payment-authorized"), "payments.payment-authorized");
        Assert.Equal(HttpStatusCode.Created, (await As("contracts:manage", "*").PostAsync("/contracts", again)).StatusCode);
    }
}
