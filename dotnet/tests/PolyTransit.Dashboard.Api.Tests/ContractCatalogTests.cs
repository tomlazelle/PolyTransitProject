using System.Net;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using PolyTransit.Dashboard.Api.Contracts;
using PolyTransit.Dashboard.Audit;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>US-011: the contract catalog and publishing, against the real Contract Registry running in-process.</summary>
public sealed class ContractCatalogTests : IAsyncLifetime
{
    private const string Base = "/api/environments/prod/contracts";
    private static readonly string[] Viewer = ["ops-viewers"];
    private static readonly string[] Publisher = ["ops-viewers", "ops-publishers"];

    private FakeIdp _idp = null!;
    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private static async Task SeedOrdersAsync(CatalogApp app, string? token = null)
    {
        await app.Registry.SeedAsync("orders.order-submitted", "1.0", CatalogApp.Schema(), token);
        await app.Registry.SeedAsync("orders.order-submitted", "1.9", CatalogApp.Schema("note"), token);
        await app.Registry.SeedAsync("orders.order-submitted", "1.10", CatalogApp.Schema("note", "channel"), token);
        await app.Registry.SeedAsync("payments.invoice-paid", "1.0", CatalogApp.Schema(), token);
    }

    private static async Task<JsonElement> JsonOf(HttpResponseMessage r) => await r.Content.ReadFromJsonAsync<JsonElement>();

    // ---- reading ----------------------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task The_list_groups_versions_in_numeric_order_names_the_namespaces_and_carries_no_schema()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        await SeedOrdersAsync(app);

        var response = await app.Client.GetAsync(Base);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var body = await JsonOf(response);
        var orders = body.GetProperty("contracts").EnumerateArray().Single(c => c.GetProperty("name").GetString() == "orders.order-submitted");
        Assert.Equal(["1.0", "1.9", "1.10"], orders.GetProperty("versions").EnumerateArray().Select(v => v.GetProperty("version").GetString()!).ToArray());   // 1.10 after 1.9
        Assert.Equal("1.10", orders.GetProperty("latest").GetString());
        Assert.StartsWith("sha256:", orders.GetProperty("versions")[0].GetProperty("hash").GetString());
        Assert.Equal(["orders", "payments"], body.GetProperty("namespaces").EnumerateArray().Select(n => n.GetString()!).ToArray());
        Assert.DoesNotContain("\"schema\"", await response.Content.ReadAsStringAsync());   // summaries only
    }

    [Theory]
    [InlineData("?q=invoice", new[] { "payments.invoice-paid" })]
    [InlineData("?q=ORDER", new[] { "orders.order-submitted" })]            // not case sensitive
    [InlineData("?q=1.10", new[] { "orders.order-submitted" })]             // by version
    [InlineData("?namespace=payments", new[] { "payments.invoice-paid" })]
    [InlineData("?q=paid&namespace=orders", new string[0])]
    [InlineData("?q=nothing-matches", new string[0])]
    public async Task The_list_can_be_searched_by_name_namespace_and_version(string query, string[] expected)
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        await SeedOrdersAsync(app);
        var body = await JsonOf(await app.Client.GetAsync(Base + query));
        Assert.Equal(expected, body.GetProperty("contracts").EnumerateArray().Select(c => c.GetProperty("name").GetString()!).ToArray());
    }

    [Theory]
    [InlineData("?namespace=Orders")]
    [InlineData("?namespace=a%20b")]
    [InlineData("?namespace=..")]
    public async Task A_namespace_filter_that_is_not_a_namespace_is_refused_before_the_registry_is_called(string query)
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync(Base + query)).StatusCode);
        Assert.Empty(app.Tap.Requests);
    }

    [Fact]
    public async Task A_version_shows_its_schema_example_and_metadata_and_the_registry_is_called_with_the_dashboards_token()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        await SeedOrdersAsync(app);

        var response = await app.Client.GetAsync($"{Base}/orders.order-submitted/1.9");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var body = await JsonOf(response);
        var contract = body.GetProperty("contract");
        Assert.Equal("orders.order-submitted", contract.GetProperty("name").GetString());
        Assert.Equal("1.9", contract.GetProperty("version").GetString());
        Assert.Equal("json-schema", contract.GetProperty("schemaType").GetString());
        Assert.Equal("2020-12", contract.GetProperty("schemaVersion").GetString());
        Assert.StartsWith("sha256:", contract.GetProperty("hash").GetString());
        Assert.True(contract.GetProperty("schema").GetProperty("properties").TryGetProperty("note", out _));
        Assert.True(body.GetProperty("exampleAvailable").GetBoolean());
        Assert.True(body.GetProperty("example").GetProperty("example").TryGetProperty("orderId", out _));

        Assert.All(app.Tap.Requests, r => Assert.Equal("Bearer " + CatalogApp.DashboardToken, r.Authorization));   // the dashboard's credential, not the user's
        Assert.DoesNotContain(CatalogApp.DashboardToken, await response.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Each_version_shows_how_it_changed_and_whether_it_is_compatible_with_the_one_before()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        await SeedOrdersAsync(app);
        var body = await JsonOf(await app.Client.GetAsync($"{Base}/orders.order-submitted/changes"));
        var versions = body.GetProperty("versions").EnumerateArray().ToList();
        Assert.Equal(["1.0", "1.9", "1.10"], versions.Select(v => v.GetProperty("version").GetString()!).ToArray());
        Assert.Equal(JsonValueKind.Null, versions[0].GetProperty("previous").ValueKind);   // the first has nothing before it
        Assert.Equal("1.0", versions[1].GetProperty("previous").GetString());
        Assert.Equal(["note"], versions[1].GetProperty("summary").GetProperty("propertiesAdded").EnumerateArray().Select(p => p.GetString()!).ToArray());
        Assert.Equal("compatible", versions[1].GetProperty("compatibility").GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task A_version_the_registry_does_not_have_is_404()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        await SeedOrdersAsync(app);
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync($"{Base}/orders.order-submitted/7.0")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync($"{Base}/orders.nothing/changes")).StatusCode);
    }

    [Theory]
    [InlineData("Orders.Order")]            // upper case
    [InlineData("orders")]                  // no domain
    [InlineData("orders.order%20x")]
    [InlineData("orders.order%2F..%2F..")]  // encoded traversal
    [InlineData("orders.order%3Fx%3D1")]    // an encoded query
    [InlineData("%2e%2e")]
    public async Task A_contract_name_with_unusual_characters_is_refused_before_it_reaches_the_registry(string name)
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        // 400 from the dashboard, or 404 where the framework refuses the path first: either way the registry is never asked.
        Assert.Contains((await app.Client.GetAsync($"{Base}/{name}/1.0")).StatusCode, new[] { HttpStatusCode.BadRequest, HttpStatusCode.NotFound });
        Assert.Contains((await app.Client.GetAsync($"{Base}/{name}/changes")).StatusCode, new[] { HttpStatusCode.BadRequest, HttpStatusCode.NotFound });
        Assert.Empty(app.Tap.Requests);
    }

    [Fact]
    public async Task A_name_or_version_with_a_trailing_newline_or_non_ascii_digits_is_refused_everywhere()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync($"{Base}/orders.order-submitted%0A/1.0")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync($"{Base}/orders.order-submitted/1.0%0A")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync($"{Base}/orders.order-submitted/%D9%A1.%D9%A0")).StatusCode);   // Arabic-Indic digits
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync($"{Base}?namespace=orders%0A")).StatusCode);
        foreach (var body in new[] { CatalogApp.Publish("orders.new\n", "1.0", CatalogApp.Schema(), "sha256:x"), CatalogApp.Publish("orders.new", "1.0\n", CatalogApp.Schema(), "sha256:x") })
            Assert.Equal(HttpStatusCode.BadRequest, (await app.PostAsync(Base, body)).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await app.PostAsync($"{Base}/preview", new { name = "orders.new", version = "1.0", schemaType = "json-schema\n", schema = new { type = "object" } })).StatusCode);
        Assert.Empty(app.Tap.Requests);
        Assert.Empty(app.App.Audit.Records);
    }

    [Fact]
    public async Task Versions_are_ordered_by_their_numbers_however_long_they_are()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        await app.Registry.SeedAsync("orders.long", "1.2", CatalogApp.Schema());
        await app.Registry.SeedAsync("orders.long", "1.99999999999999999999999999999999999", CatalogApp.Schema("a"));
        var orders = (await JsonOf(await app.Client.GetAsync(Base))).GetProperty("contracts").EnumerateArray().Single();
        Assert.Equal(["1.2", "1.99999999999999999999999999999999999"], orders.GetProperty("versions").EnumerateArray().Select(v => v.GetProperty("version").GetString()!).ToArray());
        Assert.Equal("1.99999999999999999999999999999999999", orders.GetProperty("latest").GetString());
    }

    [Fact]
    public void The_registry_token_is_not_printed_when_the_configuration_is_formatted_into_a_message()
    {
        var config = new Configuration.DashboardRegistryConfig(new Uri("https://registry.example.com/"), "secret-token-value", TimeSpan.FromSeconds(5));
        Assert.DoesNotContain("secret-token-value", config.ToString());
        Assert.DoesNotContain("secret-token-value", new Configuration.DashboardEnvironment("prod", [], [], config).ToString());
    }

    [Theory]
    [InlineData("one")]
    [InlineData("1.0.x")]
    [InlineData("1.0%3Fx")]
    [InlineData("1..0")]
    public async Task A_version_that_is_not_a_dotted_number_is_refused_before_it_reaches_the_registry(string version)
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync($"{Base}/orders.order-submitted/{version}")).StatusCode);
        Assert.Empty(app.Tap.Requests);
    }

    [Fact]
    public async Task An_environment_without_a_registry_says_so_and_the_session_tells_the_page_before_it_asks()
    {
        _idp.Groups = ["ops-viewers", "ops-replayers"];
        await using var app = await CatalogApp.StartAsync(_idp, ["ops-viewers", "ops-replayers"]);
        var session = await app.App.SessionAsync();
        var flags = session.GetProperty("environments").EnumerateArray().ToDictionary(e => e.GetProperty("name").GetString()!, e => e.GetProperty("registryConfigured").GetBoolean());
        Assert.True(flags["prod"]);
        Assert.False(flags["staging"]);

        var response = await app.Client.GetAsync("/api/environments/staging/contracts");
        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.Equal("registry-not-configured", (await JsonOf(response)).GetProperty("code").GetString());
    }

    [Fact]
    public async Task Someone_who_may_not_read_failed_messages_may_not_read_contracts_either()
    {
        await using var app = await CatalogApp.StartAsync(_idp, ["ops-publishers"]);
        Assert.Equal(HttpStatusCode.Forbidden, (await app.Client.GetAsync(Base)).StatusCode);
        Assert.Empty(app.Tap.Requests);
    }

    // ---- the registry cannot be used ---------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_registry_that_goes_away_is_an_error_and_what_was_shown_before_is_not_shown_again_as_current()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        await SeedOrdersAsync(app);
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync(Base)).StatusCode);

        app.Tap.Intercept = (_, _) => throw new HttpRequestException("connection refused: registry.internal:8080 with token abc");
        var response = await app.Client.GetAsync(Base);
        Assert.Equal(HttpStatusCode.BadGateway, response.StatusCode);
        var text = await response.Content.ReadAsStringAsync();
        Assert.Equal("registry-unavailable", JsonDocument.Parse(text).RootElement.GetProperty("code").GetString());
        Assert.DoesNotContain("registry.internal", text);   // never the exception's words
        Assert.DoesNotContain("orders.order-submitted", text);
    }

    [Fact]
    public async Task A_registry_that_does_not_answer_in_time_is_an_error_not_a_hang()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer, tune: s => s["Dashboard:Environments:0:Registry:Timeout"] = "00:00:01");
        app.Tap.Intercept = async (_, ct) => { await Task.Delay(Timeout.Infinite, ct); return null; };
        var started = DateTime.UtcNow;
        Assert.Equal(HttpStatusCode.BadGateway, (await app.Client.GetAsync(Base)).StatusCode);
        Assert.True(DateTime.UtcNow - started < TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task A_credential_the_registry_rejects_is_not_reported_to_the_browser_as_401()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer, registryJwt: true, token: "not-a-valid-token-value");
        var response = await app.Client.GetAsync(Base);
        Assert.Equal(HttpStatusCode.BadGateway, response.StatusCode);   // a 401 would make the page think the user was signed out
        var text = await response.Content.ReadAsStringAsync();
        Assert.Equal("registry-credential-rejected", JsonDocument.Parse(text).RootElement.GetProperty("code").GetString());
        Assert.DoesNotContain("not-a-valid-token-value", text);
    }

    [Fact]
    public async Task A_namespace_the_dashboards_credential_may_not_read_is_reported_as_the_dashboards_limit()
    {
        var read = RegistryHost.Token("contracts:read", "orders");
        await using var app = await CatalogApp.StartAsync(_idp, Viewer, registryJwt: true, token: read);
        await SeedOrdersAsync(app, RegistryHost.Token("contracts:manage"));

        var list = await JsonOf(await app.Client.GetAsync(Base));   // the registry lists only the token's namespaces
        Assert.Equal(["orders.order-submitted"], list.GetProperty("contracts").EnumerateArray().Select(c => c.GetProperty("name").GetString()!).ToArray());
        var refused = await app.Client.GetAsync($"{Base}/payments.invoice-paid/1.0");
        Assert.Equal(HttpStatusCode.Forbidden, refused.StatusCode);
        Assert.Equal("registry-access-refused", (await JsonOf(refused)).GetProperty("code").GetString());
    }

    [Fact]
    public async Task A_registry_that_answers_for_another_contract_is_not_believed()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        await SeedOrdersAsync(app);
        app.Tap.Intercept = (r, _) => Task.FromResult<HttpResponseMessage?>(r.RequestUri!.AbsolutePath.EndsWith("/1.0")
            ? new HttpResponseMessage(HttpStatusCode.OK) { Content = JsonContent.Create(new { name = "payments.invoice-paid", version = "1.0", schemaType = "json-schema", schemaVersion = "2020-12", hash = "sha256:x", schema = new { } }) } : null);
        Assert.Equal(HttpStatusCode.BadGateway, (await app.Client.GetAsync($"{Base}/orders.order-submitted/1.0")).StatusCode);
    }

    [Fact]
    public async Task A_redirect_from_the_registry_is_an_error_and_is_never_followed()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        app.Tap.Intercept = (_, _) => Task.FromResult<HttpResponseMessage?>(new HttpResponseMessage(HttpStatusCode.Redirect) { Headers = { Location = new Uri("http://elsewhere.test/contracts") } });
        Assert.Equal(HttpStatusCode.BadGateway, (await app.Client.GetAsync(Base)).StatusCode);
        Assert.Single(app.Tap.Requests);
    }

    [Fact]
    public async Task An_answer_over_the_size_limit_is_an_error()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        app.Tap.Intercept = (_, _) => Task.FromResult<HttpResponseMessage?>(new HttpResponseMessage(HttpStatusCode.OK)
        {
            Content = new StreamContent(new EndlessStream(RegistryGateway.MaxResponseBytes + 1024)) { Headers = { ContentType = new("application/json") } },
        });
        Assert.Equal(HttpStatusCode.BadGateway, (await app.Client.GetAsync(Base)).StatusCode);
    }

    [Fact]
    public async Task A_schema_with_markup_in_it_comes_back_as_data_that_cannot_run()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Viewer);
        var schema = """{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","description":"<script>alert(1)</script><img src=x onerror=alert(2)>","properties":{"a":{"type":"string"}}}""";
        await app.Registry.SeedAsync("orders.markup", "1.0", schema);
        var response = await app.Client.GetAsync($"{Base}/orders.markup/1.0");
        Assert.Equal("application/json", response.Content.Headers.ContentType!.MediaType);
        Assert.Equal("nosniff", response.Headers.GetValues("X-Content-Type-Options").Single());
        Assert.Equal("<script>alert(1)</script><img src=x onerror=alert(2)>", (await JsonOf(response)).GetProperty("contract").GetProperty("schema").GetProperty("description").GetString());
    }

    // ---- publishing -------------------------------------------------------------------------------------------------------------------------

    [Theory]
    [InlineData("preview")]
    [InlineData("")]
    public async Task Without_the_publisher_role_publishing_is_403_is_recorded_as_denied_and_reaches_the_registry_not_at_all(string path)
    {
        await using var app = await CatalogApp.StartAsync(_idp, ["ops-viewers", "ops-replayers", "ops-repairers"]);   // no other role implies it
        await SeedOrdersAsync(app);
        var before = app.Tap.Requests.Count;
        var response = await app.PostAsync($"{Base}/{path}".TrimEnd('/'), CatalogApp.Publish("orders.order-submitted", "1.11", CatalogApp.Schema("note", "channel", "extra"), "sha256:x"));
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Equal(before, app.Tap.Requests.Count);
        var record = Assert.Single(app.App.Audit.Records);
        Assert.Equal((AuditActions.ContractPublish, AuditResults.Denied), (record.Action, record.Result));
        Assert.Equal(4, (await app.Registry.HeldAsync()).Count);   // 4 seeded, nothing added
    }

    [Fact]
    public async Task A_compatible_schema_previews_with_its_hash_and_findings_and_stores_nothing()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);
        var held = (await app.Registry.HeldAsync()).Count;

        var response = await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.11", CatalogApp.Schema("note", "channel", "extra")));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var body = await JsonOf(response);
        Assert.Equal("created", body.GetProperty("outcome").GetString());
        Assert.StartsWith("sha256:", body.GetProperty("hash").GetString());
        Assert.True(body.GetProperty("comparedWithPrevious").GetBoolean());
        Assert.Equal("compatible", body.GetProperty("compatibility").GetProperty("verdict").GetString());
        Assert.Equal(held, (await app.Registry.HeldAsync()).Count);
        Assert.Equal(0, app.Tap.Writes);
    }

    [Fact]
    public async Task A_first_version_previews_with_nothing_to_compare_with()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        var body = await JsonOf(await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.brand-new", "1.0", CatalogApp.Schema())));
        Assert.Equal("created", body.GetProperty("outcome").GetString());
        Assert.False(body.GetProperty("comparedWithPrevious").GetBoolean());
        Assert.Equal(JsonValueKind.Null, body.GetProperty("compatibility").ValueKind);
    }

    [Fact]
    public async Task An_incompatible_schema_shows_the_incompatibility_blocks_publishing_and_stores_nothing()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);
        var held = await app.Registry.HeldAsync();
        var breaking = JsonSerializer.Serialize(new { type = "object", required = new[] { "orderId", "currency" }, properties = new { orderId = new { type = "string" }, currency = new { type = "string" } } });

        var preview = await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.11", breaking));
        Assert.Equal(HttpStatusCode.Conflict, preview.StatusCode);
        var body = await JsonOf(preview);
        Assert.Equal("incompatible-contract", body.GetProperty("code").GetString());
        Assert.Equal("incompatible", body.GetProperty("compatibility").GetProperty("verdict").GetString());
        Assert.Contains(body.GetProperty("compatibility").GetProperty("findings").EnumerateArray(), f => f.GetProperty("code").GetString() == "required-added");

        // Even if the page were bypassed and a publish sent with some hash, the registry's own check refuses it and nothing is written.
        var publish = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.11", breaking, "sha256:anything"));
        Assert.Equal(HttpStatusCode.Conflict, publish.StatusCode);
        Assert.Equal(held, await app.Registry.HeldAsync());
        Assert.Equal(0, app.Tap.Writes);
        var record = Assert.Single(app.App.Audit.Records);
        Assert.Equal((AuditActions.ContractPublish, AuditResults.Rejected, "orders.order-submitted:1.11"), (record.Action, record.Result, record.Destination));
    }

    [Fact]
    public async Task A_registry_that_enforces_compatibility_refuses_even_a_confirmed_publish_and_the_findings_are_shown()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher, registryMode: "backward");
        await SeedOrdersAsync(app);
        var breaking = JsonSerializer.Serialize(new { type = "object", required = new[] { "orderId", "currency" }, properties = new { orderId = new { type = "string" }, currency = new { type = "string" } } });
        var response = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.11", breaking, "sha256:anything"));
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        var body = await JsonOf(response);
        Assert.Equal("incompatible-contract", body.GetProperty("code").GetString());
        Assert.NotEmpty(body.GetProperty("compatibility").GetProperty("findings").EnumerateArray());
        Assert.Equal(0, app.Tap.Writes);
        Assert.DoesNotContain(await app.Registry.HeldAsync(), h => h.Version == "1.11");
    }

    [Fact]
    public async Task A_version_below_the_latest_is_compared_with_the_version_just_before_it_not_with_the_latest()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);   // 1.0 (orderId), 1.9 (+note), 1.10 (+note, channel)
        // 1.5 sits between 1.0 and 1.9. Against 1.0 it adds an optional property (compatible); against the latest, 1.10, it would drop "note" and "channel" (not).
        var body = await JsonOf(await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.5", CatalogApp.Schema("early"))));
        Assert.Equal("compatible", body.GetProperty("compatibility").GetProperty("verdict").GetString());
        Assert.Equal("1.0", body.GetProperty("compatibility").GetProperty("against").GetString());
    }

    [Fact]
    public async Task A_confirmed_compatible_schema_is_published_exactly_once_and_audited_with_the_actor_contract_version_and_result()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);
        var schema = CatalogApp.Schema("note", "channel", "extra");
        var preview = await JsonOf(await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.11", schema)));
        var hash = preview.GetProperty("hash").GetString()!;

        var response = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.11", schema, hash));
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        var body = await JsonOf(response);
        Assert.True(body.GetProperty("created").GetBoolean());
        Assert.Equal(hash, body.GetProperty("hash").GetString());

        Assert.Equal(1, app.Tap.Writes);
        var held = await app.Registry.HeldAsync();
        Assert.Single(held, h => h is { Name: "orders.order-submitted", Version: "1.11" });
        Assert.Equal(hash, held.Single(h => h.Version == "1.11").Hash);

        var record = Assert.Single(app.App.Audit.Records);
        Assert.Equal(AuditActions.ContractPublish, record.Action);
        Assert.Equal("user-1", record.Actor.Subject);
        Assert.Equal("prod", record.Environment);
        Assert.Equal("orders.order-submitted:1.11", record.Destination);
        Assert.Equal(AuditResults.Accepted, record.Result);
        Assert.Contains(hash, record.Detail);
        Assert.DoesNotContain(CatalogApp.DashboardToken, JsonSerializer.Serialize(record));
    }

    [Fact]
    public async Task A_publish_must_carry_the_hash_of_the_preview_and_a_schema_changed_since_is_refused()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);
        var previewed = CatalogApp.Schema("note", "channel", "extra");
        var hash = (await JsonOf(await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.11", previewed)))).GetProperty("hash").GetString()!;

        var missing = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.11", previewed));
        Assert.Equal(HttpStatusCode.BadRequest, missing.StatusCode);
        Assert.Empty(app.App.Audit.Records);   // refused before anything was recorded or sent

        var changed = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.11", CatalogApp.Schema("note", "channel", "different"), hash));
        Assert.Equal(HttpStatusCode.Conflict, changed.StatusCode);
        Assert.Equal("preview-changed", (await JsonOf(changed)).GetProperty("code").GetString());
        Assert.Equal(0, app.Tap.Writes);
        Assert.DoesNotContain(await app.Registry.HeldAsync(), h => h.Version == "1.11");
        Assert.Equal(AuditResults.Rejected, Assert.Single(app.App.Audit.Records).Result);
    }

    [Fact]
    public async Task A_version_that_exists_with_other_content_is_refused_and_the_published_schema_is_unchanged()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);
        var original = await app.Registry.SchemaOfAsync("orders.order-submitted", "1.9");

        var other = CatalogApp.Schema("note", "something-else");
        var preview = await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.9", other));
        Assert.Equal(HttpStatusCode.Conflict, preview.StatusCode);
        Assert.Equal("version-exists", (await JsonOf(preview)).GetProperty("code").GetString());
        var publish = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.9", other, "sha256:anything"));
        Assert.Equal(HttpStatusCode.Conflict, publish.StatusCode);
        Assert.Equal("version-exists", (await JsonOf(publish)).GetProperty("code").GetString());

        Assert.Equal(original.GetRawText(), (await app.Registry.SchemaOfAsync("orders.order-submitted", "1.9")).GetRawText());
        Assert.Equal(0, app.Tap.Writes);
        Assert.Equal(AuditResults.Rejected, Assert.Single(app.App.Audit.Records).Result);
    }

    [Fact]
    public async Task Publishing_identical_content_again_changes_nothing_and_says_so()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);
        var same = CatalogApp.Schema("note");
        var preview = await JsonOf(await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.9", same)));
        Assert.Equal("alreadyRegistered", preview.GetProperty("outcome").GetString());
        var response = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.9", same, preview.GetProperty("hash").GetString()));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.False((await JsonOf(response)).GetProperty("created").GetBoolean());
        Assert.Equal(4, (await app.Registry.HeldAsync()).Count);
    }

    [Fact]
    public async Task A_version_that_is_already_published_is_reported_as_such_even_if_it_was_not_compatible_when_it_went_in()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);   // the registry does not enforce a mode here
        await app.Registry.SeedAsync("orders.legacy", "1.0", CatalogApp.Schema());
        var breaking = """{"type":"object","required":["orderId","currency"],"properties":{"orderId":{"type":"string"},"currency":{"type":"string"}}}""";
        await app.Registry.SeedAsync("orders.legacy", "1.1", breaking);
        var response = await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.legacy", "1.1", breaking));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("alreadyRegistered", (await JsonOf(response)).GetProperty("outcome").GetString());
    }

    [Fact]
    public async Task A_schema_the_registry_calls_invalid_is_refused_with_its_reasons_and_nothing_is_stored()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        var response = await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.bad", "1.0", """{"type":"not-a-type"}"""));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
        var body = await JsonOf(response);
        Assert.Equal("invalid-contract", body.GetProperty("code").GetString());
        Assert.NotEmpty(body.GetProperty("errors").EnumerateArray());
        Assert.Empty(await app.Registry.HeldAsync());
    }

    [Theory]
    [InlineData("Orders.X", "1.0", true)]
    [InlineData("orders.x", "one", true)]
    [InlineData("orders.x", "1.0", false)]   // a schema that is not an object
    public async Task A_publish_request_that_is_malformed_is_refused_before_the_registry_or_the_audit_store_is_involved(string name, string version, bool badIdentity)
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        object body = badIdentity ? CatalogApp.Publish(name, version, CatalogApp.Schema(), "sha256:x") : new { name, version, schema = "not an object", expectedHash = "sha256:x" };
        var response = await app.PostAsync(Base, body);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Empty(app.Tap.Requests);
        Assert.Empty(app.App.Audit.Records);
    }

    [Fact]
    public async Task A_schema_over_the_request_size_limit_is_refused_with_413_and_the_registry_is_not_called()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        var big = CatalogApp.Schema(Enumerable.Range(0, 4000).Select(i => "property-number-" + i).ToArray());   // well over the 64 KiB default
        var response = await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.big", "1.0", big));
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Empty(app.Tap.Requests);
    }

    [Fact]
    public async Task When_the_audit_store_is_down_nothing_is_published()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);
        app.App.Audit.Unavailable = true;
        var before = app.Tap.Requests.Count;
        var response = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.11", CatalogApp.Schema("note", "channel", "extra"), "sha256:x"));
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.Equal(before, app.Tap.Requests.Count);   // the registry was never called
    }

    [Fact]
    public async Task A_write_the_registry_never_answered_is_reported_as_not_known_never_as_failed()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher, tune: s => s["Dashboard:Environments:0:Registry:Timeout"] = "00:00:01");
        await SeedOrdersAsync(app);
        var schema = CatalogApp.Schema("note", "channel", "extra");
        var hash = (await JsonOf(await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.11", schema)))).GetProperty("hash").GetString()!;

        // The real write (not the dry run) hangs.
        app.Tap.Intercept = async (r, ct) => { if (r.Method == HttpMethod.Post && r.RequestUri!.PathAndQuery == "/contracts") await Task.Delay(Timeout.Infinite, ct); return null; };
        var response = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.11", schema, hash));
        Assert.Equal(HttpStatusCode.BadGateway, response.StatusCode);
        Assert.Equal("registry-outcome-unknown", (await JsonOf(response)).GetProperty("code").GetString());
        Assert.Equal(AuditResults.Unknown, Assert.Single(app.App.Audit.Records).Result);
    }

    [Fact]
    public async Task A_publish_answer_too_large_to_read_is_not_known_not_failed()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);
        var schema = CatalogApp.Schema("note", "channel", "extra");
        var hash = (await JsonOf(await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.11", schema)))).GetProperty("hash").GetString()!;
        app.Tap.Intercept = (r, _) => Task.FromResult<HttpResponseMessage?>(r.Method == HttpMethod.Post && r.RequestUri!.PathAndQuery == "/contracts"
            ? new HttpResponseMessage(HttpStatusCode.Created) { Content = new StreamContent(new EndlessStream(RegistryGateway.MaxResponseBytes + 1024)) { Headers = { ContentType = new("application/json") } } } : null);
        var response = await app.PostAsync(Base, CatalogApp.Publish("orders.order-submitted", "1.11", schema, hash));
        Assert.Equal("registry-outcome-unknown", (await JsonOf(response)).GetProperty("code").GetString());
        Assert.Equal(AuditResults.Unknown, Assert.Single(app.App.Audit.Records).Result);
    }

    [Fact]
    public async Task A_registry_that_refuses_the_dashboards_credential_to_publish_is_reported_and_audited_as_rejected()
    {
        var token = RegistryHost.Token("contracts:read");   // may read, may not publish
        await using var app = await CatalogApp.StartAsync(_idp, Publisher, registryJwt: true, token: token);
        await SeedOrdersAsync(app, RegistryHost.Token("contracts:manage"));
        var response = await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.11", CatalogApp.Schema("note", "channel", "extra")));
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Equal("registry-access-refused", (await JsonOf(response)).GetProperty("code").GetString());
        Assert.DoesNotContain(await app.Registry.HeldAsync(RegistryHost.Token("contracts:manage")), h => h.Version == "1.11");
    }

    [Fact]
    public async Task A_publish_that_has_started_is_not_aborted_when_the_browser_goes_away()
    {
        await using var app = await CatalogApp.StartAsync(_idp, Publisher);
        await SeedOrdersAsync(app);
        var schema = CatalogApp.Schema("note", "channel", "extra");
        var hash = (await JsonOf(await app.PostAsync($"{Base}/preview", CatalogApp.Publish("orders.order-submitted", "1.11", schema)))).GetProperty("hash").GetString()!;

        var inFlight = new TaskCompletionSource();
        app.Tap.Intercept = async (r, ct) =>
        {
            if (r.Method != HttpMethod.Post || r.RequestUri!.PathAndQuery != "/contracts") return null;
            inFlight.TrySetResult();
            await Task.Delay(700, ct);   // throws if the write was tied to the browser's connection
            return null;
        };
        using var gone = new CancellationTokenSource();
        var csrf = (await app.App.SessionAsync()).GetProperty("csrfToken").GetString()!;
        using var request = new HttpRequestMessage(HttpMethod.Post, Base) { Content = JsonContent.Create(CatalogApp.Publish("orders.order-submitted", "1.11", schema, hash)) };
        request.Headers.Add("X-CSRF-TOKEN", csrf);
        var sending = app.Client.SendAsync(request, gone.Token);
        await inFlight.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await gone.CancelAsync();   // the browser goes away mid-write
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => sending);

        for (var i = 0; i < 100 && !(await app.Registry.HeldAsync()).Any(h => h.Version == "1.11"); i++) await Task.Delay(100);
        Assert.Contains(await app.Registry.HeldAsync(), h => h is { Name: "orders.order-submitted", Version: "1.11" });
        for (var i = 0; i < 100 && app.App.Audit.Records.All(r => r.Result is null); i++) await Task.Delay(100);
        Assert.Equal(AuditResults.Accepted, Assert.Single(app.App.Audit.Records).Result);   // the outcome was still recorded
    }

    /// <summary>A valid, empty JSON list that is padded with spaces to <c>length</c> bytes: it parses, so only the size limit can stop it.</summary>
    private sealed class EndlessStream(long length) : Stream
    {
        private long _sent;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count)
        {
            var n = (int)Math.Min(count, length - _sent);
            for (var i = 0; i < n; i++, _sent++) buffer[offset + i] = _sent == 0 ? (byte)'[' : _sent == length - 1 ? (byte)']' : (byte)' ';
            return n;
        }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
