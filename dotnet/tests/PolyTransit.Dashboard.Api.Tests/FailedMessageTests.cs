using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Audit;
using PolyTransit.Dashboard.Providers;
using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>US-012: the failed-message list, the detail and the audited, redacted payload reveal.</summary>
public sealed class FailedMessageTests : IAsyncLifetime
{
    private const string Sentinel = "PAYLOAD-SENTINEL-4471";
    private const string Secret = "4111111111111111";

    private FakeIdp _idp = null!;

    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private static readonly DateTimeOffset At = DateTimeOffset.Parse("2026-12-31T10:00:00Z");

    private static string Card(string id = "o-1") => $"{{\"orderId\":\"{id}\",\"note\":\"{Sentinel}\",\"card\":{{\"number\":\"{Secret}\",\"holder\":\"A Person\"}},\"items\":[{{\"sku\":\"x\",\"Secret\":\"s1\"}},{{\"sku\":\"y\",\"secret\":\"s2\"}}]}}";

    private async Task<DashApp> AppAsync(string[] groups, Func<string, int, IFailedMessageProvider> make, int providers = 1, Action<Dictionary<string, string?>>? tune = null, TimeProvider? clock = null,
        Action<IServiceCollection>? more = null, bool redact = true)
    {
        _idp.Groups = [.. groups];
        var app = DashApp.Create(_idp, settings =>
        {
            for (var i = 1; i < providers; i++)
            {
                settings[$"Dashboard:Environments:0:Providers:{i}:Type"] = "rabbitmq";
                settings[$"Dashboard:Environments:0:Providers:{i}:AmqpUri"] = "amqp://user:amqp-secret-value@localhost:5672/";
                settings[$"Dashboard:Environments:0:Providers:{i}:Destinations:0:Id"] = "x";
                settings[$"Dashboard:Environments:0:Providers:{i}:Destinations:0:Kind"] = "event";
                settings[$"Dashboard:Environments:0:Providers:{i}:Destinations:0:Queue"] = "billing.OrderPlaced._error";
            }
            if (redact)
            {
                settings["Dashboard:Environments:0:RedactPaths:0"] = "$.card.number";
                settings["Dashboard:Environments:0:RedactPaths:1"] = "$.items[*].secret";
            }
            tune?.Invoke(settings);
        }, clock, services =>
        {
            services.RemoveAll<IFailedMessageProviderFactory>();
            services.AddSingleton<IFailedMessageProviderFactory>(new ScriptedProviderFactory(make));
            more?.Invoke(services);
        });
        await app.SignInAsync();
        return app;
    }

    private static InspectableProvider Rabbit(string env, params DashboardFailedMessage[] messages) =>
        new InspectableProvider("rabbitmq", env, InspectionEffect.GetAndRequeue).Add("errors", messages: messages);

    private static async Task<JsonElement> Json(HttpResponseMessage r) => await r.Content.ReadFromJsonAsync<JsonElement>();

    private static async Task<HttpResponseMessage> RevealAsync(DashApp app, string env, string provider, string destination, string id)
    {
        var token = (await app.SessionAsync()).GetProperty("csrfToken").GetString()!;
        using var request = new HttpRequestMessage(HttpMethod.Post, $"/api/environments/{env}/failed/{provider}/{destination}/reveal?messageId={Uri.EscapeDataString(id)}");
        request.Headers.Add("X-CSRF-TOKEN", token);
        return await app.Client.SendAsync(request);
    }

    private static InspectableProvider.Call[] PayloadCalls(InspectableProvider p) => [.. p.Calls.Where(c => c.IncludePayload)];

    // ---- the list ------------------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task All_three_transports_appear_in_one_shape_with_their_own_stage_and_source()
    {
        var rabbit = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", at: At));
        var azure = new InspectableProvider("azure-service-bus", "prod").Add("dlq", FailureSource.TransferDeadLetter, messages: InspectableProvider.Msg("azure-service-bus", "prod", "dlq", "a-1", stage: FailureStage.Forwarding, at: At.AddMinutes(-1)));
        var aws = new InspectableProvider("aws-sns-sqs", "prod", InspectionEffect.ReceiveAndRelease).Add("sdl", FailureSource.SubscriptionDeliveryDeadLetter, messages: InspectableProvider.Msg("aws-sns-sqs", "prod", "sdl", "s-1", stage: FailureStage.PublishToSubscription, at: At.AddMinutes(-2)));
        await using var app = await AppAsync(["ops-viewers"], (_, i) => new IFailedMessageProvider[] { rabbit, azure, aws }[i], providers: 3);

        var list = await Json(await app.Client.GetAsync("/api/environments/prod/failed"));
        var items = list.GetProperty("items").EnumerateArray().ToList();
        Assert.Equal(["r-1", "a-1", "s-1"], items.Select(i => i.GetProperty("messageId").GetString()));   // newest failure first
        Assert.Equal(["consumerProcessing", "forwarding", "publishToSubscription"], items.Select(i => i.GetProperty("stage").GetString()));
        Assert.Equal(["consumerParking", "transferDeadLetter", "subscriptionDeliveryDeadLetter"], items.Select(i => i.GetProperty("source").GetString()));
        Assert.Equal(["getAndRequeue", "none", "receiveAndRelease"], items.Select(i => i.GetProperty("effect").GetString()).Order());
        var shape = items[0].EnumerateObject().Select(p => p.Name).Order().ToList();
        Assert.All(items, i => Assert.Equal(shape, i.EnumerateObject().Select(p => p.Name).Order().ToList()));   // one shape
    }

    [Fact]
    public async Task A_list_never_carries_a_payload_and_never_asks_the_provider_for_one()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: Card(), diagnostics: "[]", at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);

        var response = await app.Client.GetAsync("/api/environments/prod/failed");
        var text = await response.Content.ReadAsStringAsync();
        Assert.DoesNotContain(Sentinel, text);
        Assert.DoesNotContain(Secret, text);
        Assert.DoesNotContain("\"payload\"", text, StringComparison.OrdinalIgnoreCase);
        Assert.Empty(PayloadCalls(p));

        // The detail of a message is the same: no payload, even for a payload-reader.
        var detail = await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=r-1");
        Assert.Equal(HttpStatusCode.OK, detail.StatusCode);
        var detailText = await detail.Content.ReadAsStringAsync();
        Assert.DoesNotContain(Sentinel, detailText);
        Assert.DoesNotContain("\"payload\"", detailText, StringComparison.OrdinalIgnoreCase);
        Assert.Empty(PayloadCalls(p));
    }

    [Fact]
    public async Task Paging_is_bounded_and_later_pages_do_not_inspect_the_broker_again()
    {
        var p = new InspectableProvider("rabbitmq", "prod", InspectionEffect.GetAndRequeue).Add("errors").Fill("errors", 120, "m");
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p);

        var first = await Json(await app.Client.GetAsync("/api/environments/prod/failed?pageSize=50"));
        Assert.Equal(50, first.GetProperty("items").GetArrayLength());
        Assert.Equal(120, first.GetProperty("total").GetInt32());
        var second = await Json(await app.Client.GetAsync("/api/environments/prod/failed?token=" + first.GetProperty("nextToken").GetString() + "&pageSize=50"));
        var third = await Json(await app.Client.GetAsync("/api/environments/prod/failed?token=" + second.GetProperty("nextToken").GetString() + "&pageSize=50"));
        Assert.Equal(20, third.GetProperty("items").GetArrayLength());
        Assert.Equal(JsonValueKind.Null, third.GetProperty("nextToken").ValueKind);
        var ids = new[] { first, second, third }.SelectMany(x => x.GetProperty("items").EnumerateArray().Select(i => i.GetProperty("messageId").GetString())).ToList();
        Assert.Equal(120, ids.Distinct().Count());   // no repeats, no gaps
        Assert.Single(p.Calls);                      // one inspection for three pages

        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync("/api/environments/prod/failed?pageSize=201")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync("/api/environments/prod/failed?pageSize=0")).StatusCode);
    }

    [Fact]
    public async Task A_scan_that_stops_early_says_it_is_incomplete_and_how_many_were_examined()
    {
        var p = new InspectableProvider("rabbitmq", "prod").Add("a").Add("b").Add("c").Add("d").Fill("a", 250, "a").Fill("b", 250, "b").Fill("c", 250, "c").Fill("d", 5, "d");
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p);

        var scan = (await Json(await app.Client.GetAsync("/api/environments/prod/failed"))).GetProperty("scan");
        Assert.True(scan.GetProperty("incomplete").GetBoolean());
        Assert.Equal(500, scan.GetProperty("examined").GetInt32());   // 200 + 200 + 100: the cap, not what exists
        var destinations = scan.GetProperty("destinations").EnumerateArray().ToList();
        Assert.Equal([200, 200, 100, 0], destinations.Select(d => d.GetProperty("examined").GetInt32()));
        Assert.True(destinations[3].GetProperty("notExamined").GetBoolean());   // never reached: said so, not shown as empty
        Assert.All(p.Calls, c => Assert.True(c.Limit <= 200));
    }

    [Fact]
    public async Task A_complete_scan_is_not_called_incomplete()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", at: At));
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p);
        var scan = (await Json(await app.Client.GetAsync("/api/environments/prod/failed"))).GetProperty("scan");
        Assert.False(scan.GetProperty("incomplete").GetBoolean());
        Assert.Equal(1, scan.GetProperty("examined").GetInt32());
    }

    [Fact]
    public async Task One_destination_the_identity_may_not_read_does_not_hide_the_others()
    {
        var p = new InspectableProvider("rabbitmq", "prod").Add("denied").Add("fine", messages: InspectableProvider.Msg("rabbitmq", "prod", "fine", "ok-1", at: At)).Add("closed", inspect: Capability.No("Transfer dead letters are not enabled."));
        p.Failures["denied"] = new FailedMessageProviderException(ProviderFailureKind.PermissionDenied, "broker said: AccessKey=AKIA-SECRET is not allowed", new Exception());
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p);

        var body = await (await app.Client.GetAsync("/api/environments/prod/failed")).Content.ReadAsStringAsync();
        Assert.DoesNotContain("AKIA-SECRET", body);   // the facade's words for a refusal, never the broker's
        var list = JsonDocument.Parse(body).RootElement;
        Assert.Equal(["ok-1"], list.GetProperty("items").EnumerateArray().Select(i => i.GetProperty("messageId").GetString()));
        var destinations = list.GetProperty("scan").GetProperty("destinations").EnumerateArray().ToDictionary(d => d.GetProperty("destination").GetString()!);
        Assert.Equal("permissionDenied", destinations["denied"].GetProperty("errorKind").GetString());
        Assert.Equal("unsupported", destinations["closed"].GetProperty("errorKind").GetString());
        Assert.Contains("not enabled", destinations["closed"].GetProperty("error").GetString());
        Assert.DoesNotContain(p.Calls, c => c.Destination == "closed");   // an unsupported destination is not touched
        Assert.True(list.GetProperty("scan").GetProperty("incomplete").GetBoolean());
    }

    [Fact]
    public async Task Filters_narrow_by_contract_stage_application_and_destination()
    {
        var p = new InspectableProvider("rabbitmq", "prod").Add("errors", contract: null, application: null,
            messages:
            [
                InspectableProvider.Msg("rabbitmq", "prod", "errors", "a", contract: "orders.order-submitted", stage: FailureStage.ConsumerProcessing, at: At),
                InspectableProvider.Msg("rabbitmq", "prod", "errors", "b", contract: "payments.invoice-paid", stage: FailureStage.Validation, consumer: "ledger", at: At),
                InspectableProvider.Msg("rabbitmq", "prod", "errors", "c", contract: "orders.order-submitted", stage: null, at: At),
            ]).Add("other", messages: InspectableProvider.Msg("rabbitmq", "prod", "other", "d", at: At));
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p);

        async Task<string[]> Ids(string query) => [.. (await Json(await app.Client.GetAsync("/api/environments/prod/failed" + query))).GetProperty("items").EnumerateArray().Select(i => i.GetProperty("messageId").GetString()!).Order()];
        Assert.Equal(["a", "c"], await Ids("?contract=orders.order-submitted"));   // "other" is configured for another contract, so it is not even asked
        Assert.Equal(["b"], await Ids("?stage=validation"));
        Assert.Equal(["c"], await Ids("?stage=unknown"));   // a message whose stage cannot be told
        Assert.Equal(["b"], await Ids("?application=ledger"));
        Assert.Equal(["d"], await Ids("?destination=other"));
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync("/api/environments/prod/failed?stage=nonsense")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync("/api/environments/prod/failed?source=nonsense")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync("/api/environments/prod/failed?contract=" + new string('x', 300))).StatusCode);
    }

    [Fact]
    public async Task A_message_id_lookup_searches_only_the_allowed_destinations_of_that_environment()
    {
        var prod = new InspectableProvider("rabbitmq", "prod").Add("errors", messages: InspectableProvider.Msg("rabbitmq", "prod", "errors", "m-prod", at: At));
        var staging = new InspectableProvider("rabbitmq", "staging").Add("errors", messages: InspectableProvider.Msg("rabbitmq", "staging", "errors", "m-staging", at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-replayers"], (env, _) => env == "prod" ? prod : staging);

        var hit = await Json(await app.Client.GetAsync("/api/environments/prod/failed?messageId=m-prod"));
        Assert.Equal(["m-prod"], hit.GetProperty("items").EnumerateArray().Select(i => i.GetProperty("messageId").GetString()));
        var before = prod.Calls.Count;

        // Present only in staging: not found in prod, and prod's lookup never touched staging.
        var miss = await Json(await app.Client.GetAsync("/api/environments/prod/failed?messageId=m-staging"));
        Assert.Equal(0, miss.GetProperty("items").GetArrayLength());
        Assert.Empty(staging.Calls);
        var asked = prod.Calls.Skip(before).ToList();
        Assert.NotEmpty(asked);
        Assert.All(asked, c => Assert.Equal(["m-staging"], c.Ids));   // asked for that id, bounded to the id (no listing)
    }

    [Fact]
    public async Task A_cursor_of_another_user_an_expired_one_and_a_made_up_one_are_all_refused_alike()
    {
        var clock = new Clock(DateTimeOffset.UtcNow);   // sign-in tokens are issued in real time
        var p = new InspectableProvider("rabbitmq", "prod").Add("errors").Fill("errors", 80, "m");
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p, clock: clock);
        var first = await Json(await app.Client.GetAsync("/api/environments/prod/failed?pageSize=50"));
        var cursor = first.GetProperty("nextToken").GetString()!;

        foreach (var bad in new[] { "garbage", "abc.1", cursor.Split('.')[0] + ".999999", cursor.Split('.')[0] + ".-1" })
        {
            var refused = await app.Client.GetAsync("/api/environments/prod/failed?token=" + bad);
            Assert.Equal(HttpStatusCode.BadRequest, refused.StatusCode);
            var refusedText = await refused.Content.ReadAsStringAsync();
            Assert.True(refusedText.Contains("snapshot-expired"), $"cursor '{bad}' answered: '{refusedText}'");
        }
        // Another environment: same answer.
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync("/api/environments/staging/failed?token=" + cursor)).StatusCode);

        // Expired.
        clock.Advance(FailedMessageEndpointsLifetime + TimeSpan.FromSeconds(1));
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync("/api/environments/prod/failed?token=" + cursor)).StatusCode);
    }

    private static readonly TimeSpan FailedMessageEndpointsLifetime = Api.Failed.FailedMessageSnapshots.Lifetime;

    [Fact]
    public async Task Snapshots_belong_to_the_user_who_took_them()
    {
        var clock = new Clock(At);
        var store = new Api.Failed.FailedMessageSnapshots(clock);
        var snapshot = store.Add("alice", "prod", [], [], 0, false);
        var cursor = Api.Failed.FailedMessageSnapshots.Cursor(snapshot, 0);
        Assert.NotNull(store.Find(cursor, "alice", "prod"));
        Assert.Null(store.Find(cursor, "bob", "prod"));
        Assert.Null(store.Find(cursor, "alice", "staging"));

        for (var i = 0; i < 10; i++) store.Add("alice", "prod", [], [], 0, false);
        Assert.Null(store.Find(cursor, "alice", "prod"));   // one user cannot keep more than a few
        var fresh = store.Add("carol", "prod", [], [], 0, false);
        for (var i = 0; i < Api.Failed.FailedMessageSnapshots.Overall + 20; i++) store.Add("user-" + i, "prod", [], [], 0, false);
        Assert.Null(store.Find(Api.Failed.FailedMessageSnapshots.Cursor(fresh, 0), "carol", "prod"));   // the store as a whole is bounded too
        var last = store.Add("dave", "prod", [], [], 0, false);
        clock.Advance(Api.Failed.FailedMessageSnapshots.Lifetime + TimeSpan.FromSeconds(1));
        Assert.Null(store.Find(Api.Failed.FailedMessageSnapshots.Cursor(last, 0), "dave", "prod"));
    }

    // ---- the detail ----------------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task The_detail_shows_every_field_and_says_which_the_broker_did_not_give()
    {
        var m = InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", at: At, diagnostics: "{\"errors\":[\"x\"]}") with { Attempts = null, ReplayCount = 2 };
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => Rabbit("prod", m));
        var detail = (await Json(await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=r-1"))).GetProperty("item");
        Assert.Equal("orders.order-submitted", detail.GetProperty("contract").GetString());
        Assert.Equal("1.0", detail.GetProperty("contractVersion").GetString());
        Assert.Equal("handler threw", detail.GetProperty("reason").GetString());
        Assert.Equal(2, detail.GetProperty("replayCount").GetInt32());
        Assert.Equal(JsonValueKind.Null, detail.GetProperty("attempts").ValueKind);
        Assert.Equal("getAndRequeue", detail.GetProperty("inspectionEffect").GetString());
        Assert.Equal("exact", detail.GetProperty("quality").GetProperty("MessageId").GetString());
    }

    [Fact]
    public async Task An_unparseable_message_shows_stage_unknown_and_that_its_payload_is_not_retrievable()
    {
        var m = InspectableProvider.Msg("rabbitmq", "prod", "errors", "bad-1", payload: null, stage: null, contract: null, version: null, retrievable: false, at: At, diagnostics: "envelope could not be read");
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => Rabbit("prod", m));
        var detail = await Json(await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=bad-1"));
        Assert.Equal("unknown", detail.GetProperty("item").GetProperty("stage").GetString());
        Assert.False(detail.GetProperty("item").GetProperty("payloadRetrievable").GetBoolean());
        Assert.Equal("envelope could not be read", detail.GetProperty("item").GetProperty("diagnostics").GetString());
        Assert.Equal("no-contract", detail.GetProperty("registration").GetProperty("state").GetString());

        var reveal = await RevealAsync(app, "prod", "rabbitmq", "errors", "bad-1");
        Assert.Equal(HttpStatusCode.Conflict, reveal.StatusCode);
        Assert.Equal("payload-unavailable", (await Json(reveal)).GetProperty("code").GetString());
        Assert.Equal(AuditResults.Failed, app.Audit.Records.Single().Result);
    }

    [Fact]
    public async Task Diagnostics_in_the_detail_are_redacted_too_so_a_viewer_never_sees_a_sensitive_value()
    {
        var m = InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", at: At, diagnostics: "{\"errors\":[\"bad card\"],\"card\":{\"number\":\"" + Secret + "\"}}");
        await using var app = await AppAsync(["ops-viewers"], (_, _) => Rabbit("prod", m));
        var text = await (await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=r-1")).Content.ReadAsStringAsync();
        Assert.DoesNotContain(Secret, text);
        Assert.Contains("bad card", text);   // the rest of the diagnostics is still there
    }

    [Theory]
    [InlineData("order/123")]
    [InlineData("a%2Fb")]
    [InlineData("100%")]
    [InlineData("x+y z")]
    [InlineData("v1.2.3")]
    [InlineData("ünï/ø?#&=")]
    public async Task A_message_id_with_awkward_characters_can_be_opened_and_revealed(string id)
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", id, payload: Card(), at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        var detail = await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=" + Uri.EscapeDataString(id));
        Assert.Equal(HttpStatusCode.OK, detail.StatusCode);
        Assert.Equal(id, (await Json(detail)).GetProperty("item").GetProperty("messageId").GetString());
        var reveal = await RevealAsync(app, "prod", "rabbitmq", "errors", id);
        Assert.Equal(HttpStatusCode.OK, reveal.StatusCode);
        Assert.Equal([id], Assert.Single(app.Audit.Records).MessageIds);
    }

    [Fact]
    public async Task A_destination_that_cannot_be_inspected_makes_the_list_incomplete_and_is_named()
    {
        var p = new InspectableProvider("rabbitmq", "prod").Add("empty").Add("closed", inspect: Capability.No("Transfer dead letters are not enabled."));
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p);
        var scan = (await Json(await app.Client.GetAsync("/api/environments/prod/failed"))).GetProperty("scan");
        Assert.True(scan.GetProperty("incomplete").GetBoolean());   // a whole destination was not read
        Assert.Equal("unsupported", scan.GetProperty("destinations").EnumerateArray().Single(d => d.GetProperty("destination").GetString() == "closed").GetProperty("errorKind").GetString());
    }

    [Fact]
    public async Task A_destination_that_can_never_be_read_is_not_blamed_on_the_scan_limit()
    {
        var p = new InspectableProvider("rabbitmq", "prod").Add("a").Fill("a", 300, "a").Add("b").Fill("b", 300, "b").Add("c").Fill("c", 300, "c").Add("closed", inspect: Capability.No("Not enabled."));
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p);
        var closed = (await Json(await app.Client.GetAsync("/api/environments/prod/failed"))).GetProperty("scan").GetProperty("destinations").EnumerateArray().Single(d => d.GetProperty("destination").GetString() == "closed");
        Assert.Equal("unsupported", closed.GetProperty("errorKind").GetString());
        Assert.False(closed.GetProperty("notExamined").GetBoolean());
    }

    [Fact]
    public async Task A_payload_that_grows_when_it_is_formatted_past_the_limit_is_refused_too()
    {
        var payload = "[" + string.Join(",", Enumerable.Repeat("1", 300_000)) + "]";   // about 600 KB sent, well over 1 MiB once indented
        Assert.True(payload.Length < 1024 * 1024);
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "grows", payload: payload, at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        var response = await RevealAsync(app, "prod", "rabbitmq", "errors", "grows");
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("payload-too-large", (await Json(response)).GetProperty("code").GetString());
        Assert.Equal(AuditResults.Rejected, Assert.Single(app.Audit.Records).Result);
    }

    [Fact]
    public async Task Free_text_is_for_a_payload_reader_only_a_viewer_gets_structure_not_prose()
    {
        const string Quoted = "ssn 123-45-6789";
        var plain = InspectableProvider.Msg("rabbitmq", "prod", "errors", "t-1", at: At, reason: "Cannot parse " + Quoted, diagnostics: "Handler failed: {\"ssn\":\"123-45-6789\"}");
        var structured = InspectableProvider.Msg("rabbitmq", "prod", "errors", "t-2", at: At, reason: "bad", diagnostics: "{\"errors\":[\"x\"]}");
        await using var viewer = await AppAsync(["ops-viewers"], (_, _) => Rabbit("prod", plain, structured));
        var list = await Json(await viewer.Client.GetAsync("/api/environments/prod/failed"));
        Assert.True(list.GetProperty("textWithheld").GetBoolean());
        Assert.All(list.GetProperty("items").EnumerateArray(), i => Assert.Equal(JsonValueKind.Null, i.GetProperty("reason").ValueKind));
        var raw = await viewer.Client.GetStringAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=t-1");
        Assert.DoesNotContain("123-45-6789", raw);
        var item = JsonDocument.Parse(raw).RootElement.GetProperty("item");
        Assert.True(item.GetProperty("textWithheld").GetBoolean());
        Assert.Equal(JsonValueKind.Null, item.GetProperty("reason").ValueKind);
        Assert.Equal(JsonValueKind.Null, item.GetProperty("description").ValueKind);
        Assert.Equal(JsonValueKind.Null, item.GetProperty("diagnostics").ValueKind);
        // A diagnostic that is one JSON document stays visible (redacted by RedactPaths).
        var s = (await Json(await viewer.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=t-2"))).GetProperty("item");
        Assert.Contains("errors", s.GetProperty("diagnostics").GetString());
        Assert.Equal(JsonValueKind.Null, s.GetProperty("reason").ValueKind);

        await using var reader = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => Rabbit("prod", plain));
        var readerList = await Json(await reader.Client.GetAsync("/api/environments/prod/failed"));
        Assert.False(readerList.GetProperty("textWithheld").GetBoolean());
        Assert.Contains(Quoted, readerList.GetProperty("items")[0].GetProperty("reason").GetString());
        var full = (await Json(await reader.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=t-1"))).GetProperty("item");
        Assert.Contains("Handler failed", full.GetProperty("diagnostics").GetString());
    }

    [Fact]
    public async Task A_long_reason_is_cut_and_marked_so_it_cannot_break_a_page()
    {
        var m = InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", at: At, reason: new string('x', 6000));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => Rabbit("prod", m));
        var row = (await Json(await app.Client.GetAsync("/api/environments/prod/failed"))).GetProperty("items")[0].GetProperty("reason").GetString()!;
        Assert.Equal(501, row.Length);
        Assert.EndsWith("…", row);
        var detail = (await Json(await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=r-1"))).GetProperty("item").GetProperty("reason").GetString()!;
        Assert.Equal(4001, detail.Length);
    }

    [Fact]
    public async Task A_payload_the_provider_says_is_not_retrievable_is_never_revealed_even_if_some_text_came_with_it()
    {
        var m = InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: "{\"a\":\"" + Sentinel + "\"}", retrievable: false, at: At);
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => Rabbit("prod", m));
        var response = await RevealAsync(app, "prod", "rabbitmq", "errors", "r-1");
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.DoesNotContain(Sentinel, await response.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task A_message_that_is_gone_is_not_found_not_an_error()
    {
        var p = Rabbit("prod");
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=replayed-by-someone")).StatusCode);
        var reveal = await RevealAsync(app, "prod", "rabbitmq", "errors", "replayed-by-someone");
        Assert.Equal(HttpStatusCode.NotFound, reveal.StatusCode);
        var record = Assert.Single(app.Audit.Records);
        Assert.Equal(AuditResults.Rejected, record.Result);   // the attempt is recorded
        Assert.Equal("not-found", record.Outcomes.Single().Outcome);
    }

    [Fact]
    public async Task The_detail_says_whether_the_contract_version_is_registered()
    {
        await using var app = await CatalogApp.StartAsync(_idp, ["ops-viewers"], more: s =>
        {
            s.RemoveAll<IFailedMessageProviderFactory>();
            s.AddSingleton<IFailedMessageProviderFactory>(new ScriptedProviderFactory((env, _) => Rabbit(env,
                InspectableProvider.Msg("rabbitmq", env, "errors", "known", contract: "orders.order-submitted", version: "1.0", at: At),
                InspectableProvider.Msg("rabbitmq", env, "errors", "future", contract: "orders.order-submitted", version: "7.0", at: At),
                InspectableProvider.Msg("rabbitmq", env, "errors", "odd", contract: "NotAContract", version: "banana", at: At))));
        });
        await app.Registry.SeedAsync("orders.order-submitted", "1.0", CatalogApp.Schema());

        async Task<string> State(string id) => (await Json(await app.Client.GetAsync($"/api/environments/prod/failed/rabbitmq/errors?messageId={id}"))).GetProperty("registration").GetProperty("state").GetString()!;
        Assert.Equal("registered", await State("known"));
        Assert.Equal("not-registered", await State("future"));
        Assert.Equal("unknown", await State("odd"));
    }

    [Fact]
    public async Task Without_a_registry_the_detail_says_so()
    {
        await using var app = await AppAsync(["ops-viewers"], (_, _) => Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", at: At)));
        var detail = await Json(await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=r-1"));
        Assert.Equal("registry-not-configured", detail.GetProperty("registration").GetProperty("state").GetString());
    }

    // ---- who may see what ----------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_viewer_cannot_reveal_a_payload_and_nothing_is_read()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: Card(), at: At));
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p);
        var reveal = await RevealAsync(app, "prod", "rabbitmq", "errors", "r-1");
        Assert.Equal(HttpStatusCode.Forbidden, reveal.StatusCode);
        Assert.DoesNotContain(Sentinel, await reveal.Content.ReadAsStringAsync());
        Assert.Empty(p.Calls);
        var record = Assert.Single(app.Audit.Records);
        Assert.Equal((AuditActions.PayloadReveal, AuditResults.Denied), (record.Action, record.Result));   // the attempt is recorded as denied
    }

    [Theory]
    [InlineData("ops-replayers")]
    [InlineData("ops-repairers")]
    [InlineData("ops-audit")]
    public async Task No_other_role_implies_the_right_to_read_payloads(string group)
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: Card(), at: At));
        await using var app = await AppAsync(["ops-viewers", group], (_, _) => p);
        Assert.Equal(HttpStatusCode.Forbidden, (await RevealAsync(app, "prod", "rabbitmq", "errors", "r-1")).StatusCode);
        Assert.Empty(PayloadCalls(p));
    }

    [Fact]
    public async Task A_payload_reader_reveals_one_message_with_sensitive_paths_replaced_and_one_audit_record()
    {
        var p = Rabbit("prod",
            InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: Card("o-1"), diagnostics: "{\"card\":{\"number\":\"" + Secret + "\"}}", at: At),
            InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-2", payload: Card("o-2"), at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);

        var response = await RevealAsync(app, "prod", "rabbitmq", "errors", "r-1");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var text = await response.Content.ReadAsStringAsync();
        Assert.DoesNotContain(Secret, text);   // the browser never receives it
        Assert.Contains(Sentinel, text);       // unredacted parts are there
        var body = JsonDocument.Parse(text).RootElement;
        var payload = JsonDocument.Parse(body.GetProperty("payload").GetString()!).RootElement;
        Assert.Equal("[redacted]", payload.GetProperty("card").GetProperty("number").GetString());
        Assert.Equal("A Person", payload.GetProperty("card").GetProperty("holder").GetString());
        Assert.All(payload.GetProperty("items").EnumerateArray(), i => Assert.Equal("[redacted]", i.EnumerateObject().Single(x => x.Name.Equals("secret", StringComparison.OrdinalIgnoreCase)).Value.GetString()));   // also the differently-cased one
        Assert.Equal(3, body.GetProperty("redactions").GetInt32());
        Assert.DoesNotContain(Secret, body.GetProperty("diagnostics").GetString());   // diagnostics too

        // That one message only: the facade was asked for r-1 alone.
        var call = Assert.Single(PayloadCalls(p));
        Assert.Equal(["r-1"], call.Ids);

        // One audit record, naming the message, never its content.
        var record = Assert.Single(app.Audit.Records);
        Assert.Equal((AuditActions.PayloadReveal, AuditResults.Accepted, "prod", "rabbitmq", "errors"), (record.Action, record.Result, record.Environment, record.Provider, record.Destination));
        Assert.Equal(["r-1"], record.MessageIds);
        Assert.Equal("user-1", record.Actor.Subject);
        var recorded = JsonSerializer.Serialize(record);
        Assert.DoesNotContain(Sentinel, recorded);
        Assert.DoesNotContain(Secret, recorded);
    }

    [Fact]
    public async Task Redaction_is_off_when_no_path_is_configured_and_the_payload_is_shown_as_it_is()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: "not json at all " + Sentinel, at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p, redact: false);
        var body = await Json(await RevealAsync(app, "prod", "rabbitmq", "errors", "r-1"));
        Assert.Equal("not json at all " + Sentinel, body.GetProperty("payload").GetString());
        Assert.False(body.GetProperty("redactionConfigured").GetBoolean());
    }

    [Fact]
    public async Task A_payload_that_cannot_be_checked_against_the_redaction_rules_is_withheld_not_shown_raw()
    {
        var p = Rabbit("prod",
            InspectableProvider.Msg("rabbitmq", "prod", "errors", "text", payload: "card " + Secret, at: At),
            InspectableProvider.Msg("rabbitmq", "prod", "errors", "dup", payload: "{\"card\":{\"number\":\"" + Secret + "\"},\"card\":{\"number\":\"" + Secret + "\"}}", at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        foreach (var id in new[] { "text", "dup" })
        {
            var response = await RevealAsync(app, "prod", "rabbitmq", "errors", id);
            Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
            var text = await response.Content.ReadAsStringAsync();
            Assert.DoesNotContain(Secret, text);
            Assert.Equal("payload-withheld", JsonDocument.Parse(text).RootElement.GetProperty("code").GetString());
        }
        Assert.All(app.Audit.Records, r => Assert.Equal(AuditResults.Rejected, r.Result));
    }

    [Fact]
    public async Task The_size_limit_counts_bytes_not_characters()
    {
        var payload = "{\"a\":\"" + new string('\u4e2d', 400_000) + "\"}";   // 400k characters, about 1.2 MB as UTF-8
        Assert.True(payload.Length < 1024 * 1024);
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "cjk", payload: payload, at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        var response = await RevealAsync(app, "prod", "rabbitmq", "errors", "cjk");
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("payload-too-large", (await Json(response)).GetProperty("code").GetString());
    }

    [Fact]
    public async Task A_broker_header_of_any_length_cannot_make_a_page_unreadable()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "long", at: At, version: new string('9', 300), contract: new string('c', 5000), consumer: new string('a', 5000)));
        await using var app = await AppAsync(["ops-viewers"], (_, _) => p);
        var row = (await Json(await app.Client.GetAsync("/api/environments/prod/failed"))).GetProperty("items").EnumerateArray().Single();
        Assert.True(row.GetProperty("contractVersion").GetString()!.Length <= 50);
        Assert.True(row.GetProperty("contract").GetString()!.Length <= 600);
        Assert.True(row.GetProperty("consumerApplication").GetString()!.Length <= 600);
        var item = (await Json(await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=long"))).GetProperty("item");
        Assert.True(item.GetProperty("contractVersion").GetString()!.Length <= 50);
        Assert.True(item.GetProperty("contract").GetString()!.Length <= 600);
    }

    [Fact]
    public async Task A_provider_that_cannot_list_destinations_is_answered_like_the_other_endpoints_on_reveal()
    {
        var p = Rabbit("prod");
        p.ListFailure = new FailedMessageProviderException(ProviderFailureKind.PermissionDenied, "no");
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        var response = await RevealAsync(app, "prod", "rabbitmq", "errors", "m");
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
    }

    [Fact]
    public async Task An_oversized_payload_is_refused_not_cut()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "big", payload: "{\"a\":\"" + new string('x', 1024 * 1024) + "\"}", at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        var response = await RevealAsync(app, "prod", "rabbitmq", "errors", "big");
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("payload-too-large", (await Json(response)).GetProperty("code").GetString());
    }

    [Fact]
    public async Task When_the_reveal_cannot_be_recorded_nothing_is_read()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: Card(), at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        app.Audit.Unavailable = true;
        var response = await RevealAsync(app, "prod", "rabbitmq", "errors", "r-1");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.Empty(p.Calls);
        Assert.DoesNotContain(Sentinel, await response.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task When_the_outcome_cannot_be_recorded_the_payload_is_not_sent()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: Card(), at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p, more: s =>
        {
            s.RemoveAll<IAuditTrail>();
            s.AddSingleton<IAuditTrail>(sp => new FailingCompletion(sp.GetRequiredService<InMemoryAuditTrail>()));
            s.AddSingleton(sp => new InMemoryAuditTrail());
        });
        var response = await RevealAsync(app, "prod", "rabbitmq", "errors", "r-1");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.DoesNotContain(Sentinel, await response.Content.ReadAsStringAsync());
        Assert.DoesNotContain(Secret, await response.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task A_reveal_needs_the_csrf_token()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: Card(), at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        var response = await app.Client.PostAsync("/api/environments/prod/failed/rabbitmq/errors/reveal?messageId=r-1", null);
        Assert.True(response.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.Forbidden);
        Assert.Empty(p.Calls);
        Assert.Empty(app.Audit.Records);
    }

    [Fact]
    public async Task An_environment_the_user_may_not_see_and_an_unknown_destination_are_not_found()
    {
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: Card(), at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);   // staging is for replayers
        foreach (var url in new[] { "/api/environments/staging/failed", "/api/environments/staging/failed/rabbitmq/errors?messageId=r-1", "/api/environments/nope/failed", "/api/environments/prod/failed/rabbitmq/other?messageId=r-1", "/api/environments/prod/failed/kafka/errors?messageId=r-1" })
            Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync(url)).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await RevealAsync(app, "staging", "rabbitmq", "errors", "r-1")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await RevealAsync(app, "prod", "rabbitmq", "other", "r-1")).StatusCode);
        Assert.Empty(app.Audit.Records);   // nothing was revealed, so nothing to record
        Assert.Empty(p.Calls);
    }

    [Fact]
    public async Task A_provider_failure_on_reveal_is_recorded_and_the_answer_has_no_broker_text()
    {
        var p = Rabbit("prod");
        p.Failures["errors"] = new FailedMessageProviderException(ProviderFailureKind.Failed, "The provider call failed.", new Exception("amqp://user:amqp-secret-value@host"));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p);
        var response = await RevealAsync(app, "prod", "rabbitmq", "errors", "r-1");
        Assert.Equal(HttpStatusCode.BadGateway, response.StatusCode);
        Assert.DoesNotContain("amqp-secret-value", await response.Content.ReadAsStringAsync());
        Assert.Equal(AuditResults.Failed, Assert.Single(app.Audit.Records).Result);
    }

    [Fact]
    public async Task No_payload_content_reaches_the_logs()
    {
        var logs = new CapturingLogs();
        var p = Rabbit("prod", InspectableProvider.Msg("rabbitmq", "prod", "errors", "r-1", payload: Card(), diagnostics: "{\"card\":{\"number\":\"" + Secret + "\"}}", at: At),
            InspectableProvider.Msg("rabbitmq", "prod", "errors", "bad", payload: "not json " + Sentinel, at: At));
        await using var app = await AppAsync(["ops-viewers", "ops-payload"], (_, _) => p, more: s => { s.AddLogging(b => b.SetMinimumLevel(LogLevel.Trace)); s.AddSingleton<ILoggerProvider>(logs); });
        await app.Client.GetAsync("/api/environments/prod/failed");
        await app.Client.GetAsync("/api/environments/prod/failed/rabbitmq/errors?messageId=r-1");
        await RevealAsync(app, "prod", "rabbitmq", "errors", "r-1");
        await RevealAsync(app, "prod", "rabbitmq", "errors", "bad");   // withheld
        Assert.NotEmpty(logs.Lines);   // logging was on, so absence means something
        Assert.DoesNotContain(logs.Lines, l => l.Contains(Sentinel) || l.Contains(Secret));
    }

    // ---- redaction itself ----------------------------------------------------------------------------------------------------------------

    private static Api.Failed.PayloadRedactor Redactor(params string[] paths) =>
        new([.. paths.Select(p => Api.Failed.RedactionPath.TryParse(p, out var path, out var why) ? path! : throw new InvalidOperationException(why))]);

    [Theory]
    [InlineData("$.a", """{"a":1,"b":2}""", """{"a":"[redacted]","b":2}""")]
    [InlineData("a.b", """{"a":{"b":1,"c":2}}""", """{"a":{"b":"[redacted]","c":2}}""")]
    [InlineData("$.A", """{"a":1}""", """{"a":"[redacted]"}""")]
    [InlineData("$.items[*].s", """{"items":[{"s":1},{"s":2,"t":3}]}""", """{"items":[{"s":"[redacted]"},{"s":"[redacted]","t":3}]}""")]
    [InlineData("$.items.s", """{"items":[{"s":1}]}""", """{"items":[{"s":"[redacted]"}]}""")]
    [InlineData("$.list[*]", """{"list":[1,2],"x":1}""", """{"list":["[redacted]","[redacted]"],"x":1}""")]
    [InlineData("$.*.pin", """{"a":{"pin":1},"b":{"pin":2,"x":3}}""", """{"a":{"pin":"[redacted]"},"b":{"pin":"[redacted]","x":3}}""")]
    [InlineData("$.gone", """{"a":1}""", """{"a":1}""")]
    [InlineData("$.a", """{"a":null}""", """{"a":"[redacted]"}""")]
    [InlineData("$.card number", """{"card number":1,"x":2}""", """{"card number":"[redacted]","x":2}""")]
    [InlineData("$.$secret", """{"$secret":1}""", """{"$secret":"[redacted]"}""")]
    [InlineData("$.😀secret", """{"😀secret":1}""", """{"😀secret":"[redacted]"}""")]
    [InlineData("$.nom-é", """{"nom-é":1}""", """{"nom-é":"[redacted]"}""")]
    [InlineData("$[*].s", """[{"s":1},{"s":2,"t":3}]""", """[{"s":"[redacted]"},{"s":"[redacted]","t":3}]""")]
    [InlineData("$.grid[*][*]", """{"grid":[[1,2],[3]]}""", """{"grid":[["[redacted]","[redacted]"],["[redacted]"]]}""")]
    public void Redaction_replaces_only_what_the_path_names(string path, string input, string expected)
    {
        var outcome = Redactor(path).RedactPayload(input);
        Assert.False(outcome.Withheld);
        Assert.Equal(JsonNode.Parse(expected)!.ToJsonString(), JsonNode.Parse(outcome.Text!)!.ToJsonString());
    }

    [Theory]
    [InlineData("")]
    [InlineData("$")]
    [InlineData("$..a")]
    [InlineData("a..b")]
    [InlineData("a[0]")]
    [InlineData("$.a.")]
    [InlineData("a\tb")]
    [InlineData("a[*]*")]
    public void A_redaction_path_that_could_mean_something_else_is_refused(string path) => Assert.False(Api.Failed.RedactionPath.TryParse(path, out _, out _));

    [Fact]
    public void Deeply_nested_or_malformed_payloads_are_withheld_when_a_rule_exists()
    {
        var redactor = Redactor("$.a");
        Assert.True(redactor.RedactPayload(string.Concat(Enumerable.Repeat("[", 200)) + string.Concat(Enumerable.Repeat("]", 200))).Withheld);
        Assert.True(redactor.RedactPayload("{\"a\":").Withheld);
        Assert.True(redactor.RedactPayload("plain text").Withheld);
        Assert.False(Api.Failed.PayloadRedactor.None.RedactPayload("plain text").Withheld);
    }

    [Fact]
    public void Diagnostics_that_are_json_are_redacted_and_free_text_is_left_alone()
    {
        var redactor = Redactor("$.card");
        Assert.Equal("""{"card":"[redacted]"}""", redactor.RedactDiagnostics("""{"card":"4111"}"""));
        Assert.Equal("timed out after 30s", redactor.RedactDiagnostics("timed out after 30s"));
        Assert.Null(redactor.RedactDiagnostics(null));
        Assert.Contains("withheld", redactor.RedactDiagnostics("{\"card\":"));   // looks like JSON but cannot be checked
    }

    // ---- stand-ins -----------------------------------------------------------------------------------------------------------------------

    private sealed class Clock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan by) => _now += by;
    }

    private sealed class CapturingLogs : ILoggerProvider
    {
        private readonly object _gate = new();
        private readonly List<string> _lines = [];
        public IReadOnlyList<string> Lines { get { lock (_gate) return [.. _lines]; } }
        public ILogger CreateLogger(string categoryName) => new Sink(this);
        public void Dispose() { }

        private sealed class Sink(CapturingLogs owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                lock (owner._gate) owner._lines.Add(formatter(state, exception) + (exception is null ? "" : " " + exception));
            }
        }
    }

    /// <summary>Records the intent but fails when asked to complete: as a database that goes away mid-request would.</summary>
    private sealed class FailingCompletion(InMemoryAuditTrail inner) : IAuditTrail
    {
        public async Task<IAuditAction> BeginAsync(AuditIntent intent, CancellationToken ct = default) => new Failing(await inner.BeginAsync(intent, ct));
        public Task RecordDeniedAsync(AuditIntent intent, string? reason, CancellationToken ct = default) => inner.RecordDeniedAsync(intent, reason, ct);
        public Task<AuditPage> QueryAsync(AuditQuery query, CancellationToken ct = default) => inner.QueryAsync(query, ct);
        public Task<AuditRecord?> GetAsync(Guid id, bool includeRepairDiff, CancellationToken ct = default) => inner.GetAsync(id, includeRepairDiff, ct);

        private sealed class Failing(IAuditAction real) : IAuditAction
        {
            public Guid Id => real.Id;
            public Task CompleteAsync(AuditCompletion completion, CancellationToken ct = default) => throw new AuditUnavailableException("The audit store is unavailable.");
        }
    }
}
