using Microsoft.Extensions.Logging;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Api.Failed;
using PolyTransit.Dashboard.Audit;
using PolyTransit.Dashboard.Providers;
using PolyTransit.Transport;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>US-014: schema-aware repair and repost, against the real Contract Registry running in-process and a scripted provider.</summary>
public sealed class RepairTests : IAsyncLifetime
{
    private const string Check = "/api/environments/prod/failed/rabbitmq/errors/repair/check";
    private const string Send = "/api/environments/prod/failed/rabbitmq/errors/repair";
    private const string Contract = "orders.order-submitted";

    private static readonly string[] Repairer = ["ops-viewers", "ops-payload", "ops-repairers"];

    private FakeIdp _idp = null!;
    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private static readonly DateTimeOffset At = DateTimeOffset.Parse("2026-12-31T10:00:00Z");

    private static DashboardFailedMessage Msg(string id, string payload = "{\"orderId\":\"o-1\"}", string? contract = Contract) =>
        InspectableProvider.Msg("rabbitmq", "prod", "errors", id, payload: payload, stage: FailureStage.Validation, contract: contract, at: At);

    private static InspectableProvider Rabbit(params DashboardFailedMessage[] messages) =>
        new InspectableProvider("rabbitmq", "prod", InspectionEffect.GetAndRequeue).Add("errors", messages: messages);

    private async Task<CatalogApp> AppAsync(string[] groups, InspectableProvider provider, bool seed = true, Action<Dictionary<string, string?>>? tune = null, Action<IServiceCollection>? extra = null)
    {
        var app = await CatalogApp.StartAsync(_idp, groups, tune: tune, more: services =>
        {
            services.RemoveAll<IFailedMessageProviderFactory>();
            services.AddSingleton<IFailedMessageProviderFactory>(new ScriptedProviderFactory((_, _) => provider));
            extra?.Invoke(services);
        });
        if (seed) await app.Registry.SeedAsync(Contract, "1.0", CatalogApp.Schema());
        return app;
    }

    private static async Task<JsonElement> Json(HttpResponseMessage r) => await r.Content.ReadFromJsonAsync<JsonElement>();

    private static object Body(string original = "m-1", string? version = "1.0", string payload = "{\"orderId\":\"o-2\"}", string? key = "submission-0001") =>
        new { originalMessageId = original, contractVersion = version, payload = JsonDocument.Parse(payload).RootElement, idempotencyKey = key };

    // ---- check (AC 1, 2, 3, 11) -----------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_valid_edit_is_checked_without_sending_and_shows_what_changed_and_where_it_goes()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync(Check, Body());
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var result = await Json(response);
        Assert.True(result.GetProperty("valid").GetBoolean());
        Assert.True(result.GetProperty("changed").GetBoolean());
        var change = Assert.Single(result.GetProperty("diff").EnumerateArray());
        Assert.Equal(("$.orderId", "changed", "\"o-1\"", "\"o-2\""), (change.GetProperty("path").GetString(), change.GetProperty("kind").GetString(), change.GetProperty("before").GetString(), change.GetProperty("after").GetString()));
        Assert.Equal((Contract, "1.0"), (result.GetProperty("contract").GetProperty("name").GetString(), result.GetProperty("contract").GetProperty("version").GetString()));
        Assert.Equal("native-errors", result.GetProperty("destination").GetString());
        Assert.Empty(p.Repairs);                                   // nothing was sent
        Assert.Single(p.Calls);                                    // the original was read once, on the server
        var record = Assert.Single(app.App.Audit.Records);         // and that is on the record like a reveal
        Assert.Equal((AuditActions.PayloadReveal, AuditResults.Accepted, "repair-check"), (record.Action, record.Result, record.Detail));
    }

    [Fact]
    public async Task An_edit_that_breaks_the_contract_is_shown_with_its_json_paths_and_is_never_sent()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);

        var checkedResult = await Json(await app.PostAsync(Check, Body(payload: "{\"orderId\":42}")));
        Assert.False(checkedResult.GetProperty("valid").GetBoolean());
        Assert.Contains("orderId", checkedResult.GetProperty("errors")[0].GetProperty("path").GetString());

        var sent = await app.PostAsync(Send, Body(payload: "{\"orderId\":42}"));   // a direct call gets no further
        Assert.Equal(HttpStatusCode.UnprocessableEntity, sent.StatusCode);
        var body = await Json(sent);
        Assert.Equal("payload-invalid-for-contract", body.GetProperty("code").GetString());
        Assert.Contains("orderId", body.GetProperty("validationErrors")[0].GetProperty("path").GetString());
        Assert.Empty(p.Repairs);
        Assert.Equal(AuditResults.Rejected, app.App.Audit.Records.Last().Result);
    }

    [Fact]
    public async Task A_payload_missing_a_required_property_is_refused()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var sent = await app.PostAsync(Send, Body(payload: "{\"channel\":\"web\"}"));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, sent.StatusCode);
        Assert.Empty(p.Repairs);
    }

    [Fact]
    public async Task No_contract_version_is_a_refusal_not_a_default()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        foreach (var version in new string?[] { null, "", "  " })
        {
            var response = await app.PostAsync(Send, Body(version: version));
            Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
            Assert.Equal("contract-version-required", (await Json(response)).GetProperty("code").GetString());
        }
        Assert.Empty(p.Calls);   // refused before the broker was touched
        Assert.Empty(app.App.Audit.Records);
    }

    [Fact]
    public async Task A_version_the_registry_does_not_hold_blocks_repair_with_an_explanation()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync(Check, Body(version: "9.9"));
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("contract-version-not-found", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Repairs);
    }

    [Fact]
    public async Task An_environment_without_a_registry_cannot_repair()
    {
        var p = Rabbit(Msg("m-1"));
        _idp.Groups = [.. Repairer];
        await using var app = DashApp.Create(_idp, null, null, services =>
        {
            services.RemoveAll<IFailedMessageProviderFactory>();
            services.AddSingleton<IFailedMessageProviderFactory>(new ScriptedProviderFactory((_, _) => p));
        });
        await app.SignInAsync();
        var token = (await app.SessionAsync()).GetProperty("csrfToken").GetString()!;
        using var request = new HttpRequestMessage(HttpMethod.Post, Send) { Content = JsonContent.Create(Body()) };
        request.Headers.Add("X-CSRF-TOKEN", token);
        var response = await app.Client.SendAsync(request);
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("repair-needs-registry", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Repairs);
    }

    [Fact]
    public async Task An_unchanged_payload_is_not_a_repair()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync(Send, Body(payload: "{\"orderId\":\"o-1\"}"));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
        Assert.Equal("no-change", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Repairs);
    }

    [Fact]
    public async Task A_payload_over_the_limit_is_refused()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p, tune: s => s["Dashboard:Limits:MaxBodyBytes"] = "2000000");
        var big = "{\"orderId\":\"" + new string('x', RepairEndpoints.MaxPayloadBytes) + "\"}";
        var response = await app.PostAsync(Send, Body(payload: big));
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Empty(p.Repairs);
    }

    // ---- send (AC 4, 7, 8, 10) ------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_valid_repair_is_sent_as_a_new_message_and_audited_with_what_was_changed()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync(Send, Body());
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var result = await Json(response);
        Assert.Equal("accepted", result.GetProperty("outcome").GetString());
        Assert.True(result.GetProperty("originalSettled").GetBoolean());
        Assert.True(result.GetProperty("auditRecorded").GetBoolean());

        var repair = Assert.Single(p.Repairs);
        Assert.Equal(("errors", "m-1", "1.0", "{\"orderId\":\"o-2\"}"), (repair.Destination, repair.OriginalId, repair.Instruction.ContractVersion, repair.Instruction.Payload));
        Assert.NotEqual("m-1", repair.Instruction.NewMessageId);           // a new message: never the original's id
        Assert.Equal(repair.Instruction.NewMessageId, result.GetProperty("newMessageId").GetString());
        Assert.True(Guid.TryParse(repair.Instruction.NewMessageId, out _));

        var record = Assert.Single(app.App.Audit.Records);
        Assert.Equal((AuditActions.Repair, AuditResults.Accepted), (record.Action, record.Result));
        Assert.Equal("user-1", record.Actor.Subject);
        Assert.Equal(["m-1"], record.MessageIds);
        Assert.Equal(("m-1", repair.Instruction.NewMessageId), (record.Repair!.OriginalMessageId, record.Repair.NewMessageId));
        Assert.Equal(64, record.Repair.OriginalSha256!.Length);
        Assert.NotEqual(record.Repair.OriginalSha256, record.Repair.NewSha256);
        Assert.True(record.Repair.HasDiff);
        var diff = JsonDocument.Parse(record.Repair.Diff!).RootElement.GetProperty("entries");
        Assert.Equal("$.orderId", diff[0].GetProperty("path").GetString());
    }

    [Fact]
    public async Task A_broker_that_refuses_the_new_message_is_reported_rejected_and_the_original_stays()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairOutcomeIs = RepairOutcome.Rejected;
        await using var app = await AppAsync(Repairer, p);
        var result = await Json(await app.PostAsync(Send, Body()));
        Assert.Equal("rejected", result.GetProperty("outcome").GetString());
        Assert.False(result.GetProperty("originalSettled").GetBoolean());
        Assert.Contains("original is still in the failure destination", result.GetProperty("detail").GetString());
        Assert.Equal(AuditResults.Rejected, Assert.Single(app.App.Audit.Records).Result);
    }

    [Fact]
    public async Task A_send_that_timed_out_is_unknown_never_unsent_and_warns_of_a_duplicate()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairOutcomeIs = RepairOutcome.Unknown;
        await using var app = await AppAsync(Repairer, p);
        var result = await Json(await app.PostAsync(Send, Body()));
        Assert.Equal("unknown", result.GetProperty("outcome").GetString());
        Assert.False(result.GetProperty("originalSettled").GetBoolean());
        Assert.Contains("may have been sent", result.GetProperty("detail").GetString());
        Assert.Contains("duplicate", result.GetProperty("duplicateWarning").GetString());
        Assert.Equal(AuditResults.Unknown, Assert.Single(app.App.Audit.Records).Result);
    }

    [Fact]
    public async Task An_unexpected_failure_after_the_send_started_is_an_unknown_outcome()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairFailure = new System.IO.IOException("connection dropped");
        await using var app = await AppAsync(Repairer, p);
        var result = await Json(await app.PostAsync(Send, Body()));
        Assert.Equal("unknown", result.GetProperty("outcome").GetString());
        Assert.DoesNotContain("connection dropped", result.ToString());   // broker and exception text never reach a response
    }

    [Fact]
    public async Task A_provider_refusal_sends_nothing_and_frees_the_key()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairFailure = new FailedMessageProviderException(ProviderFailureKind.PermissionDenied, "no");
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync(Send, Body());
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Equal("broker-permission-denied", (await Json(response)).GetProperty("code").GetString());
        p.RepairFailure = null;
        Assert.Equal(HttpStatusCode.OK, (await app.PostAsync(Send, Body())).StatusCode);   // the same key can be used again: nothing was sent
    }

    [Fact]
    public async Task An_original_that_is_gone_is_refused_before_anything_is_sent()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync(Send, Body(original: "m-gone"));
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("original-not-found", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Repairs);
    }

    [Fact]
    public async Task An_original_another_operator_removed_between_check_and_send_is_reported_not_done()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairOutcomeIs = RepairOutcome.NotDone;
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync(Send, Body());
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("original-not-found", (await Json(response)).GetProperty("code").GetString());
        Assert.Equal(AuditResults.Rejected, Assert.Single(app.App.Audit.Records).Result);
    }

    [Fact]
    public async Task A_message_that_does_not_name_its_contract_cannot_be_repaired()
    {
        var p = Rabbit(Msg("m-1", contract: null));
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync(Send, Body());
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("contract-unknown", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Repairs);
    }

    [Fact]
    public async Task A_destination_that_cannot_be_repaired_is_refused_before_anything_is_read()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairCapability = Capability.No("Replay is only offered for consumer parking queues.");
        p.Add("other", messages: []);   // a destination added now carries the refusal
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync("/api/environments/prod/failed/rabbitmq/other/repair", Body());
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("repair-not-available", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Repairs);
    }

    // ---- who may (AC 6) -------------------------------------------------------------------------------------------------------------------

    [Theory]
    [InlineData("ops-viewers", "ops-replayers", "ops-payload")]   // a replayer who reads payloads is still no repairer
    [InlineData("ops-viewers", "ops-repairers")]                  // a repairer who cannot read payloads may not repair (no role implies another)
    [InlineData("ops-viewers")]
    public async Task Repair_needs_both_the_repairer_and_the_payload_reader_role_and_a_refusal_is_audited(params string[] groups)
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(groups, p);
        Assert.Equal(HttpStatusCode.Forbidden, (await app.PostAsync(Send, Body())).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await app.PostAsync(Check, Body())).StatusCode);
        Assert.Empty(p.Calls);
        Assert.Empty(p.Repairs);
        var denied = app.App.Audit.Records.Where(r => r.Result == AuditResults.Denied).ToList();
        Assert.Contains(denied, r => r.Action == AuditActions.Repair);
    }

    [Fact]
    public async Task Repair_without_the_csrf_header_is_refused()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var response = await app.Client.PostAsJsonAsync(Send, Body());
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Empty(p.Repairs);
    }

    [Fact]
    public async Task No_record_no_repair()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        app.App.Audit.Unavailable = true;
        var response = await app.PostAsync(Send, Body());
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        Assert.Empty(p.Calls);
        Assert.Empty(p.Repairs);
        app.App.Audit.Unavailable = false;
        Assert.Equal(HttpStatusCode.OK, (await app.PostAsync(Send, Body())).StatusCode);   // and the key was not spent
    }

    // ---- one submission, one message (AC 9) -----------------------------------------------------------------------------------------------

    [Fact]
    public async Task The_same_submission_twice_sends_once_and_the_second_gets_the_first_answer()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var first = await Json(await app.PostAsync(Send, Body()));
        var secondResponse = await app.PostAsync(Send, Body());
        Assert.Equal(HttpStatusCode.OK, secondResponse.StatusCode);
        Assert.True(secondResponse.Headers.Contains("Idempotent-Replay"));
        var second = await Json(secondResponse);
        Assert.Equal(first.GetProperty("newMessageId").GetString(), second.GetProperty("newMessageId").GetString());
        Assert.Equal("accepted", second.GetProperty("outcome").GetString());
        Assert.Single(p.Repairs);
        Assert.Single(app.App.Audit.Records);   // one action, not two
    }

    [Fact]
    public async Task A_second_submission_that_arrives_while_the_first_is_running_waits_for_it_and_sends_nothing()
    {
        var p = Rabbit(Msg("m-1"));
        var gate = p.RepairGate = new TaskCompletionSource();
        await using var app = await AppAsync(Repairer, p);
        var first = app.PostAsync(Send, Body());
        for (var i = 0; i < 200 && p.Repairs.Count == 0; i++) await Task.Delay(10);
        var second = app.PostAsync(Send, Body());
        await Task.Delay(100);
        Assert.False(second.IsCompleted);
        gate.SetResult();
        var a = await Json(await first);
        var b = await Json(await second);
        Assert.Equal(a.GetProperty("newMessageId").GetString(), b.GetProperty("newMessageId").GetString());
        Assert.Single(p.Repairs);
    }

    [Fact]
    public async Task The_same_key_with_different_content_is_refused()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        Assert.Equal(HttpStatusCode.OK, (await app.PostAsync(Send, Body())).StatusCode);
        var response = await app.PostAsync(Send, Body(payload: "{\"orderId\":\"o-3\"}"));
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("idempotency-key-reused", (await Json(response)).GetProperty("code").GetString());
        Assert.Single(p.Repairs);
    }

    [Fact]
    public async Task A_new_key_is_a_new_submission_with_its_own_message_id()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairOutcomeIs = RepairOutcome.Rejected;   // the original stays, so it can be submitted again
        await using var app = await AppAsync(Repairer, p);
        var a = await Json(await app.PostAsync(Send, Body(original: "m-1", key: "key-number-1")));
        var b = await Json(await app.PostAsync(Send, Body(original: "m-1", key: "key-number-2")));
        Assert.NotEqual(a.GetProperty("newMessageId").GetString(), b.GetProperty("newMessageId").GetString());
    }

    [Theory]
    [InlineData(null)]
    [InlineData("short")]
    public async Task A_send_needs_a_submission_key(string? key)
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var response = await app.PostAsync(Send, Body(key: key));
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("idempotency-key-required", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Calls);
    }

    [Fact]
    public async Task The_new_message_id_follows_from_the_submission_so_it_is_stable_across_a_restart()
    {
        var a = Rabbit(Msg("m-1"));
        await using (var app = await AppAsync(Repairer, a)) await app.PostAsync(Send, Body());
        var b = Rabbit(Msg("m-1"));
        await using (var app = await AppAsync(Repairer, b)) await app.PostAsync(Send, Body());
        Assert.Equal(a.Repairs[0].Instruction.NewMessageId, b.Repairs[0].Instruction.NewMessageId);
    }

    // ---- redaction (US-012 rules keep holding) --------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_redacted_value_the_operator_left_alone_is_restored_and_one_they_typed_over_is_kept()
    {
        var p = Rabbit(Msg("m-1", "{\"orderId\":\"o-1\",\"card\":\"4111-SECRET\"}"));
        await using var app = await AppAsync(Repairer, p, tune: s => s["Dashboard:Environments:0:RedactPaths:0"] = "$.card");
        await app.Registry.SeedAsync("orders.order-submitted", "1.1", CatalogApp.Schema("card"));

        var preview = await Json(await app.PostAsync(Check, Body(version: "1.1", payload: "{\"orderId\":\"o-2\",\"card\":\"[redacted]\"}")));
        Assert.True(preview.GetProperty("valid").GetBoolean());
        Assert.DoesNotContain("4111-SECRET", preview.ToString());                                  // the browser never gets the value
        Assert.Equal(["$.orderId"], preview.GetProperty("diff").EnumerateArray().Select(d => d.GetProperty("path").GetString()!).ToArray());   // an untouched redacted value is no change

        await app.PostAsync(Send, Body(version: "1.1", payload: "{\"orderId\":\"o-2\",\"card\":\"[redacted]\"}"));
        Assert.Equal("{\"orderId\":\"o-2\",\"card\":\"4111-SECRET\"}", p.Repairs[0].Instruction.Payload);   // what is sent holds the real value

        var q = Rabbit(Msg("m-1", "{\"orderId\":\"o-1\",\"card\":\"4111-SECRET\"}"));
        await using var other = await AppAsync(Repairer, q, tune: s => s["Dashboard:Environments:0:RedactPaths:0"] = "$.card");
        await other.Registry.SeedAsync("orders.order-submitted", "1.1", CatalogApp.Schema("card"));
        await other.PostAsync(Send, Body(version: "1.1", payload: "{\"orderId\":\"o-1\",\"card\":\"5555-NEW\"}"));
        Assert.Equal("{\"orderId\":\"o-1\",\"card\":\"5555-NEW\"}", q.Repairs[0].Instruction.Payload);
        var audit = JsonDocument.Parse(other.App.Audit.Records.Single().Repair!.Diff!).RootElement.GetProperty("entries");
        Assert.Equal("$.card", audit[0].GetProperty("path").GetString());      // the audit diff is the true one (it is encrypted by the store)
    }

    [Fact]
    public async Task A_validation_error_never_quotes_a_value_the_operator_may_not_read()
    {
        var p = Rabbit(Msg("m-1", "{\"orderId\":\"o-1\",\"amount\":4242}", contract: "orders.amounts"));
        await using var app = await AppAsync(Repairer, p, tune: s => s["Dashboard:Environments:0:RedactPaths:0"] = "$.amount");
        await app.Registry.SeedAsync("orders.amounts", "1.0", "{\"$schema\":\"https://json-schema.org/draft/2020-12/schema\",\"type\":\"object\",\"required\":[\"orderId\"],\"properties\":{\"orderId\":{\"type\":\"string\"},\"amount\":{\"type\":\"number\",\"maximum\":10}}}");

        var check = await app.PostAsync(Check, Body(payload: "{\"orderId\":\"o-2\",\"amount\":\"[redacted]\"}"));
        var text = await check.Content.ReadAsStringAsync();
        Assert.Contains("\"valid\":false", text);
        Assert.DoesNotContain("4242", text);
        var send = await app.PostAsync(Send, Body(payload: "{\"orderId\":\"o-2\",\"amount\":\"[redacted]\"}"));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, send.StatusCode);
        Assert.DoesNotContain("4242", await send.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task A_number_keeps_the_text_it_was_sent_with()
    {
        var p = Rabbit(Msg("m-1", "{\"orderId\":\"o-1\",\"n\":9007199254740993,\"d\":10.10}"));
        await using var app = await AppAsync(Repairer, p);
        await app.Registry.SeedAsync("orders.order-submitted", "1.3", CatalogApp.Schema("n", "d"));
        var raw = "{\"originalMessageId\":\"m-1\",\"contractVersion\":\"1.3\",\"payload\":{\"orderId\":\"o-2\",\"n\":9007199254740993,\"d\":10.10},\"idempotencyKey\":\"submission-0001\"}";
        var response = await app.PostAsync(Send, JsonDocument.Parse(raw).RootElement);   // a JsonElement is written with its number text as it was
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("{\"orderId\":\"o-2\",\"n\":9007199254740993,\"d\":10.10}", p.Repairs[0].Instruction.Payload);
    }

    [Theory]
    [InlineData("{\"tokens\":[\"[redacted]\"]}")]                                        // an item removed from the list
    [InlineData("{\"tokens\":[\"[redacted]\",\"[redacted]\",\"[redacted]\"]}")]            // an item added
    [InlineData("{\"tokens\":[\"x\",\"[redacted]\"],\"extra\":\"[redacted]\"}")]           // a marker where the original had none
    public async Task A_redacted_marker_that_no_longer_lines_up_with_the_original_is_refused(string edited)
    {
        var p = Rabbit(Msg("m-1", "{\"orderId\":\"o-1\",\"tokens\":[\"secretA\",\"secretB\"]}"));
        await using var app = await AppAsync(Repairer, p, tune: s => s["Dashboard:Environments:0:RedactPaths:0"] = "$.tokens[*]");
        await app.Registry.SeedAsync("orders.order-submitted", "1.4", CatalogApp.Schema("tokens", "extra"));
        var response = await app.PostAsync(Send, Body(version: "1.4", payload: edited.Replace("{", "{\"orderId\":\"o-2\",")));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
        Assert.Equal("redaction-misplaced", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Repairs);
    }

    [Fact]
    public async Task A_broker_refusal_frees_the_key_and_a_refusal_before_the_send_is_not_an_unknown_outcome()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairOutcomeIs = RepairOutcome.Rejected;
        await using var app = await AppAsync(Repairer, p);
        await app.PostAsync(Send, Body());
        p.RepairOutcomeIs = RepairOutcome.Accepted;
        var again = await Json(await app.PostAsync(Send, Body()));
        Assert.Equal("accepted", again.GetProperty("outcome").GetString());   // the same key, sent for real this time

        var q = Rabbit(Msg("m-1"));
        q.RepairFailure = new InvalidOperationException("refused before anything was sent");
        await using var other = await AppAsync(Repairer, q);
        var cancelled = await other.PostAsync(Send, Body());
        Assert.NotEqual(HttpStatusCode.OK, cancelled.StatusCode);
        Assert.NotEqual(AuditResults.Unknown, other.App.Audit.Records.Last().Result);
        q.RepairFailure = null;
        var retry = await Json(await other.PostAsync(Send, Body()));
        Assert.Equal("accepted", retry.GetProperty("outcome").GetString());   // not a cached "it may have been sent"
    }

    [Fact]
    public async Task A_provider_failure_that_may_come_after_the_send_is_unknown_and_keeps_the_key()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairFailure = new FailedMessageProviderException(ProviderFailureKind.Failed, "acknowledging the publish failed");
        await using var app = await AppAsync(Repairer, p);
        var first = await Json(await app.PostAsync(Send, Body()));
        Assert.Equal("unknown", first.GetProperty("outcome").GetString());
        Assert.Equal(AuditResults.Unknown, Assert.Single(app.App.Audit.Records).Result);
        var again = await app.PostAsync(Send, Body());
        Assert.True(again.Headers.Contains("Idempotent-Replay"));   // not sent a second time
        Assert.Single(p.Repairs);
    }

    [Fact]
    public async Task An_original_that_could_not_be_removed_is_said_not_to_be_settled()
    {
        var p = Rabbit(Msg("m-1"));
        p.RepairSettles = false;
        await using var app = await AppAsync(Repairer, p);
        var result = await Json(await app.PostAsync(Send, Body()));
        Assert.Equal("accepted", result.GetProperty("outcome").GetString());
        Assert.False(result.GetProperty("originalSettled").GetBoolean());
        Assert.Contains("duplicate", result.GetProperty("duplicateWarning").GetString());
    }

    [Fact]
    public async Task A_rabbitmq_repair_shows_the_queue_the_message_names_as_its_target()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Repairer, p);
        var check = await Json(await app.PostAsync(Check, Body()));
        Assert.Equal("orders.OrderPlaced", check.GetProperty("target").GetString());
    }

    [Fact]
    public async Task A_redacted_null_is_restored_as_null()
    {
        var p = Rabbit(Msg("m-1", "{\"orderId\":\"o-1\",\"card\":null}"));
        await using var app = await AppAsync(Repairer, p, tune: s => s["Dashboard:Environments:0:RedactPaths:0"] = "$.card");
        await app.Registry.SeedAsync("orders.order-submitted", "1.5", CatalogApp.Schema("card"));
        var response = await app.PostAsync(Send, Body(version: "1.5", payload: "{\"orderId\":\"o-2\",\"card\":\"[redacted]\"}"));
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("{\"orderId\":\"o-2\",\"card\":null}", p.Repairs[0].Instruction.Payload);
    }

    // ---- no payload in logs ---------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task No_payload_content_reaches_a_response_that_is_not_a_check_of_the_same_values()
    {
        var p = Rabbit(Msg("m-1", "{\"orderId\":\"o-1\",\"note\":\"SECRET-NOTE\"}"));
        await using var app = await AppAsync(Repairer, p);
        await app.Registry.SeedAsync("orders.order-submitted", "1.2", CatalogApp.Schema("note"));
        var response = await app.PostAsync(Send, Body(version: "1.2", payload: "{\"orderId\":\"o-2\",\"note\":\"SECRET-NOTE\"}"));
        var text = await response.Content.ReadAsStringAsync();
        Assert.DoesNotContain("SECRET-NOTE", text);   // the answer to a send carries ids and words, never content
    }

    [Fact]
    public async Task No_payload_content_reaches_the_logs_through_a_check_a_refused_edit_or_a_send()
    {
        const string Note = "LOG-SENTINEL-8842";
        var logs = new CapturingLogs();
        var p = Rabbit(Msg("m-1", "{\"orderId\":\"o-1\",\"note\":\"" + Note + "\"}"));
        await using var app = await AppAsync(Repairer, p, extra: services => { services.AddLogging(b => b.SetMinimumLevel(LogLevel.Trace)); services.AddSingleton<ILoggerProvider>(logs); });
        await app.Registry.SeedAsync("orders.order-submitted", "1.2", CatalogApp.Schema("note"));

        await app.PostAsync(Check, Body(version: "1.2", payload: "{\"orderId\":\"o-2\",\"note\":\"" + Note + "-edited\"}"));
        await app.PostAsync(Check, Body(version: "1.2", payload: "{\"orderId\":42,\"note\":\"" + Note + "-bad\"}"));     // the preview of an edit that breaks the contract
        var refused = await app.PostAsync(Send, Body(version: "1.2", payload: "{\"orderId\":42,\"note\":\"" + Note + "-refused\"}", key: "submission-logs-0"));   // and the send of one
        Assert.Equal(HttpStatusCode.UnprocessableEntity, refused.StatusCode);
        Assert.Empty(p.Repairs);                                       // nothing was sent
        var sent = await app.PostAsync(Send, Body(version: "1.2", payload: "{\"orderId\":\"o-2\",\"note\":\"" + Note + "-sent\"}", key: "submission-logs-1"));

        Assert.Equal(HttpStatusCode.OK, sent.StatusCode);
        Assert.Single(p.Repairs);
        Assert.NotEmpty(logs.Lines);   // logging was on, so absence means something
        Assert.DoesNotContain(logs.Lines, l => l.Contains(Note));
    }

    // ---- the diff -------------------------------------------------------------------------------------------------------------------------

    [Fact]
    public void The_diff_names_each_changed_added_and_removed_path()
    {
        var before = System.Text.Json.Nodes.JsonNode.Parse("{\"a\":1,\"b\":{\"c\":[1,2,3],\"d\":\"x\"},\"gone\":true}");
        var after = System.Text.Json.Nodes.JsonNode.Parse("{\"a\":2,\"b\":{\"c\":[1,2],\"d\":\"x\",\"e\":null},\"new key\":1}");
        var diff = RepairDiff.Between(before, after);
        Assert.Equal(
            [("$.a", "changed"), ("$.b.c[2]", "removed"), ("$.b.e", "added"), ("$.gone", "removed"), ("$[\"new key\"]", "added")],
            diff.Entries.Select(e => (e.Path, e.Kind)).ToArray());
        Assert.False(diff.Truncated);
    }

    [Fact]
    public void A_huge_diff_is_cut_and_says_so()
    {
        var before = new System.Text.Json.Nodes.JsonObject();
        var after = new System.Text.Json.Nodes.JsonObject();
        for (var i = 0; i < RepairDiff.MaxEntries + 10; i++) after[$"k{i}"] = i;
        var diff = RepairDiff.Between(before, after);
        Assert.Equal(RepairDiff.MaxEntries, diff.Entries.Count);
        Assert.True(diff.Truncated);
    }

    [Fact]
    public void A_long_value_is_cut()
    {
        var diff = RepairDiff.Between(System.Text.Json.Nodes.JsonNode.Parse("{\"a\":\"x\"}"), System.Text.Json.Nodes.JsonNode.Parse("{\"a\":\"" + new string('y', 5000) + "\"}"));
        Assert.True(diff.Entries[0].After!.Length <= RepairDiff.MaxValueChars + 1);
    }
}
