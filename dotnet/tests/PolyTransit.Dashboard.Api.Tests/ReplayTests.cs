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

/// <summary>US-013: preview and replay of chosen failed messages.</summary>
public sealed class ReplayTests : IAsyncLifetime
{
    private FakeIdp _idp = null!;

    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private static readonly DateTimeOffset At = DateTimeOffset.Parse("2026-12-31T10:00:00Z");
    private static readonly string[] Replayer = ["ops-viewers", "ops-replayers"];

    private async Task<DashApp> AppAsync(string[] groups, InspectableProvider provider, Action<Dictionary<string, string?>>? tune = null, Action<IServiceCollection>? more = null)
    {
        _idp.Groups = [.. groups];
        var app = DashApp.Create(_idp, settings => tune?.Invoke(settings), null, services =>
        {
            services.RemoveAll<IFailedMessageProviderFactory>();
            services.AddSingleton<IFailedMessageProviderFactory>(new ScriptedProviderFactory((_, _) => provider));
            more?.Invoke(services);
        });
        await app.SignInAsync();
        return app;
    }

    private static DashboardFailedMessage Msg(string id, FailureStage? stage = FailureStage.ConsumerProcessing) =>
        InspectableProvider.Msg("rabbitmq", "prod", "errors", id, stage: stage, at: At);

    private static InspectableProvider Rabbit(params DashboardFailedMessage[] messages) =>
        new InspectableProvider("rabbitmq", "prod", InspectionEffect.GetAndRequeue).Add("errors", messages: messages);

    private static async Task<JsonElement> Json(HttpResponseMessage r) => await r.Content.ReadFromJsonAsync<JsonElement>();

    private static async Task<HttpResponseMessage> PostAsync(DashApp app, string path, object? body = null)
    {
        var token = (await app.SessionAsync()).GetProperty("csrfToken").GetString()!;
        using var request = new HttpRequestMessage(HttpMethod.Post, path) { Content = JsonContent.Create(body ?? new { }) };
        request.Headers.Add("X-CSRF-TOKEN", token);
        return await app.Client.SendAsync(request);
    }

    private static Task<HttpResponseMessage> PreviewAsync(DashApp app, string[] ids, string destination = "errors") =>
        PostAsync(app, $"/api/environments/prod/failed/rabbitmq/{destination}/replay/preview", new { messageIds = ids });

    private static Task<HttpResponseMessage> ReplayAsync(DashApp app, string[] ids, bool? acknowledge = null, string destination = "errors") =>
        PostAsync(app, $"/api/environments/prod/failed/rabbitmq/{destination}/replay", new { messageIds = ids, acknowledgeValidation = acknowledge });

    private static async Task<JsonElement> FinishedAsync(DashApp app, string runId)
    {
        for (var i = 0; i < 200; i++)
        {
            var run = await Json(await app.Client.GetAsync($"/api/environments/prod/replay-runs/{runId}"));
            if (run.GetProperty("state").GetString() == "finished") return run;
            await Task.Delay(25);
        }
        throw new TimeoutException("The run did not finish.");
    }

    private static async Task<string> StartAsync(DashApp app, string[] ids, bool? acknowledge = null)
    {
        var response = await ReplayAsync(app, ids, acknowledge);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        return (await Json(response)).GetProperty("runId").GetString()!;
    }

    private static JsonElement Item(JsonElement result, string id) => result.GetProperty("items").EnumerateArray().Single(i => i.GetProperty("messageId").GetString() == id);

    // ---- preview (AC 1) -------------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_preview_lists_each_id_with_its_target_and_changes_nothing()
    {
        var p = Rabbit(Msg("m-1"), Msg("m-2"));
        await using var app = await AppAsync(Replayer, p);
        var response = await PreviewAsync(app, ["m-1", "m-2", "gone"]);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var result = await Json(response);
        Assert.True(result.GetProperty("dryRun").GetBoolean());
        Assert.Equal("wouldReplay", Item(result, "m-1").GetProperty("outcome").GetString());
        Assert.Equal("application billing", Item(result, "m-1").GetProperty("target").GetString());
        Assert.Equal("incomplete", Item(result, "gone").GetProperty("outcome").GetString());   // the first check did not find it
        Assert.DoesNotContain("gone", p.Replays.SelectMany(r => r.Ids));
        Assert.All(p.Replays, r => Assert.True(r.DryRun));   // nothing was sent or settled
        Assert.Equal(2, (await p.InspectAsync(new FailedMessageScope("prod"), "errors", new FailedMessageSelection(["m-1", "m-2"]))).Records.Count);
        var record = Assert.Single(app.Audit.Records);
        Assert.Equal((AuditActions.ReplayDryRun, AuditResults.DryRun), (record.Action, record.Result));
        Assert.Equal(3, record.Outcomes.Count);
    }

    // ---- who may (AC 2) -------------------------------------------------------------------------------------------------------------------

    [Theory]
    [InlineData("ops-viewers", "replay", AuditActions.ReplayExecute)]
    [InlineData("ops-viewers", "replay/preview", AuditActions.ReplayDryRun)]
    [InlineData("ops-payload", "replay", AuditActions.ReplayExecute)]
    public async Task A_reader_without_the_replayer_role_is_refused_and_the_attempt_is_recorded(string group, string route, string action)
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync([group], p);
        var response = await PostAsync(app, $"/api/environments/prod/failed/rabbitmq/errors/{route}", new { messageIds = new[] { "m-1" } });
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Empty(p.Replays);
        Assert.Empty(p.Calls);
        var record = Assert.Single(app.Audit.Records);
        Assert.Equal((action, AuditResults.Denied), (record.Action, record.Result));
    }

    [Fact]
    public async Task A_replay_needs_the_csrf_token()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        var response = await app.Client.PostAsJsonAsync("/api/environments/prod/failed/rabbitmq/errors/replay", new { messageIds = new[] { "m-1" } });
        Assert.True(response.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.Forbidden);
        Assert.Empty(p.Replays);
    }

    // ---- the batch (AC 3) -----------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_batch_over_the_limit_is_refused_whole_before_anything_is_touched()
    {
        var p = Rabbit(Msg("a"), Msg("b"), Msg("c"));
        await using var app = await AppAsync(Replayer, p, s => s["Dashboard:Environments:0:ReplayBatchLimit"] = "2");
        var response = await ReplayAsync(app, ["a", "b", "c"]);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("batch-too-large", (await Json(response)).GetProperty("code").GetString());
        Assert.Equal(HttpStatusCode.BadRequest, (await PreviewAsync(app, ["a", "b", "c"])).StatusCode);
        Assert.Empty(p.Replays);
        Assert.Empty(p.Calls);
        Assert.Empty(app.Audit.Records);
        Assert.Equal(HttpStatusCode.Accepted, (await ReplayAsync(app, ["a", "b"])).StatusCode);   // exactly the limit is allowed
    }

    [Fact]
    public async Task The_default_limit_is_fifty()
    {
        var p = Rabbit(Msg("a"));
        await using var app = await AppAsync(Replayer, p);
        Assert.Equal(HttpStatusCode.BadRequest, (await PreviewAsync(app, [.. Enumerable.Range(0, 51).Select(i => $"m-{i}")])).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await PreviewAsync(app, [.. Enumerable.Range(0, 50).Select(i => $"m-{i}")])).StatusCode);
    }

    // ---- what a request may name (AC 12) --------------------------------------------------------------------------------------------------

    [Theory]
    [InlineData("billing.OrderPlaced._error")]   // a queue name
    [InlineData("amqp://user:pw@host/")]
    [InlineData("nope")]
    public async Task An_address_in_place_of_a_destination_id_is_rejected(string destination)
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        var response = await PostAsync(app, $"/api/environments/prod/failed/rabbitmq/{Uri.EscapeDataString(destination)}/replay", new { messageIds = new[] { "m-1" } });
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("invalid-destination", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Replays);
        Assert.Empty(app.Audit.Records);
    }

    [Theory]
    [MemberData(nameof(BadBodies))]
    public async Task A_body_that_is_not_a_list_of_plain_distinct_ids_is_rejected(object body)
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        Assert.Equal(HttpStatusCode.BadRequest, (await PostAsync(app, "/api/environments/prod/failed/rabbitmq/errors/replay", body)).StatusCode);
        Assert.Empty(p.Replays);
        Assert.Empty(app.Audit.Records);
    }

    public static TheoryData<object> BadBodies() => new()
    {
        new { },
        new { messageIds = Array.Empty<string>() },
        new { messageIds = new[] { "a", "a" } },
        new { messageIds = new[] { "" } },
        new { messageIds = new[] { "bad\nid" } },
        new { messageIds = new[] { new string('x', 257) } },
    };

    [Fact]
    public async Task An_environment_that_does_not_exist_is_not_found()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        var response = await PostAsync(app, "/api/environments/nope/failed/rabbitmq/errors/replay", new { messageIds = new[] { "m-1" } });
        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await PostAsync(app, "/api/environments/nope/failed/rabbitmq/errors/replay/preview", new { messageIds = new[] { "m-1" } })).StatusCode);
        Assert.Empty(p.Replays);
        Assert.Empty(app.Audit.Records);
    }

    [Fact]
    public async Task A_destination_that_cannot_be_replayed_is_refused_before_anything_is_read()
    {
        var p = new InspectableProvider("rabbitmq", "prod") { ReplayCapability = Capability.No("Replay is only offered for consumer parking queues.") }.Add("errors", messages: Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        var response = await ReplayAsync(app, ["m-1"]);
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("replay-not-available", (await Json(response)).GetProperty("code").GetString());
        Assert.Empty(p.Replays);
        Assert.Empty(p.Calls);
    }

    // ---- a live replay (AC 4, 5, 11) ------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_live_replay_reports_each_message_and_leaves_one_audit_action_with_the_outcomes()
    {
        var p = Rabbit(Msg("m-1"), Msg("m-2"));
        await using var app = await AppAsync(Replayer, p);
        var runId = await StartAsync(app, ["m-1", "m-2", "gone"]);
        var run = await FinishedAsync(app, runId);
        Assert.Equal("replayed", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.Equal("application billing", Item(run, "m-1").GetProperty("target").GetString());
        Assert.Equal("incomplete", Item(run, "gone").GetProperty("outcome").GetString());
        Assert.True(run.GetProperty("auditRecorded").GetBoolean());
        var live = Assert.Single(p.Replays, r => !r.DryRun);
        Assert.Equal(["m-1", "m-2"], live.Ids.Order().ToArray());   // an id the first check did not find is never sent
        Assert.Equal("errors", live.Destination);   // the configured destination id, resolved by the provider; never an address from the request

        var record = Assert.Single(app.Audit.Records);
        Assert.Equal((AuditActions.ReplayExecute, "prod", "rabbitmq", "errors"), (record.Action, record.Environment, record.Provider, record.Destination));
        Assert.Equal("user-1", record.Actor.Subject);
        Assert.Equal(AuditResults.Accepted, record.Result);
        Assert.Equal(new[] { "gone", "m-1", "m-2" }, record.MessageIds.Order().ToArray());
        Assert.Equal(new[] { ("gone", "incomplete"), ("m-1", "replayed"), ("m-2", "replayed") }, record.Outcomes.Select(o => (o.MessageId, o.Outcome)).OrderBy(o => o.MessageId).ToArray());
    }

    [Fact]
    public async Task The_intent_is_recorded_before_the_first_broker_call()
    {
        var p = Rabbit(Msg("m-1"));
        var gate = p.ReplayGate = new TaskCompletionSource();
        await using var app = await AppAsync(Replayer, p);
        var runId = await StartAsync(app, ["m-1"]);
        await Eventually(() => p.Replays.Count == 1);
        var inFlight = Assert.Single(app.Audit.Records);
        Assert.True(inFlight.Incomplete);   // intent on record, no outcome yet
        gate.SetResult();
        await FinishedAsync(app, runId);
        Assert.False(Assert.Single(app.Audit.Records).Incomplete);
    }

    [Fact]
    public async Task If_the_intent_cannot_be_recorded_nothing_is_read_or_replayed()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        app.Audit.Unavailable = true;
        Assert.Equal(HttpStatusCode.ServiceUnavailable, (await ReplayAsync(app, ["m-1"])).StatusCode);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, (await PreviewAsync(app, ["m-1"])).StatusCode);
        Assert.Empty(p.Calls);
        Assert.Empty(p.Replays);
    }

    // ---- refusals and failures (AC 6, 7) --------------------------------------------------------------------------------------------------

    [Fact]
    public async Task If_the_outcome_cannot_be_written_after_the_replay_ran_the_run_says_so()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p, more: s =>
        {
            s.RemoveAll<IAuditTrail>();
            s.AddSingleton<IAuditTrail>(sp => new FailingCompletion(sp.GetRequiredService<InMemoryAuditTrail>()));
            s.AddSingleton(sp => new InMemoryAuditTrail());
        });
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        Assert.Equal("replayed", Item(run, "m-1").GetProperty("outcome").GetString());   // the replay happened and is reported
        Assert.False(run.GetProperty("auditRecorded").GetBoolean());
    }

    [Fact]
    public async Task A_message_the_broker_refused_is_failed_and_its_original_stays()
    {
        var p = Rabbit(Msg("ok"), Msg("bad"));
        p.ReplayOutcomeFor = id => id == "bad" ? ReplayOutcome.Failed : ReplayOutcome.Replayed;
        await using var app = await AppAsync(Replayer, p);
        var run = await FinishedAsync(app, await StartAsync(app, ["ok", "bad"]));
        Assert.Equal("failed", Item(run, "bad").GetProperty("outcome").GetString());
        Assert.Contains("original is still", Item(run, "bad").GetProperty("detail").GetString());
        Assert.Equal("replayed", Item(run, "ok").GetProperty("outcome").GetString());
        var left = (await p.InspectAsync(new FailedMessageScope("prod"), "errors", new FailedMessageSelection(["ok", "bad"]))).Records;
        Assert.Equal(["bad"], left.Select(r => r.MessageId ?? "").ToArray());
        Assert.Equal(AuditResults.Failed, Assert.Single(app.Audit.Records).Result);
    }

    [Fact]
    public async Task A_send_that_timed_out_is_unknown_with_the_duplicate_warning_and_is_never_called_failed()
    {
        var p = Rabbit(Msg("m-1"));
        p.ReplayOutcomeFor = _ => ReplayOutcome.Unknown;
        await using var app = await AppAsync(Replayer, p);
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        Assert.Equal("unknown", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.Contains("duplicate is possible", run.GetProperty("duplicateWarning").GetString());
        Assert.Contains("duplicate is possible", Item(run, "m-1").GetProperty("warnings")[0].GetString());
        Assert.Equal(AuditResults.Unknown, Assert.Single(app.Audit.Records).Result);
    }

    [Theory]
    [InlineData(ProviderFailureKind.PermissionDenied, "may not replay")]
    [InlineData(ProviderFailureKind.Unsupported, "cannot replay")]
    [InlineData(ProviderFailureKind.ResourceMissing, "does not exist")]
    [InlineData(ProviderFailureKind.Failed, "could not be started")]
    public async Task A_refusal_by_the_provider_is_reported_per_message_in_fixed_words_with_nothing_changed(ProviderFailureKind kind, string words)
    {
        var p = Rabbit(Msg("m-1"));
        p.ReplayFailure = new FailedMessageProviderException(kind, "broker said: AccessKey=AKIA-SECRET denied", new Exception("Password=hunter2"));
        await using var app = await AppAsync(Replayer, p);
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        Assert.Equal("failed", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.Contains(words, Item(run, "m-1").GetProperty("detail").GetString());
        Assert.DoesNotContain("AKIA", run.GetRawText());
        Assert.DoesNotContain("hunter2", run.GetRawText());
        Assert.Single((await p.InspectAsync(new FailedMessageScope("prod"), "errors", new FailedMessageSelection(["m-1"]))).Records);
        Assert.Equal(AuditResults.Failed, Assert.Single(app.Audit.Records).Result);
    }

    [Fact]
    public async Task A_provider_that_refuses_while_the_stages_are_read_stops_the_request_before_a_replay()
    {
        var p = Rabbit(Msg("m-1"));
        p.Failures["errors"] = new FailedMessageProviderException(ProviderFailureKind.PermissionDenied, "no");
        await using var app = await AppAsync(Replayer, p);
        var response = await ReplayAsync(app, ["m-1"]);
        Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        Assert.Empty(p.Replays);
        var record = Assert.Single(app.Audit.Records);
        Assert.Equal(AuditResults.Rejected, record.Result);
    }

    // ---- validation failures (AC 9) -------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_validation_failure_is_warned_about_and_replays_only_once_acknowledged()
    {
        var p = Rabbit(Msg("v-1", FailureStage.Validation), Msg("ok"));
        await using var app = await AppAsync(Replayer, p);

        var preview = await Json(await PreviewAsync(app, ["v-1", "ok"]));
        Assert.True(preview.GetProperty("requiresAcknowledgement").GetBoolean());
        Assert.Contains("fail validation again", Item(preview, "v-1").GetProperty("warnings")[0].GetString());
        Assert.Equal(0, Item(preview, "ok").GetProperty("warnings").GetArrayLength());

        var refused = await ReplayAsync(app, ["v-1", "ok"]);
        Assert.Equal(HttpStatusCode.Conflict, refused.StatusCode);
        var body = await Json(refused);
        Assert.Equal("acknowledgement-required", body.GetProperty("code").GetString());
        Assert.Equal(["v-1"], body.GetProperty("validationIds").EnumerateArray().Select(e => e.GetString() ?? "").ToArray());
        Assert.DoesNotContain(p.Replays, r => !r.DryRun);   // not even "ok" was replayed
        Assert.Equal(AuditResults.Rejected, app.Audit.Records.Last().Result);

        Assert.Equal(HttpStatusCode.Conflict, (await ReplayAsync(app, ["v-1", "ok"], acknowledge: false)).StatusCode);

        var run = await FinishedAsync(app, await StartAsync(app, ["v-1", "ok"], acknowledge: true));
        Assert.Equal("replayed", Item(run, "v-1").GetProperty("outcome").GetString());
        Assert.Contains("fail validation again", Item(run, "v-1").GetProperty("warnings")[0].GetString());
    }

    [Fact]
    public async Task A_batch_without_a_validation_failure_needs_no_acknowledgement()
    {
        var p = Rabbit(Msg("ok"));
        await using var app = await AppAsync(Replayer, p);
        Assert.False((await Json(await PreviewAsync(app, ["ok"]))).GetProperty("requiresAcknowledgement").GetBoolean());
        Assert.Equal(HttpStatusCode.Accepted, (await ReplayAsync(app, ["ok"])).StatusCode);
    }

    // ---- cancel (AC 10) -------------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task Cancelling_a_running_batch_stops_it_and_lists_the_rest_as_incomplete()
    {
        var p = Rabbit(Msg("m-1"), Msg("m-2"));
        p.ReplayGate = new TaskCompletionSource();
        await using var app = await AppAsync(Replayer, p);
        var runId = await StartAsync(app, ["m-1", "m-2"]);
        await Eventually(() => p.Replays.Count == 1);
        var running = await Json(await app.Client.GetAsync($"/api/environments/prod/replay-runs/{runId}"));
        Assert.Equal("running", running.GetProperty("state").GetString());
        Assert.Equal(0, running.GetProperty("items").GetArrayLength());

        var cancel = await PostAsync(app, $"/api/environments/prod/replay-runs/{runId}/cancel");
        Assert.Equal(HttpStatusCode.OK, cancel.StatusCode);
        var run = await FinishedAsync(app, runId);
        Assert.True(run.GetProperty("cancelled").GetBoolean());
        Assert.True(run.GetProperty("incomplete").GetBoolean());
        Assert.Equal("incomplete", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.Contains("Cancelled", Item(run, "m-2").GetProperty("detail").GetString());
        var record = Assert.Single(app.Audit.Records);
        Assert.Equal("cancelled by the operator", record.Detail);
        Assert.All(record.Outcomes, o => Assert.Equal("incomplete", o.Outcome));
    }

    [Fact]
    public async Task A_cancel_that_an_admin_answers_with_an_exception_is_still_reported_as_incomplete()
    {
        var p = Rabbit(Msg("m-1"));
        p.ReplayGate = new TaskCompletionSource();
        p.CancelReportsIncomplete = false;
        await using var app = await AppAsync(Replayer, p);
        var runId = await StartAsync(app, ["m-1"]);
        await Eventually(() => p.Replays.Count == 1);
        await PostAsync(app, $"/api/environments/prod/replay-runs/{runId}/cancel");
        var run = await FinishedAsync(app, runId);
        Assert.Equal("incomplete", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.True(run.GetProperty("cancelled").GetBoolean());
        Assert.Contains("copy may exist", Item(run, "m-1").GetProperty("detail").GetString());
    }

    [Fact]
    public async Task A_cancel_that_arrives_after_everything_was_handled_is_not_reported_as_a_cancellation()
    {
        var p = Rabbit(Msg("m-1"));
        p.ReplayGate = new TaskCompletionSource();
        p.CancelChangesNothing = true;
        await using var app = await AppAsync(Replayer, p);
        var runId = await StartAsync(app, ["m-1"]);
        await Eventually(() => p.Replays.Count == 1);
        await PostAsync(app, $"/api/environments/prod/replay-runs/{runId}/cancel");
        var run = await FinishedAsync(app, runId);
        Assert.Equal("replayed", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.False(run.GetProperty("cancelled").GetBoolean());
        Assert.Null(Assert.Single(app.Audit.Records).Detail);
    }

    [Fact]
    public async Task A_cancellation_nobody_asked_for_is_an_unknown_outcome_not_a_cancel()
    {
        var p = Rabbit(Msg("m-1"));
        p.ReplayFailure = new TaskCanceledException("The request was canceled due to the configured timeout.");   // what an HTTP client throws when it times out
        await using var app = await AppAsync(Replayer, p);
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        Assert.Equal("unknown", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.False(run.GetProperty("cancelled").GetBoolean());
        Assert.Contains("duplicate is possible", run.GetProperty("duplicateWarning").GetString());
        var record = Assert.Single(app.Audit.Records);
        Assert.Equal(AuditResults.Unknown, record.Result);
        Assert.Null(record.Detail);
    }

    [Fact]
    public async Task A_run_that_breaks_after_the_provider_returned_still_ends_and_frees_its_destination()
    {
        var p = Rabbit(Msg("m-1"), Msg("m-2"));
        p.ReplayReportIsBroken = true;
        await using var app = await AppAsync(Replayer, p);
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        Assert.Equal("failed", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.True(run.GetProperty("incomplete").GetBoolean());
        Assert.Equal(AuditResults.Failed, Assert.Single(app.Audit.Records).Result);
        Assert.Equal(HttpStatusCode.Accepted, (await ReplayAsync(app, ["m-2"])).StatusCode);   // not held by the run that broke
    }

    [Fact]
    public async Task An_id_the_provider_cannot_account_for_is_explained_as_missing_or_held_not_as_a_stop()
    {
        var p = Rabbit(Msg("m-1"));
        p.ReplayOutcomeFor = _ => ReplayOutcome.Incomplete;
        await using var app = await AppAsync(Replayer, p);
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        Assert.Equal("incomplete", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.Contains("may not be in the failure destination", Item(run, "m-1").GetProperty("detail").GetString());
        Assert.DoesNotContain("stopped before", Item(run, "m-1").GetProperty("detail").GetString());
    }

    [Fact]
    public async Task Cancelling_needs_the_replayer_role_and_a_finished_run_stays_as_it_was()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        var runId = await StartAsync(app, ["m-1"]);
        var before = await FinishedAsync(app, runId);
        var cancel = await Json(await PostAsync(app, $"/api/environments/prod/replay-runs/{runId}/cancel"));
        Assert.False(cancel.GetProperty("cancelRequested").GetBoolean());
        Assert.Equal("replayed", Item(cancel, "m-1").GetProperty("outcome").GetString());
        Assert.Equal(before.GetProperty("finishedAt").GetString(), cancel.GetProperty("finishedAt").GetString());
    }

    [Fact]
    public async Task Only_a_replayer_can_read_or_cancel_a_run()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(["ops-viewers"], p);
        Assert.Equal(HttpStatusCode.Forbidden, (await app.Client.GetAsync("/api/environments/prod/replay-runs/AAAAAAAAAAAAAAAAAAAAAAAA")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await PostAsync(app, "/api/environments/prod/replay-runs/AAAAAAAAAAAAAAAAAAAAAAAA/cancel")).StatusCode);
    }

    [Theory]
    [InlineData("AAAAAAAAAAAAAAAAAAAAAAAA")]   // made up
    [InlineData("short")]
    [InlineData("..%2Fsecrets")]
    public async Task An_unknown_or_malformed_run_id_is_not_found(string runId)
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync($"/api/environments/prod/replay-runs/{runId}")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await PostAsync(app, $"/api/environments/prod/replay-runs/{runId}/cancel")).StatusCode);
    }

    [Fact]
    public async Task A_run_is_not_found_through_another_environment()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        var runId = await StartAsync(app, ["m-1"]);
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync($"/api/environments/staging/replay-runs/{runId}")).StatusCode);
    }

    // ---- two at once (AC 8) ---------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_second_replay_on_the_same_destination_while_one_runs_is_refused_and_recorded()
    {
        var p = Rabbit(Msg("m-1"), Msg("m-2"));
        var gate = p.ReplayGate = new TaskCompletionSource();
        await using var app = await AppAsync(Replayer, p);
        var first = await StartAsync(app, ["m-1"]);
        await Eventually(() => p.Replays.Count == 1);
        var second = await ReplayAsync(app, ["m-2"]);
        Assert.Equal(HttpStatusCode.Conflict, second.StatusCode);
        Assert.Equal("replay-in-progress", (await Json(second)).GetProperty("code").GetString());
        Assert.Single(p.Replays);   // the second never reached the broker
        Assert.Equal(AuditResults.Rejected, app.Audit.Records.Last().Result);
        gate.SetResult();
        await FinishedAsync(app, first);
        Assert.Equal(HttpStatusCode.Accepted, (await ReplayAsync(app, ["m-2"])).StatusCode);   // free again
    }

    [Fact]
    public async Task A_message_another_operator_already_replayed_is_not_sent_again_and_is_not_a_failure()
    {
        var p = Rabbit(Msg("m-1"));
        await using var app = await AppAsync(Replayer, p);
        await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        var item = Item(run, "m-1");
        Assert.Equal("incomplete", item.GetProperty("outcome").GetString());
        Assert.Contains("not found when the failure destination was checked", item.GetProperty("detail").GetString());
        Assert.Single(p.Replays, r => !r.DryRun);   // the second run had nothing to send
        Assert.Equal(AuditResults.Rejected, app.Audit.Records.Last().Result);
    }

    [Fact]
    public async Task A_run_that_stops_on_a_failed_send_is_audited_failed_even_after_an_earlier_success()
    {
        var p = Rabbit(Msg("m-1"), Msg("m-2"), Msg("m-3"));
        p.StopAfterFirst = true;
        await using var app = await AppAsync(Replayer, p);
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1", "m-2", "m-3"]));
        Assert.Equal("replayed", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.Equal("failed", Item(run, "m-2").GetProperty("outcome").GetString());
        Assert.Equal("incomplete", Item(run, "m-3").GetProperty("outcome").GetString());
        Assert.Equal(AuditResults.Failed, Assert.Single(app.Audit.Records).Result);
    }

    [Fact]
    public async Task A_send_that_timed_out_is_an_unknown_outcome_with_the_duplicate_warning()
    {
        var p = Rabbit(Msg("m-1"), Msg("m-2"));
        p.StopAfterFirst = p.StopUnknown = true;
        await using var app = await AppAsync(Replayer, p);
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1", "m-2"]));
        Assert.Equal("unknown", Item(run, "m-2").GetProperty("outcome").GetString());
        Assert.Contains("duplicate", Item(run, "m-2").GetProperty("warnings")[0].GetString());
        Assert.Equal(AuditResults.Unknown, Assert.Single(app.Audit.Records).Result);
    }

    [Fact]
    public async Task A_request_refused_as_a_whole_still_records_an_outcome_for_every_id()
    {
        var p = Rabbit(Msg("v-1", FailureStage.Validation), Msg("ok"));
        await using var app = await AppAsync(Replayer, p);
        Assert.Equal(HttpStatusCode.Conflict, (await ReplayAsync(app, ["v-1", "ok"])).StatusCode);
        var record = Assert.Single(app.Audit.Records);
        Assert.Equal(new[] { ("ok", "not-attempted"), ("v-1", "acknowledgement-required") }, record.Outcomes.Select(o => (o.MessageId, o.Outcome)).OrderBy(o => o.MessageId).ToArray());
    }

    [Fact]
    public async Task A_locked_message_is_reported_skipped()
    {
        var p = Rabbit(Msg("m-1"));
        p.ReplayOutcomeFor = _ => ReplayOutcome.SkippedLocked;
        await using var app = await AppAsync(Replayer, p);
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        Assert.Equal("skippedLocked", Item(run, "m-1").GetProperty("outcome").GetString());
        Assert.Equal(AuditResults.Rejected, Assert.Single(app.Audit.Records).Result);   // nothing was replayed
    }

    // ---- the registry of runs -------------------------------------------------------------------------------------------------------------

    [Fact]
    public void A_run_is_found_only_by_its_owner_in_its_environment_and_is_forgotten_after_a_while()
    {
        var clock = new Clock(DateTimeOffset.Parse("2026-12-31T10:00:00Z"));
        var runs = new ReplayRuns(clock);
        var (run, _) = runs.TryStart("alice", "prod", "rabbitmq", "errors", ["m-1"], CancellationToken.None);
        Assert.NotNull(run);
        Assert.Same(run, runs.Find(run!.Id, "alice", "prod"));
        Assert.Null(runs.Find(run.Id, "bob", "prod"));
        Assert.Null(runs.Find(run.Id, "alice", "staging"));
        runs.Finish(run, new ReplayRunResult([], false, false, true, clock.GetUtcNow()));
        Assert.NotNull(runs.Find(run.Id, "alice", "prod"));
        clock.Advance(ReplayRuns.KeepFinished + TimeSpan.FromSeconds(1));
        Assert.Null(runs.Find(run.Id, "alice", "prod"));
    }

    [Fact]
    public void One_person_has_one_run_per_destination_and_the_process_a_fixed_number()
    {
        var runs = new ReplayRuns(TimeProvider.System);
        Assert.NotNull(runs.TryStart("alice", "prod", "rabbitmq", "errors", ["a"], CancellationToken.None).Run);
        Assert.Equal(ReplayRuns.StartRefusal.AlreadyRunning, runs.TryStart("alice", "prod", "rabbitmq", "errors", ["b"], CancellationToken.None).Refusal);
        Assert.NotNull(runs.TryStart("bob", "prod", "rabbitmq", "errors", ["b"], CancellationToken.None).Run);   // another person may (the broker's lock decides who wins)
        for (var i = 0; i < ReplayRuns.MaxActive - 2; i++) Assert.NotNull(runs.TryStart($"u{i}", "prod", "rabbitmq", "errors", ["a"], CancellationToken.None).Run);
        Assert.Equal(ReplayRuns.StartRefusal.Busy, runs.TryStart("late", "prod", "rabbitmq", "errors", ["a"], CancellationToken.None).Refusal);
    }

    [Fact]
    public void Run_ids_are_unguessable_and_distinct()
    {
        var runs = new ReplayRuns(TimeProvider.System);
        var ids = Enumerable.Range(0, 20).Select(i => runs.TryStart($"u{i}", "prod", "rabbitmq", "errors", ["a"], CancellationToken.None).Run!.Id).ToList();
        Assert.Equal(20, ids.Distinct().Count());
        Assert.All(ids, id => Assert.Matches("^[A-Za-z0-9_-]{24}$", id));
    }

    // ---- the audit result rule ------------------------------------------------------------------------------------------------------------

    [Theory]
    [InlineData(new[] { "replayed", "replayed" }, AuditResults.Accepted)]
    [InlineData(new[] { "replayed", "notFound" }, AuditResults.Accepted)]
    [InlineData(new[] { "replayed", "failed" }, AuditResults.Failed)]
    [InlineData(new[] { "replayed", "unknown", "failed" }, AuditResults.Unknown)]
    [InlineData(new[] { "notFound", "incomplete" }, AuditResults.Rejected)]
    public void The_audit_result_is_the_worst_outcome_first(string[] outcomes, string expected) =>
        Assert.Equal(expected, ReplayEndpoints.ResultOf([.. outcomes.Select((o, i) => new ReplayRunItem($"m-{i}", o, null, null, null, []))]));

    // ---- nothing leaks --------------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task No_response_or_audit_record_carries_a_payload()
    {
        const string Sentinel = "PAYLOAD-SENTINEL-8812";
        var p = Rabbit(InspectableProvider.Msg("rabbitmq", "prod", "errors", "m-1", payload: "{\"a\":\"" + Sentinel + "\"}", at: At));
        await using var app = await AppAsync(Replayer, p);
        var preview = await (await PreviewAsync(app, ["m-1"])).Content.ReadAsStringAsync();
        var run = await FinishedAsync(app, await StartAsync(app, ["m-1"]));
        Assert.DoesNotContain(Sentinel, preview);
        Assert.DoesNotContain(Sentinel, run.GetRawText());
        Assert.DoesNotContain(Sentinel, System.Text.Json.JsonSerializer.Serialize(app.Audit.Records));
        Assert.All(p.Calls, c => Assert.False(c.IncludePayload));
    }

    /// <summary>Records the intent but fails when asked to complete: as a database that goes away mid-run would.</summary>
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

    private sealed class Clock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan by) => _now += by;
    }

    private static async Task Eventually(Func<bool> condition)
    {
        for (var i = 0; i < 400; i++)
        {
            if (condition()) return;
            await Task.Delay(10);
        }
        throw new TimeoutException("The condition never held.");
    }
}
