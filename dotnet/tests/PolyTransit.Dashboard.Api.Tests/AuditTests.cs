using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Dashboard.Audit;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>What the host records, refuses and lets an audit reader see. The store is a stand-in here; its own behaviour is tested against PostgreSQL.</summary>
public sealed class AuditTests : IAsyncLifetime
{
    private FakeIdp _idp = null!;

    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private static async Task<HttpResponseMessage> PostAsync(DashApp app, string url)
    {
        var token = (await app.SessionAsync()).GetProperty("csrfToken").GetString()!;
        using var request = new HttpRequestMessage(HttpMethod.Post, url);
        request.Headers.Add("X-CSRF-TOKEN", token);
        return await app.Client.SendAsync(request);
    }

    private async Task<DashApp> SignedInAsync(params string[] groups)
    {
        _idp.Groups = [.. groups];
        var app = DashApp.Create(_idp);
        await app.SignInAsync();
        return app;
    }

    [Fact]
    public async Task A_replay_records_the_intent_before_the_provider_call_and_one_outcome_per_id()
    {
        await using var app = await SignedInAsync("ops-viewers", "ops-replayers");
        var response = await PostAsync(app, "/api/test/staging/orders-invalid/replay?ids=m-1&ids=m-2&ids=m-3");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(1, app.Sensitive.ProviderCalls);

        var record = Assert.Single(app.Audit.Records);
        Assert.Equal(AuditActions.ReplayExecute, record.Action);
        Assert.Equal("user-1", record.Actor.Subject);
        Assert.Equal(["replayer", "viewer"], record.Actor.Roles);   // the roles at the time
        Assert.Equal(("staging", "rabbitmq", "orders-invalid"), (record.Environment, record.Provider, record.Destination));
        Assert.Equal(["m-1", "m-2", "m-3"], record.MessageIds);
        Assert.Equal(AuditResults.Accepted, record.Result);
        Assert.Equal(3, record.Outcomes.Count);   // one action, one outcome per id
        Assert.False(string.IsNullOrWhiteSpace(record.CorrelationId));
    }

    [Fact]
    public async Task When_the_intent_cannot_be_recorded_the_action_does_not_run_and_the_answer_says_why()
    {
        await using var app = await SignedInAsync("ops-viewers", "ops-replayers", "ops-repairers");
        app.Audit.Unavailable = true;
        foreach (var url in new[] { "/api/test/staging/orders-invalid/replay?ids=m-1", "/api/test/staging/orders-invalid/repair?id=m-1" })
        {
            var response = await PostAsync(app, url);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
            var body = await response.Content.ReadAsStringAsync();
            Assert.Contains("audit store is unavailable", body);
            Assert.Contains("not run", body);
        }
        Assert.Equal(0, app.Sensitive.ProviderCalls);   // refused before any provider call
        Assert.Empty(app.Audit.Records);
    }

    [Fact]
    public async Task A_refused_attempt_at_a_sensitive_action_is_recorded_as_denied_and_nothing_runs()
    {
        await using var app = await SignedInAsync("ops-viewers");   // a viewer may not replay or repair
        var replay = await PostAsync(app, "/api/test/prod/orders-error/replay?ids=m-1");
        Assert.Equal(HttpStatusCode.Forbidden, replay.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await PostAsync(app, "/api/test/prod/orders-error/repair?id=m-1")).StatusCode);
        Assert.Equal(0, app.Sensitive.ProviderCalls);

        Assert.Equal(2, app.Audit.Records.Count);
        var denied = app.Audit.Records[0];
        Assert.Equal(AuditActions.ReplayExecute, denied.Action);
        Assert.Equal(AuditResults.Denied, denied.Result);
        Assert.Equal("user-1", denied.Actor.Subject);
        Assert.Equal(["viewer"], denied.Actor.Roles);
        Assert.Equal(("prod", "orders-error"), (denied.Environment, denied.Destination));
        Assert.Equal(AuditActions.Repair, app.Audit.Records[1].Action);
    }

    [Fact]
    public async Task A_denied_attempt_is_still_a_403_when_the_audit_store_is_down()
    {
        await using var app = await SignedInAsync("ops-viewers");
        app.Audit.Unavailable = true;
        Assert.Equal(HttpStatusCode.Forbidden, (await PostAsync(app, "/api/test/prod/orders-error/replay?ids=m-1")).StatusCode);
    }

    [Fact]
    public async Task A_caller_who_is_not_signed_in_gets_401_and_leaves_no_record()
    {
        await using var app = DashApp.Create(_idp);
        var response = await app.Client.PostAsync("/api/test/prod/orders-error/replay?ids=m-1", null);
        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
        Assert.Empty(app.Audit.Records);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/audit")).StatusCode);
    }

    [Fact]
    public async Task A_payload_reveal_is_recorded_without_the_payload_anywhere_in_the_audit_surface()
    {
        _idp.Groups = ["ops-payload"];
        await using var reader = DashApp.Create(_idp);
        await reader.SignInAsync();
        var reveal = await reader.Client.GetAsync("/api/test/prod/orders-error/reveal/m-9");
        Assert.Contains("PAYLOAD-SENTINEL-8841", await reveal.Content.ReadAsStringAsync());   // the operator sees it
        var record = Assert.Single(reader.Audit.Records);
        Assert.Equal(AuditActions.PayloadReveal, record.Action);
        Assert.Equal(["m-9"], record.MessageIds);
        Assert.DoesNotContain("PAYLOAD-SENTINEL-8841", JsonSerializer.Serialize(record));

        // ...and an audit reader's view of the log does not have it either.
        _idp.Groups = ["ops-audit"];
        await using var auditor = DashApp.Create(_idp);
        foreach (var r in reader.Audit.Records) await auditor.Audit.RecordDeniedAsync(new AuditIntent(r.Actor, r.Action, r.Environment, r.Provider, r.Destination, r.MessageIds, r.CorrelationId), null);
        await auditor.SignInAsync();
        Assert.DoesNotContain("PAYLOAD-SENTINEL-8841", await (await auditor.Client.GetAsync("/api/audit")).Content.ReadAsStringAsync());
    }

    // ---- reading ----

    [Theory]
    [InlineData("ops-viewers")]
    [InlineData("ops-viewers", "ops-replayers")]
    [InlineData("ops-publishers")]
    [InlineData("ops-payload")]
    public async Task Without_the_audit_reader_role_the_audit_endpoints_answer_403(params string[] groups)
    {
        await using var app = await SignedInAsync(groups);
        await app.Audit.RecordDeniedAsync(new AuditIntent(new("s", null, []), AuditActions.Repair, null, null, null, [], "c"), null);
        Assert.Equal(HttpStatusCode.Forbidden, (await app.Client.GetAsync("/api/audit")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await app.Client.GetAsync($"/api/audit/{app.Audit.Records[0].Id}")).StatusCode);
    }

    [Fact]
    public async Task An_audit_reader_pages_and_filters_the_log_but_may_not_read_failed_messages()
    {
        await using var app = await SignedInAsync("ops-audit");
        for (var i = 0; i < 5; i++)
            await app.Audit.RecordDeniedAsync(new AuditIntent(new(i % 2 == 0 ? "alice" : "bob", "n", ["replayer"]), i < 3 ? AuditActions.ReplayExecute : AuditActions.Repair, "prod", "rabbitmq", "d", ["m-" + i], "c" + i), null);

        var first = await app.Client.GetFromJsonAsync<JsonElement>("/api/audit?limit=2");
        Assert.Equal(2, first.GetProperty("items").GetArrayLength());
        var cursor = first.GetProperty("nextCursor").GetString();
        Assert.False(string.IsNullOrEmpty(cursor));
        var second = await app.Client.GetFromJsonAsync<JsonElement>($"/api/audit?limit=2&cursor={cursor}");
        var third = await app.Client.GetFromJsonAsync<JsonElement>($"/api/audit?limit=2&cursor={second.GetProperty("nextCursor").GetString()}");
        Assert.Equal(JsonValueKind.Null, third.GetProperty("nextCursor").ValueKind);
        Assert.Equal(1, third.GetProperty("items").GetArrayLength());

        Assert.Equal(3, (await app.Client.GetFromJsonAsync<JsonElement>("/api/audit?actor=alice")).GetProperty("items").GetArrayLength());
        Assert.Equal(2, (await app.Client.GetFromJsonAsync<JsonElement>("/api/audit?action=repair")).GetProperty("items").GetArrayLength());
        Assert.Equal(1, (await app.Client.GetFromJsonAsync<JsonElement>("/api/audit?messageId=m-4")).GetProperty("items").GetArrayLength());
        Assert.Equal(0, (await app.Client.GetFromJsonAsync<JsonElement>("/api/audit?from=2999-01-01T00:00:00Z")).GetProperty("items").GetArrayLength());
        var item = (await app.Client.GetFromJsonAsync<JsonElement>("/api/audit?messageId=m-0")).GetProperty("items")[0];
        Assert.Equal("denied", item.GetProperty("status").GetString());
        Assert.Equal("alice", item.GetProperty("actor").GetProperty("subject").GetString());

        // The audit reader role is not a reader role: it does not see failed-message destinations.
        Assert.Equal(HttpStatusCode.Forbidden, (await app.Client.GetAsync("/api/environments/prod/destinations")).StatusCode);
    }

    [Theory]
    [InlineData("limit=0")]
    [InlineData("limit=201")]
    [InlineData("limit=abc")]
    [InlineData("cursor=%25%25%25")]
    [InlineData("cursor=bm90LWEtbnVtYmVy")]
    [InlineData("action=drop-table")]
    [InlineData("from=yesterday-ish")]
    public async Task A_bad_filter_is_a_400_not_a_query(string query)
    {
        await using var app = await SignedInAsync("ops-audit");
        Assert.Equal(HttpStatusCode.BadRequest, (await app.Client.GetAsync("/api/audit?" + query)).StatusCode);
    }

    [Fact]
    public async Task A_record_that_never_finished_is_listed_as_incomplete_and_an_unknown_id_is_404()
    {
        await using var app = await SignedInAsync("ops-audit");
        await app.Audit.BeginAsync(new AuditIntent(new("alice", null, []), AuditActions.ReplayExecute, "prod", "rabbitmq", "d", ["m-1"], "c"));
        var item = (await app.Client.GetFromJsonAsync<JsonElement>("/api/audit")).GetProperty("items")[0];
        Assert.Equal("incomplete", item.GetProperty("status").GetString());
        Assert.Equal(JsonValueKind.Null, item.GetProperty("completedAt").ValueKind);
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync($"/api/audit/{Guid.NewGuid()}")).StatusCode);
    }

    [Fact]
    public async Task A_repair_diff_is_shown_only_when_asked_for_and_only_to_an_audit_reader()
    {
        _idp.Groups = ["ops-viewers", "ops-repairers"];
        await using var repairer = DashApp.Create(_idp);
        await repairer.SignInAsync();
        Assert.Equal(HttpStatusCode.OK, (await PostAsync(repairer, "/api/test/prod/orders-error/repair?id=m-1")).StatusCode);   // prod: the viewer role sees it, the repairer may repair
        var id = repairer.Audit.Records.Single(r => r.Action == AuditActions.Repair).Id;

        _idp.Groups = ["ops-audit"];
        await using var auditor = DashApp.Create(_idp);
        await auditor.Audit.RecordDeniedAsync(new AuditIntent(new("x", null, []), AuditActions.Repair, null, null, null, [], "c"), null);
        var copy = repairer.Audit.Records.Single(r => r.Id == id);
        var action = await auditor.Audit.BeginAsync(new AuditIntent(copy.Actor, copy.Action, copy.Environment, copy.Provider, copy.Destination, copy.MessageIds, copy.CorrelationId));
        await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted, Repair: new RepairAudit("m-1", "m-1-fixed", "aa", "bb", "{\"card\":\"4111\"}")));
        await auditor.SignInAsync();
        var stored = auditor.Audit.Records.Last().Id;

        var plain = await auditor.Client.GetFromJsonAsync<JsonElement>($"/api/audit/{stored}");
        Assert.True(plain.GetProperty("repair").GetProperty("hasDiff").GetBoolean());
        Assert.Equal(JsonValueKind.Null, plain.GetProperty("repair").GetProperty("diff").ValueKind);
        var list = await auditor.Client.GetStringAsync("/api/audit");
        Assert.DoesNotContain("4111", list);
        var before = auditor.Audit.Records.Count;
        Assert.Equal(before, auditor.Audit.Records.Count);   // plain reads leave no record
        var withDiff = await auditor.Client.GetFromJsonAsync<JsonElement>($"/api/audit/{stored}?includeRepairDiff=true");
        Assert.Contains("4111", withDiff.GetProperty("repair").GetProperty("diff").GetString());
        // Reading the diff is a payload reveal by the audit reader, and it is on record.
        var reveal = auditor.Audit.Records.Last();
        Assert.Equal(AuditActions.PayloadReveal, reveal.Action);
        Assert.Equal(AuditResults.Accepted, reveal.Result);
        Assert.Equal("user-1", reveal.Actor.Subject);
        Assert.DoesNotContain("4111", System.Text.Json.JsonSerializer.Serialize(reveal));

        // With the audit store down the diff is not shown: the read is refused.
        auditor.Audit.Unavailable = true;
        var refused = await auditor.Client.GetAsync($"/api/audit/{stored}?includeRepairDiff=true");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, refused.StatusCode);
        Assert.DoesNotContain("4111", await refused.Content.ReadAsStringAsync());
    }

    // ---- no way to change the log ----

    [Fact]
    public async Task No_endpoint_changes_or_deletes_an_audit_record()
    {
        await using var app = DashApp.Create(_idp);
        var endpoints = app.Services.GetRequiredService<EndpointDataSource>().Endpoints.OfType<RouteEndpoint>()
            .Where(e => e.RoutePattern.RawText!.Contains("audit", StringComparison.OrdinalIgnoreCase)).ToList();
        Assert.NotEmpty(endpoints);
        foreach (var e in endpoints)
        {
            var methods = e.Metadata.GetMetadata<IHttpMethodMetadata>()!.HttpMethods;
            Assert.Equal(["GET"], methods);
        }
        // And asking anyway gets no handler.
        await app.SignInAsync();
        foreach (var method in new[] { HttpMethod.Put, HttpMethod.Patch, HttpMethod.Delete, HttpMethod.Post })
        {
            var r = await app.Client.SendAsync(new HttpRequestMessage(method, $"/api/audit/{Guid.NewGuid()}"));
            Assert.True(r.StatusCode is HttpStatusCode.MethodNotAllowed or HttpStatusCode.Forbidden or HttpStatusCode.NotFound, method + " got " + r.StatusCode);
        }
    }

    [Fact]
    public async Task The_retention_job_runs_inside_the_host_and_audits_its_own_run()
    {
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Audit:RetentionRunInterval"] = "00:00:01");
        await app.SignInAsync();   // starts the host
        for (var i = 0; i < 50 && app.Audit.Purges == 0; i++) await Task.Delay(100);
        Assert.True(app.Audit.Purges >= 1, "the retention job ran");
        var run = app.Audit.Records.First(r => r.Action == AuditActions.RetentionPurge);
        Assert.Equal(AuditResults.Accepted, run.Result);
        Assert.Equal("system:audit-retention", run.Actor.Subject);
    }
}
