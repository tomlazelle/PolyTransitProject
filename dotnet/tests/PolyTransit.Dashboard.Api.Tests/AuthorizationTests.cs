using System.Net;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text.Json;
using Microsoft.AspNetCore.Authorization;
using Microsoft.Extensions.DependencyInjection;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Security;

namespace PolyTransit.Dashboard.Api.Tests;

public sealed class AuthorizationTests : IAsyncLifetime
{
    private FakeIdp _idp = null!;

    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private static string[] Roles(JsonElement session) => session.GetProperty("roles").EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public async Task A_viewer_lists_the_destinations_of_a_visible_environment_with_what_each_allows()
    {
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();
        var response = await app.Client.GetAsync("/api/environments/prod/destinations");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var body = await response.Content.ReadFromJsonAsync<JsonElement>();
        var d = Assert.Single(body.GetProperty("destinations").EnumerateArray());
        Assert.Equal("orders-error", d.GetProperty("id").GetString());
        Assert.Equal("rabbitmq", d.GetProperty("provider").GetString());
        Assert.Equal("event", d.GetProperty("kind").GetString());
        Assert.Equal("getAndRequeue", d.GetProperty("inspectionEffect").GetString());
        var caps = d.GetProperty("capabilities");
        Assert.True(caps.GetProperty("inspect").GetProperty("allowed").GetBoolean());
        Assert.False(caps.GetProperty("replay").GetProperty("allowed").GetBoolean());   // AllowReplay defaults to false: a read-only identity
        Assert.Contains("read-only", caps.GetProperty("replay").GetProperty("reason").GetString());
        Assert.DoesNotContain("amqp-secret-value", await response.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task An_environment_that_is_unknown_invalid_or_not_visible_looks_the_same()
    {
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();   // a viewer: staging lists "replayer" as its role
        var answers = new[] { "staging", "nope", "Prod", "..%2F..%2Fetc", "prod%2F..", "%2e%2e", new string('a', 200) };
        foreach (var name in answers)
        {
            var r = await app.Client.GetAsync($"/api/environments/{name}/destinations");
            Assert.Equal(HttpStatusCode.NotFound, r.StatusCode);
            Assert.Equal("", await r.Content.ReadAsStringAsync());
        }
    }

    [Fact]
    public async Task A_replayer_sees_the_environment_that_lists_the_role_and_replay_is_allowed_there()
    {
        _idp.Groups = ["ops-viewers", "ops-replayers"];
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();
        var r = await app.Client.GetAsync("/api/environments/staging/destinations");
        Assert.Equal(HttpStatusCode.OK, r.StatusCode);
        var d = (await r.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("destinations")[0];
        Assert.True(d.GetProperty("capabilities").GetProperty("replay").GetProperty("allowed").GetBoolean());
    }

    [Fact]
    public async Task A_user_with_a_role_that_does_not_read_gets_403_and_sees_no_environment()
    {
        _idp.Groups = ["ops-publishers"];   // contract-publisher: separate from reading failed messages
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();
        var s = await app.SessionAsync();
        Assert.Equal(["contract-publisher"], Roles(s));
        Assert.Empty(s.GetProperty("environments").EnumerateArray());
        Assert.Equal(HttpStatusCode.Forbidden, (await app.Client.GetAsync("/api/environments/prod/destinations")).StatusCode);
    }

    [Fact]
    public async Task A_user_whose_groups_map_to_no_role_can_sign_in_but_do_nothing()
    {
        _idp.Groups = ["some-unrelated-group"];
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();
        var s = await app.SessionAsync();
        Assert.Empty(Roles(s));
        Assert.Equal(HttpStatusCode.Forbidden, (await app.Client.GetAsync("/api/environments/prod/destinations")).StatusCode);
    }

    [Fact]
    public async Task A_role_taken_away_in_the_identity_provider_stops_working_at_the_next_refresh()
    {
        _idp.Groups = ["ops-viewers", "ops-replayers"];
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Auth:RoleRefreshInterval"] = "00:00:01");
        await app.SignInAsync();
        Assert.Equal(["replayer", "viewer"], Roles(await app.SessionAsync()));
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/environments/staging/destinations")).StatusCode);

        _idp.Groups = ["ops-viewers"];
        await Task.Delay(1300);
        Assert.Equal(["viewer"], Roles(await app.SessionAsync()));
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync("/api/environments/staging/destinations")).StatusCode);

        _idp.Groups = [];
        await Task.Delay(1300);
        Assert.Equal(HttpStatusCode.Forbidden, (await app.Client.GetAsync("/api/environments/prod/destinations")).StatusCode);
    }

    [Fact]
    public async Task A_revoked_token_or_an_unreachable_provider_ends_the_session()
    {
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Auth:RoleRefreshInterval"] = "00:00:01");
        await app.SignInAsync();
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/session")).StatusCode);
        _idp.RevokeAll = true;
        await Task.Delay(1300);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/session")).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/session")).StatusCode);   // and it stays ended

        _idp.RevokeAll = false;
        await app.SignInAsync();
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/session")).StatusCode);
        await _idp.DisposeAsync();
        await Task.Delay(1300);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/session")).StatusCode);   // fail closed
        _idp = await FakeIdp.StartAsync();   // so DisposeAsync has something to stop
    }

    [Fact]
    public async Task An_access_token_that_has_expired_is_renewed_with_the_refresh_token_and_the_session_continues()
    {
        _idp.TokenLifetimeSeconds = 1;
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Auth:RoleRefreshInterval"] = "00:00:01");
        await app.SignInAsync();
        await Task.Delay(1300);
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/session")).StatusCode);
        Assert.True(_idp.RefreshGrants >= 1, "the refresh token was used");
    }

    [Fact]
    public async Task A_subject_that_changes_under_the_same_session_ends_it()
    {
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Auth:RoleRefreshInterval"] = "00:00:01");
        await app.SignInAsync();
        _idp.Subject = "someone-else";
        await Task.Delay(1300);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/session")).StatusCode);
    }

    [Fact]
    public async Task The_provider_is_not_asked_again_inside_the_refresh_interval()
    {
        await using var app = DashApp.Create(_idp);   // the default interval is five minutes
        await app.SignInAsync();
        var before = _idp.UserInfoCalls;
        for (var i = 0; i < 5; i++) Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/session")).StatusCode);
        Assert.Equal(before, _idp.UserInfoCalls);
    }

    private sealed class FakeClock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;
        public void Advance(TimeSpan by) => _now += by;
        public override DateTimeOffset GetUtcNow() => _now;
    }

    [Fact]
    public async Task The_session_lifetime_is_absolute_a_role_refresh_does_not_extend_it()
    {
        var clock = new FakeClock(DateTimeOffset.UtcNow);
        await using var app = DashApp.Create(_idp, s => { s["Dashboard:Auth:SessionLifetime"] = "00:05:00"; s["Dashboard:Auth:RoleRefreshInterval"] = "00:01:00"; }, clock);
        await app.SignInAsync();
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/session")).StatusCode);

        var calls = _idp.UserInfoCalls;
        clock.Advance(TimeSpan.FromMinutes(4));   // active, and a refresh falls due
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/session")).StatusCode);
        Assert.True(_idp.UserInfoCalls > calls, "the roles were re-read");

        clock.Advance(TimeSpan.FromMinutes(1.5));   // five and a half minutes after sign-in: the refresh at four minutes bought nothing
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/session")).StatusCode);
    }

    [Fact]
    public async Task Roles_that_only_the_id_token_carries_survive_a_refresh_and_stay_current()
    {
        _idp.GroupsInUserInfo = false;   // user info has no groups: the claim comes back in the refresh grant's ID token
        _idp.Groups = ["ops-viewers", "ops-replayers"];
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Auth:RoleRefreshInterval"] = "00:00:01");
        await app.SignInAsync();
        Assert.Equal(["replayer", "viewer"], Roles(await app.SessionAsync()));

        await Task.Delay(1300);
        Assert.Equal(["replayer", "viewer"], Roles(await app.SessionAsync()));   // not stripped
        Assert.True(_idp.RefreshGrants >= 1);

        _idp.Groups = ["ops-viewers"];
        await Task.Delay(1300);
        Assert.Equal(["viewer"], Roles(await app.SessionAsync()));
    }

    [Fact]
    public async Task When_the_role_claim_cannot_be_found_anywhere_the_session_ends_instead_of_losing_its_roles()
    {
        _idp.GroupsInUserInfo = false;
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Auth:RoleRefreshInterval"] = "00:00:01");
        await app.SignInAsync();
        Assert.Equal(["viewer"], Roles(await app.SessionAsync()));
        _idp.GroupsInIdToken = false;   // the refreshed ID token no longer has it either
        await Task.Delay(1300);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/session")).StatusCode);
    }

    [Fact]
    public async Task Parallel_requests_after_the_interval_refresh_once_and_nobody_is_signed_out()
    {
        _idp.TokenLifetimeSeconds = 1;       // every refresh needs the refresh token
        _idp.RotateRefreshTokens = true;     // which can be used once
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Auth:RoleRefreshInterval"] = "00:00:01");
        await app.SignInAsync();
        await Task.Delay(1300);
        var before = _idp.RefreshGrants;
        var codes = await Task.WhenAll(Enumerable.Range(0, 8).Select(async _ => (await app.Client.GetAsync("/api/session")).StatusCode));
        Assert.All(codes, c => Assert.Equal(HttpStatusCode.OK, c));
        Assert.Equal(before + 1, _idp.RefreshGrants);
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/session")).StatusCode);
    }

    [Fact]
    public async Task A_role_claim_sent_as_one_space_delimited_string_is_read_as_a_list()
    {
        _idp.GroupsAsOneString = true;
        _idp.Groups = ["ops-viewers", "ops-replayers"];
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();
        Assert.Equal(["replayer", "viewer"], Roles(await app.SessionAsync()));
    }

    [Fact]
    public async Task A_csrf_token_stays_valid_when_the_roles_change_at_a_refresh()
    {
        _idp.Groups = ["ops-viewers", "ops-replayers"];
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Auth:RoleRefreshInterval"] = "00:00:01");
        await app.SignInAsync();
        var token = (await app.SessionAsync()).GetProperty("csrfToken").GetString()!;
        _idp.Groups = ["ops-viewers"];
        await Task.Delay(1300);
        using var request = new HttpRequestMessage(HttpMethod.Post, "/auth/logout");
        request.Headers.Add("X-CSRF-TOKEN", token);
        Assert.Equal(HttpStatusCode.NoContent, (await app.Client.SendAsync(request)).StatusCode);
    }

    [Theory]
    [InlineData("viewer", new[] { "read" })]
    [InlineData("payload-reader", new[] { "read", "payload-reader" })]
    [InlineData("replayer", new[] { "read", "replayer" })]
    [InlineData("repairer", new[] { "read", "repairer" })]
    [InlineData("contract-publisher", new[] { "contract-publisher" })]
    [InlineData("audit-reader", new[] { "audit-reader" })]
    public async Task Each_role_satisfies_only_its_own_policies_and_no_role_implies_another(string role, string[] expected)
    {
        await using var app = DashApp.Create(_idp);
        var authorization = app.Services.GetRequiredService<IAuthorizationService>();
        var user = SessionIdentity.Create("u", "n", [role]);
        var satisfied = new List<string>();
        foreach (var policy in new[] { "read", "payload-reader", "replayer", "repairer", "contract-publisher", "audit-reader" })
            if ((await authorization.AuthorizeAsync(user, policy)).Succeeded) satisfied.Add(policy);
        Assert.Equal(expected.Order(), satisfied.Order());
        Assert.False((await authorization.AuthorizeAsync(SessionIdentity.Create("u", null, []), "read")).Succeeded);
    }
}
