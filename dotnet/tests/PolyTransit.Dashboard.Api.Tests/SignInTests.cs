using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace PolyTransit.Dashboard.Api.Tests;

public sealed class SignInTests : IAsyncLifetime
{
    private FakeIdp _idp = null!;

    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private static string[] Roles(JsonElement session) => session.GetProperty("roles").EnumerateArray().Select(e => e.GetString()!).ToArray();

    private static string[] Environments(JsonElement session) => session.GetProperty("environments").EnumerateArray().Select(e => e.GetProperty("name").GetString()!).ToArray();

    [Fact]
    public async Task An_anonymous_request_to_the_api_is_a_401_with_no_data_and_no_redirect_while_health_is_open()
    {
        await using var app = DashApp.Create(_idp);
        var session = await app.Client.GetAsync("/api/session");
        Assert.Equal(HttpStatusCode.Unauthorized, session.StatusCode);
        Assert.Null(session.Headers.Location);
        Assert.Equal("", await session.Content.ReadAsStringAsync());
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/environments/prod/destinations")).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/anything-else")).StatusCode);   // deny by default, even for a path that does not exist
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/health")).StatusCode);
    }

    [Fact]
    public async Task Sign_in_gives_an_opaque_session_cookie_and_the_browser_never_sees_a_token()
    {
        await using var app = DashApp.Create(_idp);
        var callback = await app.SignInAsync();
        Assert.Equal(HttpStatusCode.Redirect, callback.StatusCode);
        Assert.Equal("/", callback.Headers.Location!.OriginalString);

        var cookies = callback.Headers.GetValues("Set-Cookie").ToArray();
        var session = Assert.Single(cookies, c => c.StartsWith("__Host-dashboard-session="));
        Assert.Contains("httponly", session, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("secure", session, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("samesite=strict", session, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("domain=", session, StringComparison.OrdinalIgnoreCase);
        var value = Regex.Match(session, "^__Host-dashboard-session=([^;]*)").Groups[1].Value;
        Assert.True(value.Length < 400, "the cookie holds a key, not a ticket");

        var body = await (await app.Client.GetAsync("/api/session")).Content.ReadAsStringAsync();
        foreach (var secret in new[] { _idp.LastAccessToken!, _idp.LastIdToken!, _idp.LastRefreshToken!, FakeIdp.ClientSecret })
        {
            Assert.DoesNotContain(secret, string.Join('\n', cookies));
            Assert.DoesNotContain(secret, body);
            Assert.DoesNotContain(secret, string.Join('\n', callback.Headers.Select(h => h.Key + string.Join(',', h.Value))));
        }
        Assert.DoesNotContain("amqp-secret-value", body);   // nor a broker credential
    }

    [Fact]
    public async Task The_session_reports_identity_roles_visible_environments_and_a_csrf_token()
    {
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();
        var s = await app.SessionAsync();
        Assert.Equal("user-1", s.GetProperty("user").GetProperty("subject").GetString());
        Assert.Equal("Ada Operator", s.GetProperty("user").GetProperty("name").GetString());
        Assert.Equal(["viewer"], Roles(s));
        Assert.Equal(["prod"], Environments(s));          // staging is for replayers only
        Assert.False(string.IsNullOrEmpty(s.GetProperty("csrfToken").GetString()));
        Assert.False(s.GetProperty("environments")[0].GetProperty("providers")[0].GetProperty("capabilities").GetProperty("replay").GetProperty("allowed").GetBoolean());
    }

    [Fact]
    public async Task Roles_are_read_from_user_info_when_the_id_token_does_not_carry_them()
    {
        _idp.GroupsInIdToken = false;
        _idp.Groups = ["ops-viewers", "ops-replayers", "some-unmapped-group"];
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();
        var s = await app.SessionAsync();
        Assert.Equal(["replayer", "viewer"], Roles(s));
        Assert.Equal(["prod", "staging"], Environments(s));
    }

    [Fact]
    public async Task A_failed_sign_in_creates_no_session_and_does_not_say_why()
    {
        await using var app = DashApp.Create(_idp);
        var bogus = await app.Client.GetAsync("/auth/callback?code=nope&state=nope");
        Assert.Equal(HttpStatusCode.Redirect, bogus.StatusCode);
        Assert.Equal("/?signin=failed", bogus.Headers.Location!.OriginalString);
        Assert.DoesNotContain(bogus.Headers, h => h.Key == "Set-Cookie" && h.Value.Any(v => v.StartsWith("__Host-dashboard-session=")));

        _idp.DenyNextAuthorize = true;
        var denied = await app.SignInAsync();
        Assert.Equal("/?signin=failed", denied.Headers.Location!.OriginalString);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/session")).StatusCode);
    }

    [Theory]
    [InlineData("https://evil.example/", "/")]
    [InlineData("//evil.example", "/")]
    [InlineData("/\\evil.example", "/")]
    [InlineData("/\t/evil.example", "/")]
    [InlineData("/contracts", "/contracts")]
    public async Task Only_a_path_on_this_host_is_followed_after_sign_in(string returnUrl, string expected)
    {
        await using var app = DashApp.Create(_idp);
        var callback = await app.SignInAsync(returnUrl);
        Assert.Equal(expected, callback.Headers.Location!.OriginalString);
    }

    [Fact]
    public async Task Sign_out_needs_the_csrf_token_and_ends_the_session()
    {
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();
        var token = (await app.SessionAsync()).GetProperty("csrfToken").GetString()!;

        var without = await app.Client.PostAsync("/auth/logout", null);
        Assert.Equal(HttpStatusCode.Forbidden, without.StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/session")).StatusCode);   // still signed in

        using var request = new HttpRequestMessage(HttpMethod.Post, "/auth/logout");
        request.Headers.Add("X-CSRF-TOKEN", token);
        Assert.Equal(HttpStatusCode.NoContent, (await app.Client.SendAsync(request)).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/session")).StatusCode);

        // A token from another session or a made-up one is no better than none.
        await app.SignInAsync();
        using var forged = new HttpRequestMessage(HttpMethod.Post, "/auth/logout");
        forged.Headers.Add("X-CSRF-TOKEN", "forged");
        Assert.Equal(HttpStatusCode.Forbidden, (await app.Client.SendAsync(forged)).StatusCode);
    }

    [Fact]
    public async Task An_anonymous_post_is_a_401_not_a_csrf_message()
    {
        await using var app = DashApp.Create(_idp);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.PostAsync("/auth/logout", null)).StatusCode);
    }

    [Fact]
    public async Task An_oversized_body_is_refused_before_anything_else()
    {
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Limits:MaxBodyBytes"] = "1024");
        await app.SignInAsync();
        var big = new StringContent(new string('x', 5000));
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, (await app.Client.PostAsync("/auth/logout", big)).StatusCode);
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, (await app.Client.PostAsync("/api/session", big)).StatusCode);
    }

    [Fact]
    public async Task A_user_over_the_rate_limit_is_refused_with_429()
    {
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Limits:RequestsPerMinute"] = "6");
        var codes = new List<HttpStatusCode>();
        for (var i = 0; i < 8; i++) codes.Add((await app.Client.GetAsync("/api/session")).StatusCode);   // anonymous: 401 until the budget is spent, then 429
        Assert.Equal(6, codes.Count(c => c == HttpStatusCode.Unauthorized));
        Assert.Equal(2, codes.Count(c => c == HttpStatusCode.TooManyRequests));
    }

    [Fact]
    public async Task The_health_probe_is_not_rate_limited()
    {
        await using var app = DashApp.Create(_idp, s => s["Dashboard:Limits:RequestsPerMinute"] = "2");
        for (var i = 0; i < 8; i++) Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/health")).StatusCode);
    }

    [Fact]
    public async Task Every_response_carries_the_security_headers_and_the_policy_allows_no_inline_script()
    {
        await using var app = DashApp.Create(_idp);
        await app.SignInAsync();
        foreach (var path in new[] { "/health", "/api/session", "/api/environments/prod/destinations", "/nothing-here" })
        {
            var r = await app.Client.GetAsync(path);
            var csp = r.Headers.GetValues("Content-Security-Policy").Single();
            Assert.Contains("frame-ancestors 'none'", csp);
            Assert.Contains("script-src 'self'", csp);
            Assert.DoesNotContain("unsafe-inline", csp);
            Assert.DoesNotContain("unsafe-eval", csp);
            Assert.Equal("nosniff", r.Headers.GetValues("X-Content-Type-Options").Single());
            Assert.Equal("DENY", r.Headers.GetValues("X-Frame-Options").Single());
            Assert.Equal("no-referrer", r.Headers.GetValues("Referrer-Policy").Single());
            Assert.False(r.Headers.Contains("Access-Control-Allow-Origin"));
        }
        Assert.Equal("no-store", (await app.Client.GetAsync("/api/session")).Headers.CacheControl!.ToString());
    }

    [Fact]
    public async Task A_cross_origin_request_gets_no_cors_permission()
    {
        await using var app = DashApp.Create(_idp);
        using var request = new HttpRequestMessage(HttpMethod.Options, "/api/session");
        request.Headers.Add("Origin", "https://evil.example");
        request.Headers.Add("Access-Control-Request-Method", "GET");
        var r = await app.Client.SendAsync(request);
        Assert.False(r.Headers.Contains("Access-Control-Allow-Origin"));
    }
}
