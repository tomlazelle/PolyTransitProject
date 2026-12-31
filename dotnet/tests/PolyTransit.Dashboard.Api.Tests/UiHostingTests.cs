using System.Net;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>The built React app (US-010) is served by the host from the same origin, under the same protections as the API.</summary>
public sealed class UiHostingTests : IAsyncLifetime
{
    private FakeIdp _idp = null!;
    private string _webRoot = null!;

    public async Task InitializeAsync()
    {
        _idp = await FakeIdp.StartAsync();
        _webRoot = Directory.CreateTempSubdirectory("dashboard-web-").FullName;
        Directory.CreateDirectory(Path.Combine(_webRoot, "assets"));
        File.WriteAllText(Path.Combine(_webRoot, "index.html"), "<!doctype html><html><body><div id=\"root\"></div><script type=\"module\" src=\"/assets/app.js\"></script></body></html>");
        File.WriteAllText(Path.Combine(_webRoot, "assets", "app.js"), "console.log('app');");
    }

    public async Task DisposeAsync()
    {
        await _idp.DisposeAsync();
        Directory.Delete(_webRoot, recursive: true);
    }

    [Fact]
    public async Task The_page_and_its_assets_are_served_to_a_signed_out_visitor_with_the_security_headers()
    {
        await using var app = DashApp.Create(_idp, webRoot: _webRoot);
        foreach (var path in new[] { "/", "/index.html", "/e/prod/overview", "/e/prod/failed", "/assets/app.js" })
        {
            var response = await app.Client.GetAsync(path);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Contains("script-src 'self'", response.Headers.GetValues("Content-Security-Policy").Single());
            Assert.Equal("nosniff", response.Headers.GetValues("X-Content-Type-Options").Single());
        }
        // Each is the right file, not the page: a script that came back as HTML would leave the screen blank.
        foreach (var path in new[] { "/", "/index.html", "/e/prod/overview", "/e/prod/failed" })
        {
            var page = await app.Client.GetAsync(path);
            Assert.Equal("text/html", page.Content.Headers.ContentType!.MediaType);
            Assert.Contains("id=\"root\"", await page.Content.ReadAsStringAsync());
        }
        var script = await app.Client.GetAsync("/assets/app.js");
        Assert.Equal("text/javascript", script.Content.Headers.ContentType!.MediaType);
        Assert.Equal("console.log('app');", await script.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task A_contract_page_can_be_reloaded_or_bookmarked_although_contract_names_and_versions_contain_dots()
    {
        await using var app = DashApp.Create(_idp, webRoot: _webRoot);
        foreach (var path in new[] { "/e/prod/contracts/orders.order-submitted/1.9", "/e/prod/contracts/orders.order-submitted/1.10", "/e/prod/contracts/publish" })
        {
            var page = await app.Client.GetAsync(path);
            Assert.Equal(HttpStatusCode.OK, page.StatusCode);
            Assert.Equal("text/html", page.Content.Headers.ContentType!.MediaType);
            Assert.Contains("id=\"root\"", await page.Content.ReadAsStringAsync());
        }
        // The relaxation is for the app's own routes only: a file outside them is still a file.
        Assert.NotEqual(HttpStatusCode.OK, (await app.Client.GetAsync("/assets/missing.js")).StatusCode);
        Assert.NotEqual(HttpStatusCode.OK, (await app.Client.GetAsync("/other.v1/page")).StatusCode);
    }

    [Fact]
    public async Task A_missing_script_or_style_is_refused_and_never_answered_with_the_page()
    {
        await using var app = DashApp.Create(_idp, webRoot: _webRoot);
        foreach (var path in new[] { "/assets/missing.js", "/assets/missing.css", "/favicon.ico" })
        {
            var response = await app.Client.GetAsync(path);
            Assert.NotEqual(HttpStatusCode.OK, response.StatusCode);   // refused (the deny-by-default policy) or not found: never the page
            Assert.DoesNotContain("id=\"root\"", await response.Content.ReadAsStringAsync());
        }
    }

    [Fact]
    public async Task Pages_do_not_open_the_api_up_and_an_unknown_api_path_is_never_answered_with_the_page()
    {
        await using var app = DashApp.Create(_idp, webRoot: _webRoot);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/session")).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/environments/prod/overview")).StatusCode);
        var unknown = await app.Client.GetAsync("/api/nothing-here");
        Assert.NotEqual(HttpStatusCode.OK, unknown.StatusCode);
        Assert.DoesNotContain("id=\"root\"", await unknown.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task The_page_is_checked_on_every_load_and_the_hashed_assets_are_cached_for_good()
    {
        await using var app = DashApp.Create(_idp, webRoot: _webRoot);
        foreach (var path in new[] { "/", "/index.html", "/e/prod/overview" })
            Assert.Equal("no-cache", (await app.Client.GetAsync(path)).Headers.CacheControl!.ToString());
        Assert.Equal("public, max-age=31536000, immutable", (await app.Client.GetAsync("/assets/app.js")).Headers.CacheControl!.ToString());
    }

    [Fact]
    public async Task The_api_and_auth_roots_and_other_methods_are_never_answered_with_the_page()
    {
        await using var app = DashApp.Create(_idp, webRoot: _webRoot);
        foreach (var path in new[] { "/api", "/auth", "/api/", "/auth/nothing" })
        {
            var response = await app.Client.GetAsync(path);
            Assert.DoesNotContain("id=\"root\"", await response.Content.ReadAsStringAsync());
        }
        var post = await app.Client.PostAsync("/e/prod/overview", new StringContent(""));
        Assert.DoesNotContain("id=\"root\"", await post.Content.ReadAsStringAsync());
        Assert.NotEqual(HttpStatusCode.OK, post.StatusCode);
    }
}
