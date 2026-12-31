using System.Net;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using PolyTransit.Dashboard.Api.Configuration;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>How the dashboard is told where its registry is, and that the registry token only ever goes where configuration says.</summary>
public sealed class RegistryConnectionTests : IAsyncLifetime
{
    private const string Token = "registry-token-secret-value";

    private FakeIdp _idp = null!;
    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private static Dictionary<string, string?> Valid(string? registryUrl = "https://registry.example.com/", params (string Key, string? Value)[] more)
    {
        var s = new Dictionary<string, string?>
        {
            ["Dashboard:Auth:Authority"] = "https://login.example.com", ["Dashboard:Auth:ClientId"] = "dashboard", ["Dashboard:Auth:ClientSecret"] = "secret-client",
            ["Dashboard:Auth:RoleClaim"] = "groups", ["Dashboard:Auth:RoleMap:viewer:0"] = "ops-viewers",
            ["Dashboard:Audit:ConnectionString"] = "Host=h;Database=a;Username=dashboard;Password=audit-db-password",
            ["Dashboard:Audit:RetentionConnectionString"] = "Host=h;Database=a;Username=retention;Password=audit-retention-password",
            ["Dashboard:Audit:RetentionDays"] = "365", ["Dashboard:Audit:Keys:k1"] = Convert.ToBase64String(Enumerable.Range(1, 32).Select(i => (byte)i).ToArray()), ["Dashboard:Audit:CurrentKeyId"] = "k1",
            ["Dashboard:Environments:0:Name"] = "prod", ["Dashboard:Environments:0:Providers:0:Type"] = "rabbitmq", ["Dashboard:Environments:0:Providers:0:AmqpUri"] = "amqp://u:amqp-password@host/",
            ["Dashboard:Environments:0:Providers:0:Destinations:0:Id"] = "d", ["Dashboard:Environments:0:Providers:0:Destinations:0:Kind"] = "event", ["Dashboard:Environments:0:Providers:0:Destinations:0:Queue"] = "a.b._error",
        };
        if (registryUrl is not null) s["Dashboard:Environments:0:Registry:BaseUrl"] = registryUrl;
        s["Dashboard:Environments:0:Registry:Token"] = Token;
        foreach (var (k, v) in more) s[k] = v;
        return s;
    }

    private static DashboardOptions Parse(Dictionary<string, string?> settings) => DashboardOptions.From(new ConfigurationBuilder().AddInMemoryCollection(settings).Build());

    [Fact]
    public void A_registry_is_optional_and_when_given_keeps_its_address_with_a_trailing_slash_and_a_default_timeout()
    {
        var none = Valid(registryUrl: null);
        none.Remove("Dashboard:Environments:0:Registry:Token");
        Assert.Null(Parse(none).Environments[0].Registry);
        var registry = Parse(Valid("https://registry.example.com/api")).Environments[0].Registry!;
        Assert.Equal("https://registry.example.com/api/", registry.BaseUrl.AbsoluteUri);   // so that "contracts" is appended below it, never replacing its last segment
        Assert.Equal(Token, registry.Token);
        Assert.Equal(TimeSpan.FromSeconds(15), registry.Timeout);
    }

    [Theory]
    [InlineData("http://registry.example.com/", "must use https")]                       // the token would travel in clear text
    [InlineData("https://user:pw@registry.example.com/", "must not contain credentials")]
    [InlineData("https://registry.example.com/?x=1", "must not contain credentials, a query or a fragment")]
    [InlineData("https://registry.example.com/#x", "must not contain credentials, a query or a fragment")]
    [InlineData("ftp://registry.example.com/", "absolute http(s) URL")]
    [InlineData("registry", "absolute http(s) URL")]
    public void A_registry_address_that_would_expose_the_token_or_is_not_an_address_fails_startup_without_showing_the_token(string url, string message)
    {
        var failure = Assert.Throws<InvalidOperationException>(() => Parse(Valid(url)));
        Assert.Contains("Dashboard:Environments:0:Registry:BaseUrl", failure.Message);
        Assert.Contains(message, failure.Message);
        Assert.DoesNotContain(Token, failure.Message);
        Assert.DoesNotContain("pw@", failure.Message);
    }

    [Fact]
    public void Plain_http_is_allowed_only_when_the_setting_says_it_is_for_local_development()
    {
        Assert.NotNull(Parse(Valid("http://localhost:5100/", ("Dashboard:Environments:0:Registry:AllowInsecureHttp", "true"))).Environments[0].Registry);
    }

    [Fact]
    public void A_registry_section_without_an_address_fails_startup()
    {
        var settings = Valid(registryUrl: null);
        Assert.Contains("Registry:BaseUrl is required", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);   // only the token is set
    }

    [Theory]
    [InlineData("00:00:00")]
    [InlineData("00:10:00")]
    [InlineData("soon")]
    public void A_timeout_outside_its_range_fails_startup(string timeout)
    {
        Assert.Contains("Registry:Timeout", Assert.Throws<InvalidOperationException>(() => Parse(Valid("https://registry.example.com/", ("Dashboard:Environments:0:Registry:Timeout", timeout)))).Message);
    }

    [Fact]
    public async Task A_redirect_from_the_registry_is_never_followed_so_the_token_stays_where_configuration_put_it()
    {
        var elsewhereHits = 0;
        string? elsewhereAuthorization = null;
        await using var elsewhere = await Listen(app => app.MapGet("/{**path}", (HttpContext c) => { Interlocked.Increment(ref elsewhereHits); elsewhereAuthorization = c.Request.Headers.Authorization; return Results.Ok(Array.Empty<object>()); }));
        await using var registry = await Listen(app => app.MapGet("/{**path}", () => Results.Redirect(elsewhere.Url + "contracts")));

        // The real HTTP handler this time (no in-process stand-in): the protection under test is how that handler is configured.
        _idp.Groups = ["ops-viewers"];
        await using var dashboard = DashApp.Create(_idp, s =>
        {
            s["Dashboard:Environments:0:Registry:BaseUrl"] = registry.Url;
            s["Dashboard:Environments:0:Registry:AllowInsecureHttp"] = "true";
            s["Dashboard:Environments:0:Registry:Token"] = Token;
        });
        await dashboard.SignInAsync();
        var response = await dashboard.Client.GetAsync("/api/environments/prod/contracts");
        Assert.Equal(HttpStatusCode.BadGateway, response.StatusCode);
        Assert.Equal(0, elsewhereHits);
        Assert.Null(elsewhereAuthorization);
    }

    private sealed class Listener(WebApplication app, string url) : IAsyncDisposable
    {
        public string Url { get; } = url;
        public async ValueTask DisposeAsync() { await app.StopAsync(); await app.DisposeAsync(); }
    }

    private static async Task<Listener> Listen(Action<WebApplication> map)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        var app = builder.Build();
        map(app);
        await app.StartAsync();
        return new Listener(app, app.Urls.First().TrimEnd('/') + "/");
    }
}
