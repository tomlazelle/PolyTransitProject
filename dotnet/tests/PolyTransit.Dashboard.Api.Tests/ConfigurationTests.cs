using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Configuration;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Security;

namespace PolyTransit.Dashboard.Api.Tests;

public sealed class ConfigurationTests
{
    private const string Secret = "super-secret-client-value";

    private static Dictionary<string, string?> Valid() => new()
    {
        ["Dashboard:Auth:Authority"] = "https://login.example.com",
        ["Dashboard:Auth:ClientId"] = "dashboard",
        ["Dashboard:Auth:ClientSecret"] = Secret,
        ["Dashboard:Auth:RoleClaim"] = "groups",
        ["Dashboard:Auth:RoleMap:viewer:0"] = "ops-viewers",
        ["Dashboard:Audit:ConnectionString"] = "Host=h;Database=a;Username=dashboard;Password=audit-db-password",
        ["Dashboard:Audit:RetentionConnectionString"] = "Host=h;Database=a;Username=retention;Password=audit-retention-password",
        ["Dashboard:Audit:RetentionDays"] = "365",
        ["Dashboard:Audit:Keys:k1"] = Convert.ToBase64String(Enumerable.Range(1, 32).Select(i => (byte)i).ToArray()),
        ["Dashboard:Audit:CurrentKeyId"] = "k1",
        ["Dashboard:Environments:0:Name"] = "prod",
        ["Dashboard:Environments:0:Providers:0:Type"] = "rabbitmq",
        ["Dashboard:Environments:0:Providers:0:AmqpUri"] = "amqp://u:amqp-password@host/",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Id"] = "d",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Kind"] = "event",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Queue"] = "a.b._error",
    };

    private static DashboardOptions Parse(Dictionary<string, string?> settings) => DashboardOptions.From(new ConfigurationBuilder().AddInMemoryCollection(settings).Build());

    [Fact]
    public void A_complete_configuration_parses_with_safe_defaults()
    {
        var o = Parse(Valid());
        Assert.Equal(TimeSpan.FromHours(8), o.Auth.SessionLifetime);
        Assert.Equal(TimeSpan.FromMinutes(5), o.Auth.RoleRefreshInterval);
        Assert.Equal(64 * 1024, o.Limits.MaxBodyBytes);
        Assert.Equal(120, o.Limits.RequestsPerMinute);
        Assert.False(o.TrustForwardedHeaders);
        Assert.False(o.Environments[0].Providers[0].AllowReplay);   // read-only unless a replay identity is configured
        Assert.Equal(["openid", "profile"], o.Auth.Scopes);
    }

    [Theory]
    [InlineData("Dashboard:Auth:Authority", "Dashboard:Auth:Authority is required")]
    [InlineData("Dashboard:Auth:ClientId", "Dashboard:Auth:ClientId is required")]
    [InlineData("Dashboard:Auth:ClientSecret", "Dashboard:Auth:ClientSecret is required")]
    [InlineData("Dashboard:Auth:RoleClaim", "Dashboard:Auth:RoleClaim is required")]
    [InlineData("Dashboard:Auth:RoleMap:viewer:0", "Dashboard:Auth:RoleMap is required")]
    [InlineData("Dashboard:Audit:ConnectionString", "Dashboard:Audit:ConnectionString is required")]
    [InlineData("Dashboard:Audit:RetentionConnectionString", "Dashboard:Audit:RetentionConnectionString is required")]
    [InlineData("Dashboard:Audit:RetentionDays", "Dashboard:Audit:RetentionDays is required")]
    [InlineData("Dashboard:Audit:CurrentKeyId", "Dashboard:Audit:CurrentKeyId is required")]
    [InlineData("Dashboard:Audit:Keys:k1", "Dashboard:Audit:Keys is required")]
    [InlineData("Dashboard:Environments:0:Name", "Dashboard:Environments")]
    [InlineData("Dashboard:Environments:0:Providers:0:Type", "Providers:0:Type is required")]
    [InlineData("Dashboard:Environments:0:Providers:0:AmqpUri", "Providers:0:AmqpUri is required")]
    [InlineData("Dashboard:Environments:0:Providers:0:Destinations:0:Id", "Destinations")]
    public void A_missing_setting_fails_startup_and_names_it(string removed, string expected)
    {
        var settings = Valid();
        settings.Remove(removed);
        var ex = Assert.Throws<InvalidOperationException>(() => Parse(settings));
        Assert.Contains(expected, ex.Message);
    }

    [Theory]
    [InlineData("Dashboard:Auth:Authority", "not a url", "Authority must be an absolute")]
    [InlineData("Dashboard:Auth:Authority", "http://login.example.com", "must use https")]
    [InlineData("Dashboard:Auth:RoleMap:superuser:0", "x", "is not a dashboard role")]
    [InlineData("Dashboard:Auth:Scopes:0", "profile", "must include openid")]
    [InlineData("Dashboard:Auth:SessionLifetime", "00:00:10", "SessionLifetime must be")]
    [InlineData("Dashboard:Auth:SessionLifetime", "forever", "SessionLifetime must be")]
    [InlineData("Dashboard:Auth:RoleRefreshInterval", "02:00:00", "RoleRefreshInterval must be")]
    [InlineData("Dashboard:Limits:MaxBodyBytes", "0", "MaxBodyBytes must be")]
    [InlineData("Dashboard:Limits:RequestsPerMinute", "many", "RequestsPerMinute must be")]
    [InlineData("Dashboard:Environments:0:Name", "Prod Environment", "Name must be lower-case")]
    [InlineData("Dashboard:Environments:0:Name", "../prod", "Name must be lower-case")]
    [InlineData("Dashboard:Environments:0:Roles:0", "superuser", "unknown dashboard role")]
    [InlineData("Dashboard:Environments:0:Providers:0:Type", "kafka", "Type must be one of")]
    [InlineData("Dashboard:Environments:0:Providers:0:AllowReplay", "maybe", "AllowReplay must be true or false")]
    [InlineData("Dashboard:Environments:0:Providers:0:Destinations:0:Kind", "queue", "Kind must be event or command")]
    [InlineData("Dashboard:Environments:0:Providers:0:Destinations:0:Source", "everything", "Source must be")]
    [InlineData("Dashboard:TrustForwardedHeaders", "sometimes", "TrustForwardedHeaders must be true or false")]
    [InlineData("Dashboard:Environments:0:Providers:0:Destinations:0:Kind", "7", "Kind must be event or command")]
    [InlineData("Dashboard:Environments:0:Providers:0:Destinations:0:Source", "9", "Source must be")]
    [InlineData("Dashboard:TrustedProxies:0", "not-an-ip", "must be an IP address")]
    public void A_malformed_setting_fails_startup_and_names_it(string key, string value, string expected)
    {
        var settings = Valid();
        settings[key] = value;
        var ex = Assert.Throws<InvalidOperationException>(() => Parse(settings));
        Assert.Contains(expected, ex.Message);
    }

    [Fact]
    public void A_configuration_error_never_shows_a_value()
    {
        var settings = Valid();
        settings["Dashboard:Auth:Authority"] = "http://secret-host.internal";   // invalid: not https
        settings["Dashboard:Auth:SessionLifetime"] = "not-a-time-secret";
        settings["Dashboard:Environments:0:Providers:0:Type"] = "kafka-secret-type";
        settings["Dashboard:Audit:ConnectionString"] = "audit-db-password";
        settings["Dashboard:Audit:RetentionConnectionString"] = "audit-db-password";   // invalid: the same login
        settings["Dashboard:Audit:Keys:k1"] = "not-base64-key-material";
        settings["Dashboard:Audit:RetentionDays"] = "never-days";
        var message = Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message;
        foreach (var value in new[] { Secret, "amqp-password", "secret-host", "not-a-time-secret", "kafka-secret-type", "audit-db-password", "not-base64-key-material", "never-days" })
            Assert.DoesNotContain(value, message);
    }

    [Fact]
    public void Redaction_paths_are_per_environment_and_none_are_set_by_default()
    {
        Assert.Empty(Parse(Valid()).Environments[0].RedactPaths!);   // nothing is assumed to be sensitive
        var settings = Valid();
        settings["Dashboard:Environments:0:RedactPaths:0"] = "$.card.number";
        settings["Dashboard:Environments:0:RedactPaths:1"] = " $.items[*].secret ";
        Assert.Equal(["$.card.number", "$.items[*].secret"], Parse(settings).Environments[0].RedactPaths);
    }

    [Fact]
    public void The_replay_batch_limit_is_per_environment_and_defaults_to_fifty()
    {
        Assert.Equal(50, Parse(Valid()).Environments[0].ReplayBatchLimit);
        var settings = Valid();
        settings["Dashboard:Environments:0:ReplayBatchLimit"] = "5";
        Assert.Equal(5, Parse(settings).Environments[0].ReplayBatchLimit);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("201")]
    [InlineData("-1")]
    [InlineData("many")]
    public void A_replay_batch_limit_outside_one_to_two_hundred_fails_startup_naming_the_setting(string value)
    {
        var settings = Valid();
        settings["Dashboard:Environments:0:ReplayBatchLimit"] = value;
        Assert.Contains("ReplayBatchLimit", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);
    }

    [Fact]
    public void A_redaction_path_that_is_not_valid_fails_startup_naming_the_setting_not_its_value()
    {
        var settings = Valid();
        settings["Dashboard:Environments:0:RedactPaths:0"] = "$..hunter2-secret";
        settings["Dashboard:Environments:0:RedactPaths:1"] = "$";
        var message = Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message;
        Assert.Contains("RedactPaths:0", message);
        Assert.Contains("RedactPaths:1", message);
        Assert.DoesNotContain("hunter2-secret", message);
    }

    [Fact]
    public void The_audit_store_is_configured_with_two_logins_a_retention_period_and_a_current_key()
    {
        var o = Parse(Valid());
        Assert.Equal(365, o.Audit.RetentionDays);
        Assert.Equal(TimeSpan.FromHours(1), o.Audit.RetentionRunInterval);
        Assert.Equal("k1", o.Audit.CurrentKeyId);
        Assert.Equal(32, o.Audit.Keys["k1"].Length);

        // There is no default retention: it is the organisation's choice, so the host does not start without it.
        var settings = Valid();
        settings["Dashboard:Audit:RetentionDays"] = "0";
        Assert.Contains("RetentionDays must be between 1 and 36500", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);
        settings["Dashboard:Audit:RetentionDays"] = "36501";
        Assert.Contains("RetentionDays must be between", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);

        settings = Valid();
        settings["Dashboard:Audit:RetentionConnectionString"] = settings["Dashboard:Audit:ConnectionString"];
        Assert.Contains("must be a different login", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);

        settings = Valid();
        settings["Dashboard:Audit:Keys:k1"] = Convert.ToBase64String(new byte[16]);
        Assert.Contains("Keys:k1 must be 32 bytes", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);

        settings = Valid();
        settings["Dashboard:Audit:CurrentKeyId"] = "k2";
        Assert.Contains("CurrentKeyId must name one of", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);

        settings = Valid();   // an older key stays so old records remain readable
        settings["Dashboard:Audit:Keys:k0"] = Convert.ToBase64String(Enumerable.Repeat((byte)9, 32).ToArray());
        Assert.Equal(2, Parse(settings).Audit.Keys.Count);
    }

    [Fact]
    public void Forwarded_headers_are_trusted_only_from_named_proxies()
    {
        var settings = Valid();
        settings["Dashboard:TrustForwardedHeaders"] = "true";
        Assert.Contains("TrustedProxies is required", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);
        settings["Dashboard:TrustedProxies:0"] = "10.0.0.5";
        var o = Parse(settings);
        Assert.True(o.TrustForwardedHeaders);
        Assert.Equal([System.Net.IPAddress.Parse("10.0.0.5")], o.TrustedProxies);
    }

    [Fact]
    public void An_environment_that_lists_only_roles_that_cannot_read_is_refused_at_startup()
    {
        var settings = Valid();
        settings["Dashboard:Environments:0:Roles:0"] = "contract-publisher";
        Assert.Contains("nobody could see this environment", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);
        settings["Dashboard:Environments:0:Roles:1"] = "replayer";
        Parse(settings);
    }

    [Fact]
    public void Two_environments_cannot_share_a_name_and_every_problem_is_reported_together()
    {
        var settings = Valid();
        settings["Dashboard:Environments:1:Name"] = "prod";
        settings["Dashboard:Environments:1:Providers:0:Type"] = "rabbitmq";
        settings["Dashboard:Environments:1:Providers:0:AmqpUri"] = "amqp://x/";
        settings["Dashboard:Environments:1:Providers:0:Destinations:0:Id"] = "d";
        settings["Dashboard:Environments:1:Providers:0:Destinations:0:Kind"] = "event";
        settings["Dashboard:Environments:1:Providers:0:Destinations:0:Queue"] = "a._error";
        settings.Remove("Dashboard:Auth:ClientId");
        var message = Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message;
        Assert.Contains("is used by another environment", message);
        Assert.Contains("ClientId is required", message);
    }

    [Fact]
    public void A_cloud_provider_needs_exactly_one_way_to_connect()
    {
        var settings = Valid();
        settings["Dashboard:Environments:0:Providers:0:Type"] = "azureservicebus";
        Assert.Contains("exactly one of ConnectionString or FullyQualifiedNamespace", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);
        settings["Dashboard:Environments:0:Providers:0:ConnectionString"] = "Endpoint=sb://x/;SharedAccessKeyName=k;SharedAccessKey=v";
        settings["Dashboard:Environments:0:Providers:0:FullyQualifiedNamespace"] = "x.servicebus.windows.net";
        Assert.Contains("exactly one", Assert.Throws<InvalidOperationException>(() => Parse(settings)).Message);

        var aws = Valid();
        aws["Dashboard:Environments:0:Providers:0:Type"] = "awssnssqs";
        Assert.Contains("Region is required", Assert.Throws<InvalidOperationException>(() => Parse(aws)).Message);
    }

    [Fact]
    public async Task The_host_refuses_to_start_with_a_bad_setting_and_with_a_destination_that_does_not_fit_its_provider()
    {
        await using var idp = await FakeIdp.StartAsync();
        var missing = await Record.ExceptionAsync(async () => { await using var app = DashApp.Create(idp, s => s.Remove("Dashboard:Auth:RoleClaim")); await app.Client.GetAsync("/health"); });
        Assert.Contains("Dashboard:Auth:RoleClaim is required", Flatten(missing));
        Assert.DoesNotContain(FakeIdp.ClientSecret, Flatten(missing));

        var misfit = await Record.ExceptionAsync(async () => { await using var app = DashApp.Create(idp, s => s["Dashboard:Environments:0:Providers:0:Destinations:0:Queue"] = "no-error-suffix"); await app.Client.GetAsync("/health"); });
        Assert.Contains("Dashboard:Environments:prod", Flatten(misfit));
        Assert.Contains("_error", Flatten(misfit));
        Assert.DoesNotContain("amqp-secret-value", Flatten(misfit));
    }

    private static string Flatten(Exception? ex) => ex is null ? "(no exception)" : string.Join(" | ", Chain(ex).Select(e => e.Message));

    private static IEnumerable<Exception> Chain(Exception ex) { for (var e = ex; e is not null; e = e.InnerException!) yield return e; }

    [Fact]
    public void The_identity_providers_values_map_to_roles_only_as_configured()
    {
        var o = Parse(new Dictionary<string, string?>(Valid())
        {
            ["Dashboard:Auth:RoleMap:replayer:0"] = "ops-replayers",
            ["Dashboard:Auth:RoleMap:replayer:1"] = "sre",
        });
        Assert.Equal(["replayer"], o.Auth.RolesFor(["sre"]));
        Assert.Equal(["replayer", "viewer"], o.Auth.RolesFor(["ops-viewers", "ops-replayers"]));
        Assert.Empty(o.Auth.RolesFor(["OPS-VIEWERS", "unrelated"]));   // exact, case-sensitive match
    }
}

public sealed class SessionStoreTests
{
    private sealed class Clock(DateTimeOffset start) : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = start;
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private static AuthenticationTicket Ticket(DateTimeOffset expires) =>
        new(SessionIdentity.Create("u", "n", ["viewer"]), new AuthenticationProperties { ExpiresUtc = expires }, "dashboard-session");

    [Fact]
    public async Task A_session_is_found_by_its_random_key_until_it_expires_or_is_removed()
    {
        var clock = new Clock(DateTimeOffset.Parse("2026-12-30T10:00:00Z"));
        var store = new SessionStore(clock);
        var a = await store.StoreAsync(Ticket(clock.Now.AddHours(8)));
        var b = await store.StoreAsync(Ticket(clock.Now.AddHours(8)));
        Assert.NotEqual(a, b);
        Assert.True(a.Length >= 40);
        Assert.NotNull(await store.RetrieveAsync(a));
        Assert.Null(await store.RetrieveAsync("not-a-key"));

        clock.Now = clock.Now.AddHours(9);
        Assert.Null(await store.RetrieveAsync(a));   // absolute lifetime
        Assert.Equal(1, store.Count);

        await store.RemoveAsync(b);
        Assert.Null(await store.RetrieveAsync(b));
        await store.RenewAsync(b, Ticket(clock.Now.AddHours(1)));
        Assert.Null(await store.RetrieveAsync(b));   // a removed session stays removed
    }

    [Fact]
    public async Task Expired_sessions_are_swept_so_abandoned_ones_do_not_pile_up()
    {
        var clock = new Clock(DateTimeOffset.Parse("2026-12-30T10:00:00Z"));
        var store = new SessionStore(clock);
        for (var i = 0; i < 50; i++) await store.StoreAsync(Ticket(clock.Now.AddMinutes(1)));
        clock.Now = clock.Now.AddHours(1);
        for (var i = 0; i < 100; i++) await store.StoreAsync(Ticket(clock.Now.AddHours(8)));
        Assert.True(store.Count <= 101, $"expired sessions were swept (count {store.Count})");
    }
}
