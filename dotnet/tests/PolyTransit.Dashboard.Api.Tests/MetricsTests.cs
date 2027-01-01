using System.Net;
using System.Net.Http.Json;
using System.Security.Authentication;
using System.Text;
using System.Text.Json;
using Azure.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Dashboard.Api.Configuration;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Api.Metrics;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Tests;

/// <summary>US-015: optional queue metrics. Sources are scripted; the real sources are tested below against the wire shapes their services document.</summary>
public sealed class MetricsTests : IAsyncLifetime
{
    private FakeIdp _idp = null!;

    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private sealed class FakeSource(string name, string type, TimeSpan limit, Func<IReadOnlyList<MetricTarget>, CancellationToken, Task<IReadOnlyList<QueueMetric>>> read, string provider = "rabbitmq") : IMetricSource
    {
        public string Name => name;
        public string Type => type;
        public TimeSpan FreshnessLimit => limit;
        public string Provider => provider;
        public int Reads;
        public IReadOnlyList<MetricTarget>? LastTargets;

        public Task<IReadOnlyList<QueueMetric>> ReadAsync(IReadOnlyList<MetricTarget> targets, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Reads);
            LastTargets = targets;
            return read(targets, cancellationToken);
        }
    }

    private sealed class FakeFactory(Func<DashboardMetricSourceConfig, IMetricSource> make) : IMetricSourceFactory
    {
        public IMetricSource Create(DashboardMetricSourceConfig config) => make(config);
    }

    private static void Source(Dictionary<string, string?> s, int index, string name, string type = "rabbitmqmanagement", string? timeout = null, string? freshness = null)
    {
        var p = $"Dashboard:Environments:0:Metrics:{index}:";
        s[p + "Name"] = name;
        s[p + "Type"] = type;
        s[p + "BaseUrl"] = "https://rabbit.test:15671/";
        s[p + "Username"] = "metrics-user";
        s[p + "Password"] = "metrics-password-secret";
        if (timeout is not null) s[p + "Timeout"] = timeout;
        if (freshness is not null) s[p + "FreshnessLimit"] = freshness;
    }

    private DashApp App(Func<DashboardMetricSourceConfig, IMetricSource>? make, Action<Dictionary<string, string?>>? tune = null) =>
        DashApp.Create(_idp, tune, configureServices: services =>
        {
            services.RemoveAll<IFailedMessageProviderFactory>();
            services.AddSingleton<IFailedMessageProviderFactory>(new ScriptedProviderFactory((env, _) => new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()).Add("orders-error", FailureSource.ConsumerParking, 7)));
            if (make is not null) { services.RemoveAll<IMetricSourceFactory>(); services.AddSingleton<IMetricSourceFactory>(new FakeFactory(make)); }
        });

    private static QueueMetric Metric(DateTimeOffset at, long depth = 3, long? inFlight = 1, double? rate = 0.5) => new("rabbitmq", "orders-error", "native-orders-error", depth, inFlight, rate, at);

    private static async Task<JsonElement> GetAsync(DashApp app, string environment = "prod", string query = "")
    {
        var response = await app.Client.GetAsync($"/api/environments/{environment}/metrics{query}");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return await response.Content.ReadFromJsonAsync<JsonElement>();
    }

    // ---- AC 2: nothing configured ---------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task With_no_source_configured_the_answer_has_no_sources_and_the_failed_message_counts_still_work()
    {
        await using var app = App(null);
        await app.SignInAsync();
        var metrics = await GetAsync(app);
        Assert.Empty(metrics.GetProperty("sources").EnumerateArray());
        var overview = await app.Client.GetAsync("/api/environments/prod/overview");
        Assert.Equal(HttpStatusCode.OK, overview.StatusCode);   // nothing depends on a metric source
    }

    // ---- AC 1, 4, 7: source, as-of time and freshness; stale; never merged with counts ---------------------------------------------------------

    [Fact]
    public async Task A_metric_carries_its_source_its_time_and_the_freshness_limit_and_is_marked_stale_when_older()
    {
        var fresh = DateTimeOffset.UtcNow.AddSeconds(-5);
        var old = DateTimeOffset.UtcNow.AddMinutes(-20);
        await using var app = App(c => new FakeSource(c.Name, c.Type, c.FreshnessLimit, (_, _) => Task.FromResult<IReadOnlyList<QueueMetric>>([Metric(c.Name == "live" ? fresh : old)])), s => { Source(s, 0, "live"); Source(s, 1, "lagging", freshness: "00:05:00"); });
        await app.SignInAsync();
        var metrics = await GetAsync(app);
        var live = metrics.GetProperty("sources").EnumerateArray().Single(x => x.GetProperty("name").GetString() == "live");
        Assert.Equal("ok", live.GetProperty("status").GetString());
        Assert.Equal("rabbitmqmanagement", live.GetProperty("type").GetString());
        Assert.Equal(60, live.GetProperty("freshnessLimitSeconds").GetInt32());   // the default for the RabbitMQ management API
        var one = live.GetProperty("metrics")[0];
        Assert.False(one.GetProperty("stale").GetBoolean());
        Assert.Equal(3, one.GetProperty("depth").GetInt64());
        Assert.True(DateTimeOffset.TryParse(one.GetProperty("asOf").GetString(), out _));
        var lagging = metrics.GetProperty("sources").EnumerateArray().Single(x => x.GetProperty("name").GetString() == "lagging");
        Assert.Equal(300, lagging.GetProperty("freshnessLimitSeconds").GetInt32());
        Assert.True(lagging.GetProperty("metrics")[0].GetProperty("stale").GetBoolean());
    }

    [Fact]
    public async Task A_metric_is_never_combined_with_a_failed_message_count()
    {
        await using var app = App(c => new FakeSource(c.Name, c.Type, c.FreshnessLimit, (_, _) => Task.FromResult<IReadOnlyList<QueueMetric>>([Metric(DateTimeOffset.UtcNow)])), s => Source(s, 0, "live"));
        await app.SignInAsync();
        var metrics = (await GetAsync(app)).ToString();
        Assert.DoesNotContain("failed", metrics, StringComparison.OrdinalIgnoreCase);   // the count lives in the Overview, the metric in its own answer
        var overview = await (await app.Client.GetAsync("/api/environments/prod/overview")).Content.ReadAsStringAsync();
        Assert.DoesNotContain("depth", overview, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task A_source_is_only_asked_about_the_destinations_of_its_own_provider()
    {
        FakeSource? rabbit = null, azure = null;
        await using var app = App(c => c.Name == "r"
            ? rabbit = new FakeSource(c.Name, c.Type, c.FreshnessLimit, (_, _) => Task.FromResult<IReadOnlyList<QueueMetric>>([]))
            : azure = new FakeSource(c.Name, c.Type, c.FreshnessLimit, (_, _) => Task.FromResult<IReadOnlyList<QueueMetric>>([]), provider: "azure-service-bus"), s => { Source(s, 0, "r"); Source(s, 1, "a"); });
        await app.SignInAsync();
        await GetAsync(app);
        Assert.Equal(["orders-error"], rabbit!.LastTargets!.Select(t => t.DestinationId));
        Assert.Empty(azure!.LastTargets!);
    }

    // ---- AC 3: a failing or slow source ---------------------------------------------------------------------------------------------------

    [Fact]
    public async Task A_source_that_fails_is_unavailable_with_fixed_wording_and_the_others_and_the_page_are_unaffected()
    {
        await using var app = App(c => c.Name == "bad"
            ? new FakeSource(c.Name, c.Type, c.FreshnessLimit, (_, _) => throw new MetricSourceException(MetricFailureKind.Unauthorized, new InvalidOperationException("token eyJsecret for https://internal.example/x")))
            : new FakeSource(c.Name, c.Type, c.FreshnessLimit, (_, _) => Task.FromResult<IReadOnlyList<QueueMetric>>([Metric(DateTimeOffset.UtcNow)])), s => { Source(s, 0, "bad"); Source(s, 1, "good"); });
        await app.SignInAsync();
        var response = await app.Client.GetAsync("/api/environments/prod/metrics");
        var text = await response.Content.ReadAsStringAsync();
        var metrics = JsonDocument.Parse(text).RootElement;
        var bad = metrics.GetProperty("sources").EnumerateArray().Single(x => x.GetProperty("name").GetString() == "bad");
        Assert.Equal("unavailable", bad.GetProperty("status").GetString());
        Assert.Equal("unauthorized", bad.GetProperty("error").GetProperty("kind").GetString());
        Assert.DoesNotContain("eyJsecret", text);
        Assert.DoesNotContain("internal.example", text);
        Assert.Equal("ok", metrics.GetProperty("sources").EnumerateArray().Single(x => x.GetProperty("name").GetString() == "good").GetProperty("status").GetString());
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/environments/prod/overview")).StatusCode);
    }

    [Fact]
    public async Task A_source_that_does_not_answer_in_time_is_unavailable_and_does_not_hold_up_the_answer()
    {
        await using var app = App(c => new FakeSource(c.Name, c.Type, c.FreshnessLimit, async (_, _) => { await Task.Delay(TimeSpan.FromMinutes(5)); return []; }), s => Source(s, 0, "slow", timeout: "00:00:01"));
        await app.SignInAsync();
        var started = DateTimeOffset.UtcNow;
        var metrics = await GetAsync(app);
        Assert.True(DateTimeOffset.UtcNow - started < TimeSpan.FromSeconds(8));
        var slow = metrics.GetProperty("sources")[0];
        Assert.Equal("unavailable", slow.GetProperty("status").GetString());
        Assert.Equal("timeout", slow.GetProperty("error").GetProperty("kind").GetString());
    }

    [Fact]
    public async Task The_answer_is_shared_so_many_readers_make_one_call_to_the_source()
    {
        FakeSource? source = null;
        await using var app = App(c => source = new FakeSource(c.Name, c.Type, c.FreshnessLimit, (_, _) => Task.FromResult<IReadOnlyList<QueueMetric>>([Metric(DateTimeOffset.UtcNow)])), s => Source(s, 0, "live"));
        await app.SignInAsync();
        await GetAsync(app);
        await GetAsync(app);
        await GetAsync(app);
        Assert.Equal(1, source!.Reads);
    }

    // ---- who may see them ------------------------------------------------------------------------------------------------------------------

    [Fact]
    public async Task Metrics_need_a_signed_in_reader_and_an_environment_the_reader_may_see()
    {
        await using var app = App(c => new FakeSource(c.Name, c.Type, c.FreshnessLimit, (_, _) => Task.FromResult<IReadOnlyList<QueueMetric>>([])), s => Source(s, 0, "live"));
        Assert.Equal(HttpStatusCode.Unauthorized, (await app.Client.GetAsync("/api/environments/prod/metrics")).StatusCode);
        await app.SignInAsync();
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync("/api/environments/staging/metrics")).StatusCode);   // staging is for replayers
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync("/api/environments/nope/metrics")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await app.Client.GetAsync("/api/environments/PROD%2F..%2Fx/metrics")).StatusCode);
    }

    [Fact]
    public async Task No_secret_of_a_source_is_in_any_response()
    {
        await using var app = App(c => new FakeSource(c.Name, c.Type, c.FreshnessLimit, (_, _) => Task.FromResult<IReadOnlyList<QueueMetric>>([Metric(DateTimeOffset.UtcNow)])), s => Source(s, 0, "live"));
        await app.SignInAsync();
        var text = (await GetAsync(app)).ToString();
        Assert.DoesNotContain("metrics-password-secret", text);
        Assert.DoesNotContain("metrics-user", text);
        Assert.DoesNotContain("rabbit.test", text);
        var session = (await app.SessionAsync()).ToString();
        Assert.DoesNotContain("metrics-password-secret", session);
    }

    // ---- configuration ---------------------------------------------------------------------------------------------------------------------

    private static Dictionary<string, string?> Valid() => new()
    {
        ["Dashboard:Auth:Authority"] = "https://login.example.com", ["Dashboard:Auth:ClientId"] = "dashboard", ["Dashboard:Auth:ClientSecret"] = "s", ["Dashboard:Auth:RoleClaim"] = "groups",
        ["Dashboard:Auth:RoleMap:viewer:0"] = "ops-viewers",
        ["Dashboard:Audit:ConnectionString"] = "Host=h;Database=a;Username=d;Password=p1", ["Dashboard:Audit:RetentionConnectionString"] = "Host=h;Database=a;Username=r;Password=p2",
        ["Dashboard:Audit:RetentionDays"] = "365", ["Dashboard:Audit:Keys:k1"] = Convert.ToBase64String(Enumerable.Range(1, 32).Select(i => (byte)i).ToArray()), ["Dashboard:Audit:CurrentKeyId"] = "k1",
        ["Dashboard:Environments:0:Name"] = "prod",
        ["Dashboard:Environments:0:Providers:0:Type"] = "rabbitmq", ["Dashboard:Environments:0:Providers:0:AmqpUri"] = "amqp://u:p@host/",
        ["Dashboard:Environments:0:Providers:0:Destinations:0:Id"] = "d", ["Dashboard:Environments:0:Providers:0:Destinations:0:Kind"] = "event", ["Dashboard:Environments:0:Providers:0:Destinations:0:Queue"] = "a.b._error",
    };

    private static DashboardOptions Parse(Dictionary<string, string?> s) => DashboardOptions.From(new ConfigurationBuilder().AddInMemoryCollection(s).Build());

    [Fact]
    public void A_metric_source_is_optional_and_has_documented_defaults()
    {
        Assert.Empty(Parse(Valid()).Environments[0].Metrics!);
        var s = Valid();
        Source(s, 0, "rabbit");
        var a = "Dashboard:Environments:0:Metrics:1:";
        s[a + "Name"] = "azure"; s[a + "Type"] = "azuremonitor"; s[a + "ResourceId"] = "/subscriptions/s1/resourceGroups/rg/providers/Microsoft.ServiceBus/namespaces/ns";
        var c = "Dashboard:Environments:0:Metrics:2:";
        s[c + "Name"] = "aws"; s[c + "Type"] = "cloudwatch"; s[c + "Region"] = "eu-west-1";
        var m = Parse(s).Environments[0].Metrics!;
        Assert.Equal([TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(5)], m.Select(x => x.FreshnessLimit));
        Assert.Equal("https://management.azure.com/", m[1].BaseUrl!.AbsoluteUri);
    }

    [Theory]
    [InlineData("Type", "graphite", "Type must be one of")]
    [InlineData("BaseUrl", "http://rabbit.test:15672/", "must use https")]
    [InlineData("BaseUrl", "https://user:pw@rabbit.test/", "must not contain credentials")]
    [InlineData("FreshnessLimit", "00:00:01", "FreshnessLimit must be")]
    [InlineData("Timeout", "01:00:00", "Timeout must be")]
    public void A_bad_metric_setting_fails_startup_naming_the_setting_but_never_a_secret(string key, string value, string expected)
    {
        var s = Valid();
        Source(s, 0, "rabbit");
        s[$"Dashboard:Environments:0:Metrics:0:{key}"] = value;
        var ex = Assert.Throws<InvalidOperationException>(() => Parse(s));
        Assert.Contains(expected, ex.Message);
        Assert.DoesNotContain("metrics-password-secret", ex.Message);
    }

    [Fact]
    public void A_source_needs_its_own_identity_settings_and_a_unique_name()
    {
        var s = Valid();
        Source(s, 0, "same");
        Source(s, 1, "same");
        s.Remove("Dashboard:Environments:0:Metrics:1:Password");
        var ex = Assert.Throws<InvalidOperationException>(() => Parse(s));
        Assert.Contains("Metrics:1:Name is used by another", ex.Message);
        Assert.Contains("Metrics:1:Password is required", ex.Message);
        var azure = Valid();
        azure["Dashboard:Environments:0:Metrics:0:Name"] = "a"; azure["Dashboard:Environments:0:Metrics:0:Type"] = "azuremonitor"; azure["Dashboard:Environments:0:Metrics:0:ResourceId"] = "/subscriptions/x";
        Assert.Contains("Service Bus namespace", Assert.Throws<InvalidOperationException>(() => Parse(azure)).Message);
    }

    [Fact]
    public void The_password_is_never_printed_by_the_configuration_record()
    {
        var s = Valid();
        Source(s, 0, "rabbit");
        Assert.DoesNotContain("metrics-password-secret", Parse(s).Environments[0].Metrics![0].ToString());
    }

    // ---- the real sources, against the documented wire shapes ----------------------------------------------------------------------------------

    private sealed class Handler(Func<HttpRequestMessage, HttpResponseMessage> answer) : HttpMessageHandler
    {
        public List<HttpRequestMessage> Seen { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Seen.Add(request);
            return Task.FromResult(answer(request));
        }
    }

    private static HttpResponseMessage Json(string body, HttpStatusCode status = HttpStatusCode.OK) => new(status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };

    private static DashboardMetricSourceConfig Config(string type, TimeSpan? freshness = null) => new("src", type, freshness ?? TimeSpan.FromMinutes(1), TimeSpan.FromSeconds(5), new Uri("https://rabbit.test:15671/"), "metrics-user", "pw", "/",
        "/subscriptions/s1/resourceGroups/rg/providers/Microsoft.ServiceBus/namespaces/ns", "eu-west-1");

    private static readonly MetricTarget Target = new("rabbitmq", "orders-error", "billing.OrderPlaced._error");

    [Fact]
    public async Task RabbitMq_depth_in_flight_and_rate_come_from_the_management_api_with_a_read_only_request()
    {
        var handler = new Handler(_ => Json("{\"messages_ready\":12,\"messages_unacknowledged\":2,\"message_stats\":{\"publish_details\":{\"rate\":1.5}}}"));
        using var source = new RabbitMqManagementSource(Config("rabbitmqmanagement"), TimeProvider.System, handler);
        var metrics = await source.ReadAsync([Target], CancellationToken.None);
        var m = Assert.Single(metrics);
        Assert.Equal((12L, 2L, 1.5), (m.Depth, m.InFlight, m.RatePerSecond));
        var request = Assert.Single(handler.Seen);
        Assert.Equal(HttpMethod.Get, request.Method);
        Assert.EndsWith("/api/queues/%2F/billing.OrderPlaced._error", request.RequestUri!.AbsoluteUri);   // the default vhost, escaped
        Assert.Equal("Basic " + Convert.ToBase64String(Encoding.UTF8.GetBytes("metrics-user:pw")), request.Headers.Authorization!.ToString());
    }

    [Fact]
    public async Task RabbitMq_a_missing_queue_has_no_figure_and_a_field_it_does_not_give_is_null_not_zero()
    {
        var handler = new Handler(r => r.RequestUri!.AbsolutePath.Contains("missing") ? new HttpResponseMessage(HttpStatusCode.NotFound) : Json("{\"messages_ready\":0}"));
        using var source = new RabbitMqManagementSource(Config("rabbitmqmanagement"), TimeProvider.System, handler);
        var metrics = await source.ReadAsync([Target with { Entity = "missing" }, Target], CancellationToken.None);
        var m = Assert.Single(metrics);
        Assert.Equal(0, m.Depth);
        Assert.Null(m.InFlight);
        Assert.Null(m.RatePerSecond);
    }

    [Theory]
    [InlineData(HttpStatusCode.Unauthorized, MetricFailureKind.Unauthorized)]
    [InlineData(HttpStatusCode.Forbidden, MetricFailureKind.Unauthorized)]
    [InlineData(HttpStatusCode.InternalServerError, MetricFailureKind.Unexpected)]
    public async Task RabbitMq_refusals_and_errors_have_fixed_kinds(HttpStatusCode status, MetricFailureKind expected)
    {
        using var source = new RabbitMqManagementSource(Config("rabbitmqmanagement"), TimeProvider.System, new Handler(_ => new HttpResponseMessage(status)));
        var ex = await Assert.ThrowsAsync<MetricSourceException>(() => source.ReadAsync([Target], CancellationToken.None));
        Assert.Equal(expected, ex.Kind);
    }

    [Fact]
    public async Task RabbitMq_an_untrusted_certificate_is_reported_as_such_and_never_skipped()
    {
        using var source = new RabbitMqManagementSource(Config("rabbitmqmanagement"), TimeProvider.System, new ThrowingHandler(new HttpRequestException("ssl", new AuthenticationException("The remote certificate is invalid"))));
        var ex = await Assert.ThrowsAsync<MetricSourceException>(() => source.ReadAsync([Target], CancellationToken.None));
        Assert.Equal(MetricFailureKind.CertificateNotTrusted, ex.Kind);
        using var plain = new RabbitMqManagementSource(Config("rabbitmqmanagement"), TimeProvider.System, new ThrowingHandler(new HttpRequestException("connection refused")));
        Assert.Equal(MetricFailureKind.Unreachable, (await Assert.ThrowsAsync<MetricSourceException>(() => plain.ReadAsync([Target], CancellationToken.None))).Kind);
    }

    private sealed class ThrowingHandler(Exception ex) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) => throw ex;
    }

    [Fact]
    public async Task RabbitMq_a_non_json_or_oversized_answer_is_unexpected()
    {
        using var source = new RabbitMqManagementSource(Config("rabbitmqmanagement"), TimeProvider.System, new Handler(_ => Json("<html>")));
        Assert.Equal(MetricFailureKind.Unexpected, (await Assert.ThrowsAsync<MetricSourceException>(() => source.ReadAsync([Target], CancellationToken.None))).Kind);
        using var big = new RabbitMqManagementSource(Config("rabbitmqmanagement"), TimeProvider.System, new Handler(_ => Json("{\"x\":\"" + new string('a', 2 * 1024 * 1024) + "\"}")));
        Assert.Equal(MetricFailureKind.Unexpected, (await Assert.ThrowsAsync<MetricSourceException>(() => big.ReadAsync([Target], CancellationToken.None))).Kind);
    }

    private sealed class FakeCredential(Exception? fail = null) : TokenCredential
    {
        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken) => fail is null ? new AccessToken("arm-token", DateTimeOffset.UtcNow.AddHours(1)) : throw fail;
        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken) => ValueTask.FromResult(GetToken(requestContext, cancellationToken));
    }

    private static DashboardMetricSourceConfig AzureConfig() => new("az", "azuremonitor", TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(5), new Uri("https://management.azure.com/"), ResourceId: "/subscriptions/s1/resourceGroups/rg/providers/Microsoft.ServiceBus/namespaces/ns");

    [Theory]
    [InlineData("orders.order-submitted/Subscriptions/billing/$deadletterqueue", "orders.order-submitted|billing")]   // topic and subscription: two topics can share a subscription name
    [InlineData("billing/ship.order._command/$deadletterqueue", "billing/ship.order._command")]
    [InlineData("plain-queue/$deadletterqueue", "plain-queue")]
    [InlineData("orders/Subscriptions/billing/$Transfer/$deadletterqueue", null)]
    [InlineData("orders/Subscriptions/billing", null)]
    [InlineData("a/Subscriptions/x'; drop/$deadletterqueue", null)]
    public void Azure_entity_names_follow_the_dead_letter_address_and_refuse_anything_odd(string address, string? expected) =>
        Assert.Equal(expected, AzureMonitorSource.EntityNameOf(address));

    [Fact]
    public async Task Azure_the_latest_data_point_with_a_value_is_the_figure_with_its_own_time_and_the_request_reads_metrics_only()
    {
        var newest = DateTimeOffset.UtcNow.AddMinutes(-2);
        var body = JsonSerializer.Serialize(new { value = new[] { new { name = new { value = "DeadletteredMessages" }, timeseries = new[] { new { data = new object[] {
            new { timeStamp = newest.AddMinutes(-2).ToString("o"), average = 1.0 }, new { timeStamp = newest.ToString("o"), average = 4.0 }, new { timeStamp = newest.AddMinutes(1).ToString("o") } } } } } } });
        var handler = new Handler(_ => Json(body));
        using var source = new AzureMonitorSource(AzureConfig(), new FakeCredential(), TimeProvider.System, handler);
        var metrics = await source.ReadAsync([new MetricTarget("azure-service-bus", "d", "orders/Subscriptions/billing/$deadletterqueue")], CancellationToken.None);
        var m = Assert.Single(metrics);
        Assert.Equal(4, m.Depth);
        Assert.Null(m.InFlight);
        Assert.Equal(newest.ToUnixTimeSeconds(), m.AsOf.ToUnixTimeSeconds());   // the time of the point, not of the request
        var request = Assert.Single(handler.Seen);
        Assert.Equal(HttpMethod.Get, request.Method);
        Assert.Equal("Bearer arm-token", request.Headers.Authorization!.ToString());
        var url = Uri.UnescapeDataString(request.RequestUri!.ToString());
        Assert.Contains("/providers/microsoft.insights/metrics", url);
        Assert.Contains("metricnames=DeadletteredMessages", url);
        Assert.Contains("EntityName eq 'orders|billing'", url);
    }

    [Fact]
    public async Task Azure_a_window_with_no_value_gives_no_figure_and_a_transfer_queue_is_not_asked_about()
    {
        var handler = new Handler(_ => Json("{\"value\":[{\"timeseries\":[{\"data\":[{\"timeStamp\":\"2026-12-31T10:00:00Z\"}]}]}]}"));
        using var source = new AzureMonitorSource(AzureConfig(), new FakeCredential(), TimeProvider.System, handler);
        Assert.Empty(await source.ReadAsync([new MetricTarget("azure-service-bus", "d", "orders/Subscriptions/billing/$deadletterqueue"), new MetricTarget("azure-service-bus", "t", "orders/Subscriptions/billing/$Transfer/$deadletterqueue")], CancellationToken.None));
        Assert.Single(handler.Seen);
    }

    [Fact]
    public async Task Azure_queues_it_has_no_metric_for_do_not_use_up_the_quota_and_the_token_audience_follows_the_cloud()
    {
        var scopes = new List<string>();
        var credential = new ScopeCredential(scopes);
        var handler = new Handler(_ => Json("{\"value\":[{\"timeseries\":[{\"data\":[{\"timeStamp\":\"2026-12-31T10:00:00Z\",\"average\":1}]}]}]}"));
        var config = AzureConfig() with { BaseUrl = new Uri("https://management.usgovcloudapi.net/") };
        using var source = new AzureMonitorSource(config, credential, TimeProvider.System, handler);
        var targets = Enumerable.Range(0, 60).Select(i => new MetricTarget("azure-service-bus", $"t{i}", $"orders/Subscriptions/t{i}/$Transfer/$deadletterqueue")).Concat(
            Enumerable.Range(0, 3).Select(i => new MetricTarget("azure-service-bus", $"d{i}", $"orders/Subscriptions/d{i}/$deadletterqueue"))).ToList();
        Assert.Equal(3, (await source.ReadAsync(targets, CancellationToken.None)).Count);   // the transfer queues came first and took no place
        Assert.Equal(["https://management.usgovcloudapi.net/.default"], scopes.Distinct());
    }

    private sealed class ScopeCredential(List<string> scopes) : TokenCredential
    {
        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken) { scopes.AddRange(requestContext.Scopes); return new AccessToken("t", DateTimeOffset.UtcNow.AddHours(1)); }
        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken) => ValueTask.FromResult(GetToken(requestContext, cancellationToken));
    }

    [Fact]
    public async Task A_source_that_cannot_be_created_is_unavailable_and_not_silently_not_configured()
    {
        await using var app = App(_ => throw new ArgumentException("bad region"), s => Source(s, 0, "broken"));
        await app.SignInAsync();
        var broken = (await GetAsync(app)).GetProperty("sources")[0];
        Assert.Equal("broken", broken.GetProperty("name").GetString());
        Assert.Equal("unavailable", broken.GetProperty("status").GetString());
    }

    [Theory]
    [InlineData("http://monitoring.internal", "ServiceUrl must use https")]
    [InlineData("https://user:pw@monitoring.internal", "ServiceUrl must not contain credentials")]
    [InlineData("ftp://monitoring.internal", "ServiceUrl must be an absolute http(s) URL")]
    public void A_cloudwatch_service_url_gets_the_same_checks_as_any_other_address(string url, string expected)
    {
        var s = Valid();
        var c = "Dashboard:Environments:0:Metrics:0:";
        s[c + "Name"] = "aws"; s[c + "Type"] = "cloudwatch"; s[c + "ServiceUrl"] = url;
        Assert.Contains(expected, Assert.Throws<InvalidOperationException>(() => Parse(s)).Message);
        s[c + "AllowInsecureHttp"] = "true";
        if (url.StartsWith("http://")) Assert.Equal(url, Parse(s).Environments[0].Metrics![0].ServiceUrl);
    }

    [Fact]
    public async Task Azure_a_refused_token_or_request_is_unauthorized_and_what_the_identity_service_said_is_not_kept()
    {
        using var noToken = new AzureMonitorSource(AzureConfig(), new FakeCredential(new InvalidOperationException("AADSTS70011 tenant secret-tenant")), TimeProvider.System, new Handler(_ => Json("{}")));
        var ex = await Assert.ThrowsAsync<MetricSourceException>(() => noToken.ReadAsync([new MetricTarget("azure-service-bus", "d", "orders/Subscriptions/billing/$deadletterqueue")], CancellationToken.None));
        Assert.Equal(MetricFailureKind.Unauthorized, ex.Kind);
        Assert.DoesNotContain("secret-tenant", ex.Message);
        using var forbidden = new AzureMonitorSource(AzureConfig(), new FakeCredential(), TimeProvider.System, new Handler(_ => new HttpResponseMessage(HttpStatusCode.Forbidden)));
        Assert.Equal(MetricFailureKind.Unauthorized, (await Assert.ThrowsAsync<MetricSourceException>(() => forbidden.ReadAsync([new MetricTarget("azure-service-bus", "d", "orders/Subscriptions/billing/$deadletterqueue")], CancellationToken.None))).Kind);
    }

    private sealed class FakeReader(Func<IReadOnlyList<string>, IReadOnlyList<CloudWatchPoint>>? points = null, Exception? fail = null) : ICloudWatchReader
    {
        public List<IReadOnlyList<string>> Metrics { get; } = [];

        public Task<IReadOnlyList<CloudWatchPoint>> LatestAsync(IReadOnlyList<string> queues, IReadOnlyList<string> metrics, TimeSpan window, CancellationToken cancellationToken)
        {
            Metrics.Add(metrics);
            return fail is not null ? throw fail : Task.FromResult(points?.Invoke(queues) ?? []);
        }
    }

    [Fact]
    public async Task CloudWatch_visible_and_not_visible_messages_are_depth_and_in_flight_and_the_figure_is_as_old_as_its_oldest_part()
    {
        var t1 = DateTimeOffset.UtcNow.AddMinutes(-3);
        var t2 = DateTimeOffset.UtcNow.AddMinutes(-4);
        var reader = new FakeReader(q => [new CloudWatchPoint("pt-a__dlq", "ApproximateNumberOfMessagesVisible", 9, t1), new CloudWatchPoint("pt-a__dlq", "ApproximateNumberOfMessagesNotVisible", 2, t2)]);
        var source = new CloudWatchSource(Config("cloudwatch"), reader);
        var metrics = await source.ReadAsync([new MetricTarget("aws-sns-sqs", "a", "pt-a__dlq"), new MetricTarget("aws-sns-sqs", "b", "pt-b__dlq")], CancellationToken.None);
        var m = Assert.Single(metrics);   // b has published nothing: no figure, not a zero
        Assert.Equal((9L, 2L), (m.Depth, m.InFlight));
        Assert.Equal(t2, m.AsOf);
        Assert.Equal(["ApproximateNumberOfMessagesVisible", "ApproximateNumberOfMessagesNotVisible"], reader.Metrics[0]);   // reads only queue depth metrics
    }

    [Fact]
    public async Task CloudWatch_an_access_denied_answer_is_unauthorized_and_a_failure_is_unreachable()
    {
        var denied = new CloudWatchSource(Config("cloudwatch"), new FakeReader(fail: new Amazon.CloudWatch.AmazonCloudWatchException("not authorized", Amazon.Runtime.ErrorType.Sender, "AccessDenied", "r", HttpStatusCode.Forbidden)));
        Assert.Equal(MetricFailureKind.Unauthorized, (await Assert.ThrowsAsync<MetricSourceException>(() => denied.ReadAsync([new MetricTarget("aws-sns-sqs", "a", "q")], CancellationToken.None))).Kind);
        var down = new CloudWatchSource(Config("cloudwatch"), new FakeReader(fail: new HttpRequestException("no route")));
        Assert.Equal(MetricFailureKind.Unreachable, (await Assert.ThrowsAsync<MetricSourceException>(() => down.ReadAsync([new MetricTarget("aws-sns-sqs", "a", "q")], CancellationToken.None))).Kind);
    }
}
