using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.Dashboard.Api.Environments;
using PolyTransit.Dashboard.Providers;

namespace PolyTransit.Dashboard.Api.Tests;

public sealed class OverviewTests : IAsyncLifetime
{
    private FakeIdp _idp = null!;

    public async Task InitializeAsync() => _idp = await FakeIdp.StartAsync();
    public async Task DisposeAsync() => await _idp.DisposeAsync();

    private static readonly DateTimeOffset At = DateTimeOffset.Parse("2026-12-31T10:00:00Z");

    private DashApp AppWith(Func<string, int, IFailedMessageProvider> make, TimeSpan? timeout = null, TimeProvider? clock = null, TimeSpan? keepFor = null, int slots = 4) =>
        DashApp.Create(_idp, configureServices: services =>
        {
            services.RemoveAll<IFailedMessageProviderFactory>();
            services.AddSingleton<IFailedMessageProviderFactory>(new ScriptedProviderFactory(make));
            services.RemoveAll<OverviewService>();
            services.AddSingleton(sp => new OverviewService(clock ?? TimeProvider.System, NullLogger<OverviewService>.Instance, timeout ?? TimeSpan.FromSeconds(10), keepFor ?? TimeSpan.FromSeconds(15), slots));
        });

    private static async Task<JsonElement> OverviewAsync(DashApp app, string environment = "prod")
    {
        var response = await app.Client.GetAsync($"/api/environments/{environment}/overview");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return await response.Content.ReadFromJsonAsync<JsonElement>();
    }

    private static JsonElement Stage(JsonElement overview, string provider, string source) =>
        overview.GetProperty("providers").EnumerateArray().Single(p => p.GetProperty("provider").GetString() == provider)
            .GetProperty("stages").EnumerateArray().Single(s => s.GetProperty("source").GetString() == source);

    [Fact]
    public async Task Each_stage_reports_its_count_with_quality_and_method_and_stages_are_never_merged()
    {
        await using var app = AppWith((env, _) => new ScriptedProvider("aws-sns-sqs", env, ScriptedProvider.Caps(subscription: Capability.Yes))
            .Add("a", FailureSource.ConsumerParking, 3, CountQuality.Approximate, "sqs-attributes")
            .Add("b", FailureSource.ConsumerParking, 4, CountQuality.Exact, "sqs-attributes")
            .Add("s", FailureSource.SubscriptionDeliveryDeadLetter, 9, CountQuality.BoundedScan, "peek"));
        await app.SignInAsync();
        var overview = await OverviewAsync(app);

        var parking = Stage(overview, "aws-sns-sqs", "consumerParking");
        Assert.Equal("ok", parking.GetProperty("status").GetString());
        Assert.Equal(7, parking.GetProperty("failed").GetProperty("value").GetInt64());
        Assert.Equal("approximate", parking.GetProperty("failed").GetProperty("quality").GetString());   // the weakest of its parts
        Assert.Equal("sqs-attributes", parking.GetProperty("failed").GetProperty("method").GetString());
        Assert.Equal(2, parking.GetProperty("destinationCount").GetInt32());

        var sdl = Stage(overview, "aws-sns-sqs", "subscriptionDeliveryDeadLetter");
        Assert.Equal(9, sdl.GetProperty("failed").GetProperty("value").GetInt64());
        Assert.Equal("boundedScan", sdl.GetProperty("failed").GetProperty("quality").GetString());
        Assert.Equal("ok", overview.GetProperty("providers")[0].GetProperty("health").GetString());
    }

    [Fact]
    public async Task A_stage_the_provider_cannot_see_is_unsupported_with_its_reason_and_not_zero()
    {
        await using var app = AppWith((env, _) => new ScriptedProvider("aws-sns-sqs", env, ScriptedProvider.Caps()).Add("a", FailureSource.ConsumerParking, 0));
        await app.SignInAsync();
        var overview = await OverviewAsync(app);

        var sdl = Stage(overview, "aws-sns-sqs", "subscriptionDeliveryDeadLetter");
        Assert.Equal("unsupported", sdl.GetProperty("status").GetString());
        Assert.Contains("AWS SNS/SQS", sdl.GetProperty("reason").GetString());
        Assert.Equal(JsonValueKind.Null, sdl.GetProperty("failed").ValueKind);   // no number at all
        var transfer = Stage(overview, "aws-sns-sqs", "transferDeadLetter");
        Assert.Equal("unsupported", transfer.GetProperty("status").GetString());
        // A genuine zero stays a zero.
        Assert.Equal(0, Stage(overview, "aws-sns-sqs", "consumerParking").GetProperty("failed").GetProperty("value").GetInt64());
    }

    [Fact]
    public async Task A_supported_stage_with_nothing_configured_says_so_instead_of_zero()
    {
        await using var app = AppWith((env, _) => new ScriptedProvider("azure-service-bus", env, ScriptedProvider.Caps(transfer: Capability.Yes)).Add("a", FailureSource.ConsumerParking, 1));
        await app.SignInAsync();
        var transfer = Stage(await OverviewAsync(app), "azure-service-bus", "transferDeadLetter");
        Assert.Equal("notConfigured", transfer.GetProperty("status").GetString());
        Assert.Equal(JsonValueKind.Null, transfer.GetProperty("failed").ValueKind);
    }

    [Fact]
    public async Task A_provider_that_fails_shows_an_error_while_the_others_still_answer_and_no_broker_text_is_returned()
    {
        // prod gets a second provider: the first one fails, the second answers.
        await using var two = DashApp.Create(_idp, s =>
        {
            s["Dashboard:Environments:0:Providers:1:Type"] = "rabbitmq";
            s["Dashboard:Environments:0:Providers:1:AmqpUri"] = "amqp://user:amqp-secret-value@localhost:5672/";
            s["Dashboard:Environments:0:Providers:1:Destinations:0:Id"] = "other";
            s["Dashboard:Environments:0:Providers:1:Destinations:0:Kind"] = "event";
            s["Dashboard:Environments:0:Providers:1:Destinations:0:Queue"] = "billing.Other._error";
        }, configureServices: services =>
        {
            services.RemoveAll<IFailedMessageProviderFactory>();
            services.AddSingleton<IFailedMessageProviderFactory>(new ScriptedProviderFactory((env, index) => index == 0
                ? new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()).Add("a", FailureSource.ConsumerParking, _ => throw new InvalidOperationException("amqp://user:amqp-secret-value@broker.internal:5672 refused"))
                : new ScriptedProvider("aws-sns-sqs", env, ScriptedProvider.Caps()).Add("b", FailureSource.ConsumerParking, 5)));
        });
        await two.SignInAsync();
        var response = await two.Client.GetAsync("/api/environments/prod/overview");
        var text = await response.Content.ReadAsStringAsync();
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.DoesNotContain("amqp-secret-value", text);
        Assert.DoesNotContain("broker.internal", text);
        var overview = JsonSerializer.Deserialize<JsonElement>(text);

        var broken = Stage(overview, "rabbitmq", "consumerParking");
        Assert.Equal("error", broken.GetProperty("status").GetString());
        Assert.Equal("unavailable", broken.GetProperty("error").GetProperty("kind").GetString());
        Assert.Equal(JsonValueKind.Null, broken.GetProperty("failed").ValueKind);
        Assert.Equal("unavailable", overview.GetProperty("providers")[0].GetProperty("health").GetString());
        Assert.Equal(5, Stage(overview, "aws-sns-sqs", "consumerParking").GetProperty("failed").GetProperty("value").GetInt64());
    }

    [Fact]
    public async Task One_failing_destination_means_an_error_for_the_stage_and_never_a_partial_sum()
    {
        await using var app = AppWith((env, _) => new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps())
            .Add("a", FailureSource.ConsumerParking, 10)
            .Add("b", FailureSource.ConsumerParking, _ => throw new FailedMessageProviderException(ProviderFailureKind.PermissionDenied, "AccessDenied: arn:aws:sqs:eu-west-1:123456789012:secret-queue")));
        await app.SignInAsync();
        var overview = await OverviewAsync(app);
        var stage = Stage(overview, "rabbitmq", "consumerParking");
        Assert.Equal("error", stage.GetProperty("status").GetString());
        Assert.Equal("permission-denied", stage.GetProperty("error").GetProperty("kind").GetString());
        Assert.Equal(JsonValueKind.Null, stage.GetProperty("failed").ValueKind);
        Assert.DoesNotContain("123456789012", overview.ToString());
    }

    [Fact]
    public async Task A_provider_that_never_answers_times_out_and_the_request_still_completes()
    {
        await using var app = AppWith((env, _) => new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps())
            .Add("a", FailureSource.ConsumerParking, async ct => { await Task.Delay(Timeout.Infinite, ct); return null!; }), timeout: TimeSpan.FromMilliseconds(200));
        await app.SignInAsync();
        var stage = Stage(await OverviewAsync(app), "rabbitmq", "consumerParking");
        Assert.Equal("error", stage.GetProperty("status").GetString());
        Assert.Equal("timeout", stage.GetProperty("error").GetProperty("kind").GetString());
    }

    private static DashApp TwoProviders(OverviewTests t, Func<string, int, IFailedMessageProvider> make, Action<IServiceCollection>? more = null) =>
        DashApp.Create(t._idp, s =>
        {
            s["Dashboard:Environments:0:Providers:1:Type"] = "rabbitmq";
            s["Dashboard:Environments:0:Providers:1:AmqpUri"] = "amqp://user:amqp-secret-value@localhost:5672/";
            s["Dashboard:Environments:0:Providers:1:Destinations:0:Id"] = "other";
            s["Dashboard:Environments:0:Providers:1:Destinations:0:Kind"] = "event";
            s["Dashboard:Environments:0:Providers:1:Destinations:0:Queue"] = "billing.Other._error";
        }, configureServices: services =>
        {
            services.RemoveAll<IFailedMessageProviderFactory>();
            services.AddSingleton<IFailedMessageProviderFactory>(new ScriptedProviderFactory(make));
            more?.Invoke(services);
        });

    [Fact]
    public async Task A_provider_that_cannot_even_list_its_destinations_is_an_error_card_and_the_others_still_answer()
    {
        await using var app = TwoProviders(this, (env, index) => index == 0
            ? new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()) { ListFails = new InvalidOperationException("amqp://user:amqp-secret-value@broker.internal") }.Add("a", FailureSource.ConsumerParking, 1)
            : new ScriptedProvider("aws-sns-sqs", env, ScriptedProvider.Caps()).Add("b", FailureSource.ConsumerParking, 5));
        await app.SignInAsync();
        var response = await app.Client.GetAsync("/api/environments/prod/overview");
        var text = await response.Content.ReadAsStringAsync();
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.DoesNotContain("amqp-secret-value", text);
        var overview = JsonSerializer.Deserialize<JsonElement>(text);
        Assert.Equal("unavailable", overview.GetProperty("providers")[0].GetProperty("health").GetString());
        Assert.Equal("error", Stage(overview, "rabbitmq", "consumerParking").GetProperty("status").GetString());
        Assert.Equal(5, Stage(overview, "aws-sns-sqs", "consumerParking").GetProperty("failed").GetProperty("value").GetInt64());
    }

    [Fact]
    public async Task A_count_that_never_ends_keeps_its_slot_so_calls_to_a_hung_broker_do_not_pile_up()
    {
        var clock = new MutableClock(At);
        ScriptedProvider? hung = null;
        await using var app = AppWith((env, _) => env == "prod"
            ? hung = new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()).Add("a", FailureSource.ConsumerParking, async ct => { await Task.Delay(Timeout.Infinite, CancellationToken.None); return null!; })
            : new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()),
            timeout: TimeSpan.FromMilliseconds(100), clock: clock, keepFor: TimeSpan.FromSeconds(15), slots: 2);
        await app.SignInAsync();
        for (var i = 0; i < 4; i++)
        {
            var stage = Stage(await OverviewAsync(app), "rabbitmq", "consumerParking");
            Assert.Equal("timeout", stage.GetProperty("error").GetProperty("kind").GetString());
            clock.Advance(TimeSpan.FromSeconds(20));   // past the shared answer's life: each request builds again
        }
        Assert.Equal(2, hung!.CountCalls);   // only two were ever started; the others were refused without calling the broker
    }

    [Fact]
    public async Task A_healthy_provider_with_many_destinations_is_not_called_slow_because_its_counts_queue()
    {
        // 6 destinations through 2 slots, each taking 100 ms, with a 150 ms limit on a count: the last ones wait 200 ms to start (more than the limit), yet all answer.
        var provider = new ScriptedProvider("rabbitmq", "prod", ScriptedProvider.Caps());
        for (var i = 0; i < 6; i++) provider.Add("d" + i, FailureSource.ConsumerParking, async _ => { await Task.Delay(100); return new FailedMessageCountResult(1, CountQuality.Exact, "management-api", At); });
        await using var app = AppWith((env, _) => env == "prod" ? provider : new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()), timeout: TimeSpan.FromMilliseconds(150), slots: 2);
        await app.SignInAsync();
        var stage = Stage(await OverviewAsync(app), "rabbitmq", "consumerParking");
        Assert.Equal("ok", stage.GetProperty("status").GetString());
        Assert.Equal(6, stage.GetProperty("failed").GetProperty("value").GetInt64());
    }

    [Fact]
    public async Task A_build_that_is_still_running_is_shared_by_everyone_who_asks()
    {
        ScriptedProvider? hung = null;
        await using var app = AppWith((env, _) => env == "prod"
            ? hung = new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()).Add("a", FailureSource.ConsumerParking, async _ => { await Task.Delay(Timeout.Infinite); return null!; })
            : new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()),
            timeout: TimeSpan.FromMilliseconds(400), keepFor: TimeSpan.Zero);
        await app.SignInAsync();
        var answers = await Task.WhenAll(Enumerable.Range(0, 5).Select(_ => app.Client.GetAsync("/api/environments/prod/overview")));
        Assert.All(answers, a => Assert.Equal(HttpStatusCode.OK, a.StatusCode));
        Assert.Equal(1, hung!.CountCalls);   // one build for five readers, even with no keep time
    }

    [Fact]
    public async Task A_refresh_is_honoured_after_five_seconds_but_not_sooner_so_a_stream_of_them_cannot_multiply_broker_calls()
    {
        var clock = new MutableClock(At);
        ScriptedProvider? provider = null;
        await using var app = AppWith((env, _) => env == "prod" ? provider = new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()).Add("a", FailureSource.ConsumerParking, 1) : new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()), clock: clock);
        await app.SignInAsync();
        await OverviewAsync(app);
        Assert.Equal(HttpStatusCode.OK, (await app.Client.GetAsync("/api/environments/prod/overview?refresh=true")).StatusCode);
        Assert.Equal(1, provider!.CountCalls);   // too soon: still the shared answer
        clock.Advance(TimeSpan.FromSeconds(6));
        await app.Client.GetAsync("/api/environments/prod/overview?refresh=true");
        Assert.Equal(2, provider.CountCalls);
        await app.Client.GetAsync("/api/environments/prod/overview");   // an ordinary request right after reuses the new answer
        Assert.Equal(2, provider.CountCalls);
    }

    [Fact]
    public async Task Readers_share_one_answer_for_a_short_time_so_the_brokers_are_not_asked_again()
    {
        var clock = new MutableClock(At);
        ScriptedProvider? provider = null;
        await using var app = AppWith((env, _) => env == "prod" ? provider = new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()).Add("a", FailureSource.ConsumerParking, 1) : new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()), clock: clock, keepFor: TimeSpan.FromSeconds(15));
        await app.SignInAsync();
        await OverviewAsync(app);
        await OverviewAsync(app);
        Assert.Equal(1, provider!.CountCalls);
        clock.Advance(TimeSpan.FromSeconds(16));
        await OverviewAsync(app);
        Assert.Equal(2, provider.CountCalls);
    }

    [Fact]
    public async Task An_environment_that_is_unknown_or_not_visible_looks_the_same_and_signed_out_is_401()
    {
        await using var app = AppWith((env, _) => new ScriptedProvider("rabbitmq", env, ScriptedProvider.Caps()).Add("a", FailureSource.ConsumerParking, 1));
        var signedOut = await app.Client.GetAsync("/api/environments/prod/overview");
        Assert.Equal(HttpStatusCode.Unauthorized, signedOut.StatusCode);
        await app.SignInAsync();   // a viewer: staging lists "replayer"
        foreach (var name in new[] { "staging", "nope", "Prod", "..%2Fprod" })
        {
            var r = await app.Client.GetAsync($"/api/environments/{name}/overview");
            Assert.Equal(HttpStatusCode.NotFound, r.StatusCode);
            Assert.Equal("", await r.Content.ReadAsStringAsync());
        }
    }

    private sealed class MutableClock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset _now = start;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan by) => _now += by;
    }
}
