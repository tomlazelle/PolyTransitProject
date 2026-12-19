using System.Net;
using System.Text;
using PolyTransit.Contracts;
using PolyTransit.Scheduling.Gateway;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>The .NET gateway client (<see cref="GatewayMessageScheduler"/>) against a fake HTTP handler: the status and error mapping every SDK's gateway client shares.</summary>
public class GatewayMessageSchedulerUnitTests
{
    private sealed class Handler(Func<HttpRequestMessage, string?, (HttpStatusCode, string)> reply) : HttpMessageHandler
    {
        public List<(HttpMethod Method, string Path, string? Body, string? Auth)> Requests { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var body = request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellationToken);
            Requests.Add((request.Method, request.RequestUri!.AbsolutePath, body, request.Headers.Authorization?.ToString()));
            var (status, text) = reply(request, body);
            return new HttpResponseMessage(status) { Content = new StringContent(text, Encoding.UTF8, "application/json") };
        }
    }

    private const string Caps = """{"apiVersion":"1","provider":"native-postgres","transport":"rabbitmq","events":true,"commands":true,"cancel":true,"reschedule":true,"idempotentCreate":true,"durable":true,"ownerChecks":true,"maxBodyBytes":1048576}""";

    private static async Task<(GatewayMessageScheduler, Handler)> OpenAsync(Func<HttpRequestMessage, string?, (HttpStatusCode, string)> next, Action<GatewaySchedulingOptions>? configure = null)
    {
        var handler = new Handler((r, b) => r.RequestUri!.AbsolutePath == "/v1/capabilities" ? (HttpStatusCode.OK, Caps) : next(r, b));
        var options = new GatewaySchedulingOptions { BaseUrl = "http://gateway.test", Token = "tok" };
        configure?.Invoke(options);
        var scheduler = new GatewayMessageScheduler(new HttpClient(handler), options);
        await scheduler.OpenAsync();
        return (scheduler, handler);
    }

    private static readonly OrderCancelled Cancelled = new(Guid.NewGuid(), "changed my mind", DateTimeOffset.UtcNow);

    [Fact]
    public async Task Open_reads_the_capabilities_and_the_transport()
    {
        var (scheduler, handler) = await OpenAsync((_, _) => (HttpStatusCode.OK, "{}"));
        Assert.Equal("rabbitmq", scheduler.Transport);
        Assert.Equal(1048576, scheduler.MaxBodyBytes);
        Assert.True(scheduler.Capabilities.Cancel);
        Assert.Equal("Bearer tok", handler.Requests[0].Auth);
    }

    [Fact]
    public async Task A_gateway_for_another_transport_is_refused_and_a_missing_transport_accepted()
    {
        var handler = new Handler((_, _) => (HttpStatusCode.OK, Caps.Replace("rabbitmq", "azureservicebus")));
        var scheduler = new GatewayMessageScheduler(new HttpClient(handler), new GatewaySchedulingOptions { BaseUrl = "http://g.test", ExpectedTransport = "RabbitMq" });
        var ex = await Assert.ThrowsAsync<SchedulerTransportMismatchException>(() => scheduler.OpenAsync());
        Assert.Equal("azureservicebus", ex.Gateway);

        var old = new Handler((_, _) => (HttpStatusCode.OK, Caps.Replace("\"transport\":\"rabbitmq\",", "")));
        var ok = new GatewayMessageScheduler(new HttpClient(old), new GatewaySchedulingOptions { BaseUrl = "http://g.test", ExpectedTransport = "rabbitmq" });
        await ok.OpenAsync();
        Assert.Null(ok.Transport);
    }

    [Fact]
    public async Task An_unsupported_api_version_is_refused()
    {
        var handler = new Handler((_, _) => (HttpStatusCode.OK, Caps.Replace("\"apiVersion\":\"1\"", "\"apiVersion\":\"2\"")));
        var scheduler = new GatewayMessageScheduler(new HttpClient(handler), new GatewaySchedulingOptions { BaseUrl = "http://g.test" });
        await Assert.ThrowsAsync<PolyTransit.Scheduling.SchedulerCapabilityException>(() => scheduler.OpenAsync());
    }

    [Fact]
    public async Task A_scheduler_that_was_not_opened_opens_itself_on_first_use()
    {
        var handler = new Handler((r, _) => r.RequestUri!.AbsolutePath == "/v1/capabilities" ? (HttpStatusCode.OK, Caps)
            : (HttpStatusCode.Accepted, """{"id":"a","outcome":"Created","status":"Scheduled","dueAtUtc":"2030-01-01T00:00:00.000Z","messageId":"3f2504e0-4f89-11d3-9a0c-0305e82c3301"}"""));
        var scheduler = new GatewayMessageScheduler(new HttpClient(handler), new GatewaySchedulingOptions { BaseUrl = "http://g.test" });
        Assert.Throws<InvalidOperationException>(() => scheduler.Capabilities);
        await scheduler.ScheduleEventAsync(Cancelled, DateTimeOffset.UtcNow.AddMinutes(1));
        Assert.Equal("rabbitmq", scheduler.Transport);
    }

    [Fact]
    public async Task Schedule_sends_the_contract_the_payload_and_the_options()
    {
        var (scheduler, handler) = await OpenAsync((_, _) => (HttpStatusCode.Accepted,
            """{"id":"abc","outcome":"Created","status":"Scheduled","dueAtUtc":"2030-01-01T00:00:00.000Z","messageId":"3f2504e0-4f89-11d3-9a0c-0305e82c3301"}"""));
        var due = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var result = await scheduler.ScheduleEventAsync(Cancelled, due, new PolyTransit.Scheduling.ScheduleOptions { IdempotencyKey = "k1", CorrelationId = "c1" });
        Assert.Equal("abc", result.Id.Value);
        Assert.Equal(PolyTransit.Scheduling.CreateOutcome.Created, result.Outcome);
        var sent = System.Text.Json.JsonDocument.Parse(handler.Requests.Last().Body!).RootElement;
        Assert.Equal("event", sent.GetProperty("kind").GetString());
        Assert.Equal("orders.order-cancelled", sent.GetProperty("contract").GetString());
        Assert.Equal("1.0", sent.GetProperty("contractVersion").GetString());
        Assert.Equal("2030-01-01T00:00:00.000Z", sent.GetProperty("dueAtUtc").GetString());
        Assert.Equal("k1", sent.GetProperty("idempotencyKey").GetString());
        Assert.Equal("c1", sent.GetProperty("correlationId").GetString());
        Assert.Equal("changed my mind", sent.GetProperty("payload").GetProperty("reason").GetString());
    }

    [Fact]
    public async Task A_non_utc_due_time_is_refused_before_anything_is_sent()
    {
        var (scheduler, handler) = await OpenAsync((_, _) => (HttpStatusCode.Accepted, "{}"));
        await Assert.ThrowsAsync<ArgumentException>(() => scheduler.ScheduleEventAsync(Cancelled, new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.FromHours(2))));
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task Error_responses_map_to_typed_exceptions()
    {
        static Func<HttpRequestMessage, string?, (HttpStatusCode, string)> Reply(HttpStatusCode s, string body) => (_, _) => (s, body);
        var due = DateTimeOffset.UtcNow.AddMinutes(5);

        var (a, _) = await OpenAsync(Reply(HttpStatusCode.Unauthorized, """{"code":"unauthorized","message":"bad token"}"""));
        await Assert.ThrowsAsync<SchedulerAuthException>(() => a.ScheduleEventAsync(Cancelled, due));

        var (b, _) = await OpenAsync(Reply(HttpStatusCode.Conflict, """{"code":"idempotency_conflict","message":"x"}"""));
        await Assert.ThrowsAsync<PolyTransit.Scheduling.ScheduleConflictException>(() => b.ScheduleEventAsync(Cancelled, due, new PolyTransit.Scheduling.ScheduleOptions { IdempotencyKey = "k" }));

        var (c, _) = await OpenAsync(Reply(HttpStatusCode.UnprocessableEntity, """{"code":"contract_invalid","message":"no","errors":[{"path":"$.reason","message":"required"}]}"""));
        var invalid = await Assert.ThrowsAsync<ContractValidationException>(() => c.ScheduleEventAsync(Cancelled, due));
        Assert.Contains(invalid.Errors, e => e.Path == "$.reason");

        var (d, _) = await OpenAsync(Reply(HttpStatusCode.BadRequest, """{"code":"invalid_request","message":"due in the past"}"""));
        Assert.Equal("invalid_request", (await Assert.ThrowsAsync<ScheduleRejectedException>(() => d.ScheduleEventAsync(Cancelled, due))).Code);

        var (e, _) = await OpenAsync(Reply(HttpStatusCode.ServiceUnavailable, """{"code":"scheduler_unavailable","message":"db down"}"""));
        Assert.False((await Assert.ThrowsAsync<SchedulerUnavailableException>(() => e.ScheduleEventAsync(Cancelled, due))).MaybeApplied);

        var (f, _) = await OpenAsync(Reply(HttpStatusCode.InternalServerError, "oops"));
        Assert.True((await Assert.ThrowsAsync<SchedulerUnavailableException>(() => f.ScheduleEventAsync(Cancelled, due))).MaybeApplied);
    }

    [Fact]
    public async Task Cancel_and_reschedule_map_the_outcomes()
    {
        var (scheduler, _) = await OpenAsync((r, _) => r.RequestUri!.AbsolutePath switch
        {
            "/v1/schedules/gone/cancel" => (HttpStatusCode.NotFound, """{"code":"not_found","message":"x"}"""),
            "/v1/schedules/late/cancel" => (HttpStatusCode.Conflict, """{"code":"too_late","message":"x"}"""),
            "/v1/schedules/ok/cancel" => (HttpStatusCode.OK, """{"outcome":"Cancelled"}"""),
            "/v1/schedules/late/reschedule" => (HttpStatusCode.Conflict, """{"code":"too_late","message":"x"}"""),
            "/v1/schedules/ok/reschedule" => (HttpStatusCode.OK, """{"outcome":"Rescheduled","dueAtUtc":"2031-01-01T00:00:00.000Z"}"""),
            _ => (HttpStatusCode.NotFound, "{}"),
        });
        Assert.Equal(PolyTransit.Scheduling.CancelOutcome.NotFound, await scheduler.CancelAsync(new("gone")));
        Assert.Equal(PolyTransit.Scheduling.CancelOutcome.TooLate, await scheduler.CancelAsync(new("late")));
        Assert.Equal(PolyTransit.Scheduling.CancelOutcome.Cancelled, await scheduler.CancelAsync(new("ok")));
        Assert.Equal(PolyTransit.Scheduling.RescheduleOutcome.TooLate, (await scheduler.RescheduleAsync(new("late"), DateTimeOffset.UtcNow.AddHours(1))).Outcome);
        var moved = await scheduler.RescheduleAsync(new("ok"), DateTimeOffset.UtcNow.AddHours(1));
        Assert.Equal(PolyTransit.Scheduling.RescheduleOutcome.Rescheduled, moved.Outcome);
        Assert.Equal(new DateTimeOffset(2031, 1, 1, 0, 0, 0, TimeSpan.Zero), moved.DueAtUtc);
    }

    [Fact]
    public async Task The_registered_scheduler_is_one_instance_and_an_unreachable_gateway_does_not_stop_the_host_but_fails_scheduling_clearly()
    {
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        Microsoft.Extensions.DependencyInjection.ServiceCollectionServiceExtensions.AddSingleton<PolyTransit.Scheduling.IMessageScheduler, NoopScheduler>(services);
        services.AddGatewayScheduling(o => { o.BaseUrl = "http://127.0.0.1:1"; o.Timeout = TimeSpan.FromSeconds(2); });
        await using var provider = Microsoft.Extensions.DependencyInjection.ServiceCollectionContainerBuilderExtensions.BuildServiceProvider(services);
        Assert.Same(Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions.GetRequiredService<GatewayMessageScheduler>(provider),
            Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions.GetRequiredService<PolyTransit.Scheduling.IMessageScheduler>(provider));
        foreach (var hosted in Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions.GetServices<Microsoft.Extensions.Hosting.IHostedService>(provider))
            await hosted.StartAsync(default);   // does not throw: the gateway being down is not a reason to stop the host
        var scheduler = Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions.GetRequiredService<PolyTransit.Scheduling.IMessageScheduler>(provider);
        var ex = await Assert.ThrowsAsync<SchedulerUnavailableException>(() => scheduler.ScheduleEventAsync(Cancelled, DateTimeOffset.UtcNow.AddMinutes(1)));
        Assert.False(ex.MaybeApplied);
    }

    private sealed class NoopScheduler : PolyTransit.Scheduling.IMessageScheduler
    {
        public PolyTransit.Scheduling.SchedulerCapabilities Capabilities => throw new NotSupportedException();
        public Task<PolyTransit.Scheduling.ScheduleResult> ScheduleEventAsync<T>(T message, DateTimeOffset dueAtUtc, PolyTransit.Scheduling.ScheduleOptions? options = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<PolyTransit.Scheduling.ScheduleResult> ScheduleCommandAsync<T>(string endpoint, T command, DateTimeOffset dueAtUtc, PolyTransit.Scheduling.ScheduleOptions? options = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<PolyTransit.Scheduling.ScheduleInfo?> GetStatusAsync(PolyTransit.Scheduling.ScheduleId id, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<PolyTransit.Scheduling.CancelOutcome> CancelAsync(PolyTransit.Scheduling.ScheduleId id, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<PolyTransit.Scheduling.RescheduleResult> RescheduleAsync(PolyTransit.Scheduling.ScheduleId id, DateTimeOffset newDueAtUtc, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }

    [Fact]
    public async Task A_due_time_is_never_sent_earlier_than_requested()
    {
        string? due = null;
        var (scheduler, _) = await OpenAsync((_, b) =>
        {
            due = System.Text.Json.JsonDocument.Parse(b!).RootElement.GetProperty("dueAtUtc").GetString();
            return (HttpStatusCode.Accepted, """{"id":"a","outcome":"Created","status":"Scheduled","dueAtUtc":"2030-01-01T00:00:00.001Z","messageId":"3f2504e0-4f89-11d3-9a0c-0305e82c3301"}""");
        });
        await scheduler.ScheduleEventAsync(Cancelled, new DateTimeOffset(new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddTicks(4), TimeSpan.Zero));
        Assert.Equal("2030-01-01T00:00:00.001Z", due);
    }

    [Fact]
    public async Task A_missing_schedule_has_no_status_and_a_token_with_whitespace_is_refused_without_leaking_it()
    {
        var (scheduler, _) = await OpenAsync((_, _) => (HttpStatusCode.NotFound, """{"code":"not_found","message":"x"}"""));
        Assert.Null(await scheduler.GetStatusAsync(new("nope")));

        var ex = await Assert.ThrowsAsync<SchedulerAuthException>(() => OpenAsync((_, _) => (HttpStatusCode.OK, "{}"), o => o.TokenProvider = _ => ValueTask.FromResult<string?>("secret token")));
        Assert.DoesNotContain("secret", ex.Message);
    }
}

/// <summary>The .NET client against the real gateway (RabbitMQ transport, in process): the same calls Python, TypeScript and Go make.</summary>
[Collection("rabbit")]
public class GatewayMessageSchedulerIntegrationTests(TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg) : IClassFixture<TestRegistry>
{
    [Fact]
    public async Task Schedule_status_reschedule_and_cancel_work_end_to_end()
    {
        await using var gateway = await GatewayInstance.StartAsync("postgres", await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString), registry, rabbit, dispatch: false);
        using var scheduler = new GatewayMessageScheduler(gateway.Client,
            new GatewaySchedulingOptions { BaseUrl = "http://localhost", Token = GatewayInstance.Token(), ExpectedTransport = "rabbitmq" });
        await scheduler.OpenAsync();
        Assert.Equal("rabbitmq", scheduler.Transport);

        var due = DateTimeOffset.UtcNow.AddHours(1);
        var message = new OrderCancelled(Guid.NewGuid(), "late", DateTimeOffset.UtcNow);
        var created = await scheduler.ScheduleEventAsync(message, due, new PolyTransit.Scheduling.ScheduleOptions { IdempotencyKey = "dn-" + Guid.NewGuid() });
        Assert.Equal(PolyTransit.Scheduling.CreateOutcome.Created, created.Outcome);

        var info = await scheduler.GetStatusAsync(created.Id);
        Assert.Equal(PolyTransit.Scheduling.ScheduleStatus.Scheduled, info!.Status);
        Assert.Equal("orders.order-cancelled", info.Contract);

        var moved = await scheduler.RescheduleAsync(created.Id, due.AddHours(1));
        Assert.Equal(PolyTransit.Scheduling.RescheduleOutcome.Rescheduled, moved.Outcome);
        Assert.Equal(PolyTransit.Scheduling.CancelOutcome.Cancelled, await scheduler.CancelAsync(created.Id));
        Assert.Equal(PolyTransit.Scheduling.CancelOutcome.AlreadyCancelled, await scheduler.CancelAsync(created.Id));
        Assert.Equal(PolyTransit.Scheduling.ScheduleStatus.Cancelled, (await scheduler.GetStatusAsync(created.Id))!.Status);
        Assert.Null(await scheduler.GetStatusAsync(new PolyTransit.Scheduling.ScheduleId("does-not-exist")));
    }

    [Fact]
    public async Task A_command_a_wrong_token_and_a_mismatched_transport_are_handled()
    {
        await using var gateway = await GatewayInstance.StartAsync("postgres", await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString), registry, rabbit, dispatch: false);
        using var scheduler = new GatewayMessageScheduler(gateway.Client, new GatewaySchedulingOptions { BaseUrl = "http://localhost", Token = GatewayInstance.Token() });
        await scheduler.OpenAsync();
        var result = await scheduler.ScheduleCommandAsync("gwapp1", new OrderCancelled(Guid.NewGuid(), "x", DateTimeOffset.UtcNow), DateTimeOffset.UtcNow.AddHours(1));
        Assert.Equal(PolyTransit.Scheduling.ScheduleStatus.Scheduled, result.Status);

        using var denied = new GatewayMessageScheduler(gateway.Client, new GatewaySchedulingOptions { BaseUrl = "http://localhost", Token = GatewayInstance.Token(state: "wrongKey") });
        await Assert.ThrowsAsync<SchedulerAuthException>(() => denied.OpenAsync());

        using var wrong = new GatewayMessageScheduler(gateway.Client,
            new GatewaySchedulingOptions { BaseUrl = "http://localhost", Token = GatewayInstance.Token(), ExpectedTransport = "awssnssqs" });
        await Assert.ThrowsAsync<SchedulerTransportMismatchException>(() => wrong.OpenAsync());
    }
}
