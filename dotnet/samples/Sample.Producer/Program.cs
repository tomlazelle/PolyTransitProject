using System.Diagnostics;
using System.Text.Json;
using Hangfire;
using Hangfire.PostgreSql;
using PolyTransit.Client.Hosting;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.Hangfire;
using PolyTransit.Scheduling.Postgres;
using PolyTransit.Scheduling.Quartz;
using PolyTransit.Transport;
using Quartz;
using Sample.Contracts;

// Tracing (docs/observability.md). A real service would register OpenTelemetry (`AddSource("PolyTransit.Client")`); this sample
// listens directly so a W3C `traceparent` sent with a request continues through the messages, and prints the SDK's spans as JSON
// lines for the cross-language proof in interop/run.py.
ActivitySource.AddActivityListener(new ActivityListener
{
    ShouldListenTo = source => source.Name is "Microsoft.AspNetCore" or "PolyTransit.Client",
    Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
    ActivityStopped = activity =>
    {
        if (activity.Source.Name != "PolyTransit.Client") return;
        Console.WriteLine("SPAN " + JsonSerializer.Serialize(new
        {
            sdk = "dotnet", kind = activity.Kind.ToString().ToLowerInvariant(), name = activity.DisplayName,
            trace = activity.TraceId.ToHexString(), span = activity.SpanId.ToHexString(),
            parent = activity.ParentSpanId == default ? null : activity.ParentSpanId.ToHexString(),
            message = activity.GetTagItem("messaging.message.id"), correlation = activity.GetTagItem("messaging.message.conversation_id"),
            causation = activity.GetTagItem("polytransit.message.causation_id"),
        }));
    },
});

var builder = WebApplication.CreateBuilder(args);

// Reads Messaging:ApplicationName, Messaging:ContractRegistry:BaseUrl and Messaging:RabbitMq:* (env vars override).
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();
    options.AddPublisher<OrderCancelled>();
    options.AddCommandSender<CancelOrderCommand>();
});

// Optional scheduling (docs/adr/009-native-postgres-scheduler.md): set Scheduling:ConnectionString to a PostgreSQL database. This service only
// stores schedules (no worker); run Scheduler.Worker against the same database to dispatch them. Unset, the scheduling endpoints do not exist.
// Scheduling:Provider picks the engine: "postgres" (default, the native scheduler), "hangfire" (run Scheduler.HangfireWorker) or "quartz" (run Scheduler.QuartzWorker). The endpoints do not change.
var schedulingConnection = builder.Configuration["Scheduling:ConnectionString"];
if (!string.IsNullOrWhiteSpace(schedulingConnection))
{
    if (string.Equals(builder.Configuration["Scheduling:Provider"], "hangfire", StringComparison.OrdinalIgnoreCase))
    {
        // Hangfire storage only: no AddHangfireServer here, so this service dispatches nothing.
        builder.Services.AddHangfire(config => config.UsePostgreSqlStorage(storage => storage.UseNpgsqlConnection(schedulingConnection)));
        builder.Services.AddHangfireScheduling(configureScheduling: o => o.Owner = "sample-producer");
    }
    else if (string.Equals(builder.Configuration["Scheduling:Provider"], "quartz", StringComparison.OrdinalIgnoreCase))
    {
        // Quartz job store only: no AddQuartzHostedService here, so this service dispatches nothing (run Scheduler.QuartzWorker).
        builder.Services.AddQuartz(q =>
        {
            q.ConfigureScheduler(o => { o.InstanceName = "polytransit"; o.GenerateInstanceId = true; });
            q.UsePersistentStore(store =>
            {
                store.ConfigureStore(o => o.StoreJobDataAsStrings = true);
                store.UsePostgres(schedulingConnection);
                store.UseSystemTextJsonSerializer();
                store.UseClustering();
                store.ProvisionSchema();
            });
        });
        builder.Services.AddQuartzScheduling(configureScheduling: o => o.Owner = "sample-producer");
    }
    else
        builder.Services.AddPostgresScheduling(schedulingConnection, configureScheduling: o => o.Owner = "sample-producer", runWorker: false);
}

builder.Services.AddHealthChecks().AddMessaging();

var app = builder.Build();

// Readiness: 200 only once contracts are loaded and RabbitMQ is connected.
app.MapHealthChecks("/health/ready");

// POST /orders {"total": 125.50}   -> published
// POST /orders {"total": -5}       -> 422: rejected locally by the contract (minimum 0), never reaches RabbitMQ
app.MapPost("/orders", async (CreateOrder request, IMessagePublisher publisher, CancellationToken ct) =>
{
    var message = new OrderSubmitted(Guid.NewGuid(), request.Total, DateTimeOffset.UtcNow);
    try
    {
        await publisher.PublishAsync(message, ct);
        return Results.Accepted($"/orders/{message.OrderId}", message);
    }
    catch (TransportUnavailableException ex)
    {
        // The broker connection is recovering: tell the caller to retry rather than reporting a server bug.
        return Results.Problem(ex.Message, statusCode: StatusCodes.Status503ServiceUnavailable);
    }
    catch (ContractValidationException ex)
    {
        return Results.UnprocessableEntity(new
        {
            contract = ex.Contract.ToString(),
            errors = ex.Errors.Select(e => new { e.Path, e.Message }),
        });
    }
});

// POST /orders/{id}/cancel {"reason": "changed my mind"}  -> published
// An empty reason violates the contract (minLength 1): 422, never published.
app.MapPost("/orders/{orderId:guid}/cancel", async (Guid orderId, CancelOrder request, IMessagePublisher publisher, CancellationToken ct) =>
{
    var message = new OrderCancelled(orderId, request.Reason ?? string.Empty, DateTimeOffset.UtcNow);
    try
    {
        await publisher.PublishAsync(message, ct);
        return Results.Accepted($"/orders/{orderId}", message);
    }
    catch (TransportUnavailableException ex)
    {
        // The broker connection is recovering: tell the caller to retry rather than reporting a server bug.
        return Results.Problem(ex.Message, statusCode: StatusCodes.Status503ServiceUnavailable);
    }
    catch (ContractValidationException ex)
    {
        return Results.UnprocessableEntity(new
        {
            contract = ex.Contract.ToString(),
            errors = ex.Errors.Select(e => new { e.Path, e.Message }),
        });
    }
});

// POST /commands/cancel-order {"endpoint": "sample-consumer", "orderId": "...", "reason": "..."}  -> sent to that endpoint only
// An endpoint nobody has ever started answers 404 (EndpointNotFoundException); commands never vanish silently. See docs/commands.md.
app.MapPost("/commands/cancel-order", async (SendCancelOrder request, ICommandSender sender, CancellationToken ct) =>
{
    var command = new CancelOrderCommand(request.OrderId ?? Guid.NewGuid(), request.Reason ?? "requested");
    try
    {
        await sender.SendAsync(request.Endpoint ?? string.Empty, command, ct);
        return Results.Accepted(value: command);
    }
    catch (ArgumentException ex)
    {
        return Results.BadRequest(new { error = ex.Message });
    }
    catch (EndpointNotFoundException ex)
    {
        return Results.NotFound(new { endpoint = ex.Endpoint, error = ex.Message });
    }
    catch (TransportUnavailableException ex)
    {
        return Results.Problem(ex.Message, statusCode: StatusCodes.Status503ServiceUnavailable);
    }
    catch (ContractValidationException ex)
    {
        return Results.UnprocessableEntity(new { contract = ex.Contract.ToString(), errors = ex.Errors.Select(e => new { e.Path, e.Message }) });
    }
});

if (!string.IsNullOrWhiteSpace(schedulingConnection))
{
    // POST /schedule/order-cancelled {"reason": "payment window expired", "delaySeconds": 30, "idempotencyKey": "..."}  -> schedules an event
    // A retry with the same idempotencyKey returns the same schedule only if the content is identical: send the same orderId and dueAtUtc.
    app.MapPost("/schedule/order-cancelled", async (ScheduleCancelled request, IMessageScheduler scheduler, CancellationToken ct) =>
    {
        var due = request.DueAtUtc?.ToUniversalTime() ?? DateTimeOffset.UtcNow.AddSeconds(request.DelaySeconds ?? 30);
        var message = new OrderCancelled(request.OrderId ?? Guid.NewGuid(), request.Reason ?? "scheduled", due);
        try
        {
            var result = await scheduler.ScheduleEventAsync(message, due, new ScheduleOptions { IdempotencyKey = request.IdempotencyKey }, ct);
            return Results.Accepted($"/schedule/{result.Id}", new { id = result.Id.Value, outcome = result.Outcome.ToString(), dueAtUtc = result.DueAtUtc });
        }
        catch (ContractValidationException ex) { return Results.UnprocessableEntity(new { contract = ex.Contract.ToString(), errors = ex.Errors.Select(e => new { e.Path, e.Message }) }); }
        catch (ScheduleConflictException ex) { return Results.Conflict(new { error = ex.Message }); }
    });

    // POST /schedule/cancel-order {"endpoint": "sample-consumer", "reason": "...", "delaySeconds": 30}  -> schedules a command to one endpoint
    app.MapPost("/schedule/cancel-order", async (ScheduleCancelOrder request, IMessageScheduler scheduler, CancellationToken ct) =>
    {
        try
        {
            var result = await scheduler.ScheduleCommandAsync(request.Endpoint ?? string.Empty,
                new CancelOrderCommand(request.OrderId ?? Guid.NewGuid(), request.Reason ?? "scheduled"),
                DateTimeOffset.UtcNow.AddSeconds(request.DelaySeconds ?? 30), new ScheduleOptions { IdempotencyKey = request.IdempotencyKey }, ct);
            return Results.Accepted($"/schedule/{result.Id}", new { id = result.Id.Value, outcome = result.Outcome.ToString(), dueAtUtc = result.DueAtUtc });
        }
        catch (ArgumentException ex) { return Results.BadRequest(new { error = ex.Message }); }
        catch (ContractValidationException ex) { return Results.UnprocessableEntity(new { contract = ex.Contract.ToString(), errors = ex.Errors.Select(e => new { e.Path, e.Message }) }); }
        catch (ScheduleConflictException ex) { return Results.Conflict(new { error = ex.Message }); }
    });

    // GET /schedule/{id}  -> status (never the payload)         DELETE /schedule/{id}  -> cancel (409 when dispatch has already begun)
    app.MapGet("/schedule/{id}", async (string id, IMessageScheduler scheduler, CancellationToken ct) =>
        ScheduleId.IsValid(id) && await scheduler.GetStatusAsync(new ScheduleId(id), ct) is { } info ? Results.Ok(info) : Results.NotFound());
    app.MapDelete("/schedule/{id}", async (string id, IMessageScheduler scheduler, CancellationToken ct) =>
    {
        if (!ScheduleId.IsValid(id)) return Results.NotFound();
        return await scheduler.CancelAsync(new ScheduleId(id), ct) switch
        {
            CancelOutcome.Cancelled or CancelOutcome.AlreadyCancelled => Results.NoContent(),
            CancelOutcome.TooLate => Results.Conflict(new { error = "Dispatch has already begun; the message may be delivered." }),
            _ => Results.NotFound(),
        };
    });
}

app.Run();

public sealed record ScheduleCancelled(Guid? OrderId, string? Reason, int? DelaySeconds, DateTimeOffset? DueAtUtc, string? IdempotencyKey);

public sealed record ScheduleCancelOrder(string? Endpoint, Guid? OrderId, string? Reason, int? DelaySeconds, string? IdempotencyKey);

public sealed record CreateOrder(decimal Total);

public sealed record CancelOrder(string? Reason);

public sealed record SendCancelOrder(string? Endpoint, Guid? OrderId, string? Reason);
