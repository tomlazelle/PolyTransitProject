using System.Diagnostics;
using System.Text.Json;
using PolyTransit.Client.Hosting;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Transport;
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

app.Run();

public sealed record CreateOrder(decimal Total);

public sealed record CancelOrder(string? Reason);

public sealed record SendCancelOrder(string? Endpoint, Guid? OrderId, string? Reason);
