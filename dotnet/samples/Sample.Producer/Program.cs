using PolyTransit.Client.Hosting;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Transport;
using Sample.Contracts;

var builder = WebApplication.CreateBuilder(args);

// Reads Messaging:ApplicationName, Messaging:ContractRegistry:BaseUrl and Messaging:RabbitMq:* (env vars override).
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderSubmitted>();
    options.AddPublisher<OrderCancelled>();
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

app.Run();

public sealed record CreateOrder(decimal Total);

public sealed record CancelOrder(string? Reason);
