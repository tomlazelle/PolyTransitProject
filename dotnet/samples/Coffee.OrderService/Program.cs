using Coffee.Contracts;
using Coffee.OrderService;
using PolyTransit.Client.Hosting;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Transport;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton<OrderBoard>();
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddPublisher<OrderPlaced>();
    options.AddPublisher<DrinkRequested>();
    options.AddConsumer<PaymentCaptured, OrderEventsConsumer>();
    options.AddConsumer<PaymentDeclined, OrderEventsConsumer>();
    options.AddConsumer<DrinkStarted, OrderEventsConsumer>();
    options.AddConsumer<DrinkReady, OrderEventsConsumer>();
    options.AddConsumer<DrinkDelivered, OrderEventsConsumer>();
});
builder.Services.AddHealthChecks().AddMessaging();

var app = builder.Build();
app.MapHealthChecks("/health/ready");

// POST /orders {"customerName":"Ada","paymentToken":"tok_visa","items":[{"drink":"latte","size":"grande","milk":"oat","extraShots":1}]}
//   -> 202 with the order id; the order then flows through payment, barista and pickup services.
//   -> 422 if the contract rejects it (e.g. size "gigantic"): nothing is published.
app.MapPost("/orders", async (PlaceOrder request, OrderBoard board, IMessagePublisher publisher, CancellationToken ct) =>
{
    var items = (request.Items ?? []).Select(i => new DrinkItem(i.Drink ?? "", i.Size ?? "", i.Milk ?? "none", i.ExtraShots)).ToList();
    var placed = new OrderPlaced(Guid.NewGuid(), request.CustomerName ?? "", items, request.PaymentToken ?? "", Pricing.Total(items), DateTimeOffset.UtcNow);
    var order = new OrderState(placed.OrderId, placed.CustomerName, items, placed.Total);
    board.Add(order);
    try
    {
        order.Record("order-placed", $"{items.Count} drink(s), total {placed.Total:0.00}");
        await publisher.PublishAsync(placed, ct);
        return Results.Accepted($"/orders/{placed.OrderId}", new { orderId = placed.OrderId, total = placed.Total });
    }
    catch (ContractValidationException ex)
    {
        board.Remove(placed.OrderId);
        return Results.UnprocessableEntity(new
        {
            contract = ex.Contract.ToString(),
            errors = ex.Errors.Select(e => new { e.Path, e.Message }),
        });
    }
    catch (TransportUnavailableException ex)
    {
        board.Remove(placed.OrderId);
        return Results.Problem(ex.Message, statusCode: StatusCodes.Status503ServiceUnavailable);
    }
});

// GET /orders/{id} -> status (placed, paid, declined, preparing, ready, completed), per-drink state and the event timeline
app.MapGet("/orders/{orderId:guid}", (Guid orderId, OrderBoard board) =>
    board.Find(orderId) is { } order ? Results.Ok(order.Snapshot()) : Results.NotFound());

app.Run();

public sealed record PlaceOrder(string? CustomerName, string? PaymentToken, List<PlaceItem>? Items);

public sealed record PlaceItem(string? Drink, string? Size, string? Milk, int ExtraShots);
