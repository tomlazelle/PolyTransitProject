using Coffee.Contracts;
using PolyTransit.Consumers;
using PolyTransit.Publishing;

namespace Coffee.OrderService;

/// <summary>
/// Everything that happens to an order after it is placed. A payment turns into one drink request per cup; every other event
/// just updates the order's timeline.
/// </summary>
public sealed class OrderEventsConsumer(OrderBoard board, IMessagePublisher publisher, ILogger<OrderEventsConsumer> logger) :
    IMessageConsumer<PaymentCaptured>,
    IMessageConsumer<PaymentDeclined>,
    IMessageConsumer<DrinkStarted>,
    IMessageConsumer<DrinkReady>,
    IMessageConsumer<DrinkDelivered>
{
    public async Task ConsumeAsync(MessageContext<PaymentCaptured> context, CancellationToken cancellationToken)
    {
        var paid = context.Message;
        if (board.Find(paid.OrderId) is not { } order) { Unknown(paid.OrderId); return; }
        order.Record("payment-captured", $"{paid.Amount:0.00} captured by {context.Source}", o => o.MarkPaid());

        foreach (var item in order.Items)
        {
            var drinkId = Guid.NewGuid();
            order.Record("drink-requested", $"{item.Size} {item.Drink}", o => o.SetDrink(drinkId, "requested"));
            await publisher.PublishAsync(new DrinkRequested(
                order.OrderId, drinkId, order.CustomerName, item.Drink, item.Size, item.Milk, item.ExtraShots, DateTimeOffset.UtcNow),
                cancellationToken);
        }
    }

    public Task ConsumeAsync(MessageContext<PaymentDeclined> context, CancellationToken cancellationToken) =>
        Apply(context.Message.OrderId, "payment-declined", $"{context.Message.Reason} ({context.Source})", o => o.MarkDeclined());

    public Task ConsumeAsync(MessageContext<DrinkStarted> context, CancellationToken cancellationToken) =>
        Apply(context.Message.OrderId, "drink-started", $"{context.Message.BaristaName} started a drink",
            o => o.SetDrink(context.Message.DrinkId, "started"));

    public Task ConsumeAsync(MessageContext<DrinkReady> context, CancellationToken cancellationToken) =>
        Apply(context.Message.OrderId, "drink-ready", "drink is ready", o => o.SetDrink(context.Message.DrinkId, "ready"));

    public Task ConsumeAsync(MessageContext<DrinkDelivered> context, CancellationToken cancellationToken) =>
        Apply(context.Message.OrderId, "drink-delivered", $"handed over by {context.Source}",
            o => o.SetDrink(context.Message.DrinkId, "delivered"));

    private Task Apply(Guid orderId, string @event, string detail, Action<OrderState> update)
    {
        if (board.Find(orderId) is { } order) order.Record(@event, detail, update);
        else Unknown(orderId);
        return Task.CompletedTask;
    }

    private void Unknown(Guid orderId) =>
        logger.LogWarning("Event for unknown order {OrderId} (this in-memory sample forgets orders on restart)", orderId);
}
