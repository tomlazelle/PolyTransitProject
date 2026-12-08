using Coffee.Contracts;
using PolyTransit.Consumers;
using PolyTransit.Publishing;

namespace Coffee.PickupService;

/// <summary>The pickup counter: a finished drink is handed to the customer.</summary>
public sealed class DrinkReadyConsumer(IMessagePublisher publisher, ILogger<DrinkReadyConsumer> logger) : IMessageConsumer<DrinkReady>
{
    public async Task ConsumeAsync(MessageContext<DrinkReady> context, CancellationToken cancellationToken)
    {
        var ready = context.Message;
        await publisher.PublishAsync(new DrinkDelivered(ready.OrderId, ready.DrinkId, DateTimeOffset.UtcNow), cancellationToken);
        logger.LogInformation("Delivered drink {DrinkId} for order {OrderId}", ready.DrinkId, ready.OrderId);
    }
}
