using PolyTransit.Consumers;
using Sample.Contracts;

namespace Sample.Consumer;

public sealed class OrderCancelledConsumer(ILogger<OrderCancelledConsumer> logger) : IMessageConsumer<OrderCancelled>
{
    public Task ConsumeAsync(MessageContext<OrderCancelled> context, CancellationToken cancellationToken)
    {
        logger.LogInformation(
            "Order {OrderId} cancelled (message {MessageId}, {Contract}) from {Source}",
            context.Message.OrderId, context.MessageId, context.Contract, context.Source);
        return Task.CompletedTask;
    }
}
