using PolyTransit.Consumers;
using Sample.Contracts;

namespace Sample.Consumer;

public sealed class OrderSubmittedConsumer(ILogger<OrderSubmittedConsumer> logger) : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken cancellationToken)
    {
        // Only ids and the contract are logged; payloads are never logged by default.
        logger.LogInformation(
            "Received order {OrderId} message {MessageId} ({Contract}) from {Source}",
            context.Message.OrderId, context.MessageId, context.Contract, context.Source);
        return Task.CompletedTask;
    }
}
