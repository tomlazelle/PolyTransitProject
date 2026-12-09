using PolyTransit.Consumers;
using Sample.Contracts;

namespace Sample.Consumer;

/// <summary>Handles the cancel-order command sent to this application's endpoint; one worker per command (docs/commands.md).</summary>
public sealed class CancelOrderHandler(ILogger<CancelOrderHandler> logger) : IMessageConsumer<CancelOrderCommand>
{
    public Task ConsumeAsync(MessageContext<CancelOrderCommand> context, CancellationToken cancellationToken)
    {
        logger.LogInformation("Command cancel-order {OrderId} ({MessageId}, {Contract}) from {Source}",
            context.Message.OrderId, context.MessageId, context.Contract, context.Source);
        return Task.CompletedTask;
    }
}
