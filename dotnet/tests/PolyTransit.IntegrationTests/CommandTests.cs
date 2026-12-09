using System.Collections.Concurrent;
using PolyTransit.Client.Configuration;
using PolyTransit.Consumers;
using PolyTransit.Publishing;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

public sealed class CommandHandled : IMessageConsumer<OrderSubmitted>
{
    public static readonly ConcurrentBag<(Guid MessageId, string? Correlation, string Source)> Seen = [];

    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken cancellationToken)
    {
        Seen.Add((context.MessageId, context.CorrelationId, context.Source));
        return Task.CompletedTask;
    }
}

/// <summary>Commands over a real broker: one worker per command, independent event subscribers, a missing endpoint is an error (docs/commands.md).</summary>
[Collection("rabbit")]
public class CommandTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>
{
    [Fact]
    public async Task A_command_goes_to_exactly_one_worker_of_the_endpoint_and_not_to_event_subscribers()
    {
        CommandHandled.Seen.Clear();
        var endpoint = $"billing-{Guid.NewGuid():N}"[..20];
        Action<MessagingOptions> handle = o => o.AddCommandHandler<OrderSubmitted, CommandHandled>();
        await using var worker1 = await TestApp.StartAsync(registry, rabbit, "w1", handle, name: endpoint);
        await using var worker2 = await TestApp.StartAsync(registry, rabbit, "w2", handle, name: endpoint);   // a second worker, same endpoint
        await using var watcher = await TestApp.StartAsync(registry, rabbit, "watcher", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var sender = await TestApp.StartAsync(registry, rabbit, "sender", o => o.AddCommandSender<OrderSubmitted>());
        var commands = sender.Services.GetRequiredService<ICommandSender>();

        for (var i = 0; i < 10; i++)
            await commands.SendAsync(endpoint, new OrderSubmitted(Guid.NewGuid(), 10m, DateTimeOffset.UtcNow),
                new PublishOptions { CorrelationId = "order-42" });

        Assert.True(await Raw.UntilAsync(() => CommandHandled.Seen.Count >= 10, TimeSpan.FromSeconds(15)));
        await Task.Delay(500);
        Assert.Equal(10, CommandHandled.Seen.Count);                                    // each command processed once across both workers
        Assert.Equal(10, CommandHandled.Seen.Select(s => s.MessageId).Distinct().Count());
        Assert.All(CommandHandled.Seen, s =>
        {
            Assert.Equal("order-42", s.Correlation);
            Assert.Equal(sender.Name, s.Source);
        });
        Assert.Empty(watcher.Received.Messages);                                        // a separate event subscriber is independent
    }

    [Fact]
    public async Task A_command_to_an_endpoint_that_does_not_exist_is_always_an_error()
    {
        await using var sender = await TestApp.StartAsync(registry, rabbit, "sender", o => o.AddCommandSender<OrderSubmitted>());
        var ex = await Assert.ThrowsAsync<EndpointNotFoundException>(() =>
            sender.Services.GetRequiredService<ICommandSender>().SendAsync(
                $"nobody-{Guid.NewGuid():N}"[..20], new OrderSubmitted(Guid.NewGuid(), 1m, DateTimeOffset.UtcNow)));
        Assert.IsAssignableFrom<UnroutableMessageException>(ex);
        Assert.Contains("does not exist", ex.Message);
    }
}
