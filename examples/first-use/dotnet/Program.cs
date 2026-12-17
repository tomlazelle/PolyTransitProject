using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;

// The contract is registered in the Contract Registry (the shared first-use fixture seeds orders.order-submitted:1.0).
// The record only has to match it; the registry holds the truth.
var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddSingleton<Seen>();
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq(r =>
    {
        r.Host = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "127.0.0.1";
        r.Port = int.Parse(Environment.GetEnvironmentVariable("RABBITMQ_PORT") ?? "5672");
        r.UserName = "guest";
        r.Password = "guest";
    });
    options.AddPublisher<OrderSubmitted>();
    options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
});

using var host = builder.Build();
await host.StartAsync();
var seen = host.Services.GetRequiredService<Seen>();
var publisher = host.Services.GetRequiredService<IMessagePublisher>();
var failed = false;

// 1. A valid message: the publish returns once the BROKER has confirmed it. That is not the same as "a consumer processed it".
// The consumer's queue may still be binding right after startup, so a message that nobody consumed is sent again (up to 3 times, a new order each).
var consumedOk = false;
for (var attempt = 1; attempt <= 3 && !consumedOk; attempt++)
{
    var order = new OrderSubmitted(Guid.NewGuid(), 42.50m, DateTimeOffset.UtcNow);
    await publisher.PublishAsync(order);
    Console.WriteLine($"PUBLISHED order {order.OrderId} (the broker confirmed the publish)");
    var done = await Task.WhenAny(seen.Received.Task, Task.Delay(TimeSpan.FromSeconds(10)));
    if (done == seen.Received.Task)
    {
        Console.WriteLine($"CONSUMED order {seen.Received.Task.Result} (the consumer processed it)");
        consumedOk = true;
    }
}
if (!consumedOk)
{
    Console.WriteLine("FAIL: the consumer did not process a message");
    failed = true;
}

// 2. A message that breaks the contract (a negative total) is refused BEFORE anything is sent.
try
{
    await publisher.PublishAsync(new OrderSubmitted(Guid.NewGuid(), -5m, DateTimeOffset.UtcNow));
    Console.WriteLine("FAIL: an invalid message was accepted");
    failed = true;
}
catch (ContractValidationException e)
{
    Console.WriteLine($"REFUSED invalid message before sending: {e.Errors.Count} contract error(s)");
}

await host.StopAsync();
return failed ? 1 : 0;

[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);

public sealed class Seen { public TaskCompletionSource<Guid> Received { get; } = new(); }

public sealed class OrderSubmittedConsumer(Seen seen) : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct)
    {
        seen.Received.TrySetResult(context.Message.OrderId);
        return Task.CompletedTask;
    }
}
