// The .NET counterpart of python/examples/interop.py for the cross-version run:
//   Cli consume <application-name>   prints READY, then one 'RECEIVED <contract> <orderId> <source>' per message
//   Cli produce <source-name>        publishes one order-submitted and one order-cancelled, prints {"orderId": ...}
// Env: POLYTRANSIT_REGISTRY_URL, POLYTRANSIT_AMQP_URL. The contracts orders.order-submitted:1.0 and orders.order-cancelled:1.0 must be in the registry.
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;

if (args.Length < 2 || args[0] is not ("consume" or "produce"))
{
    Console.Error.WriteLine("usage: consume <application-name> | produce <source-name>");
    return 2;
}

var amqp = new Uri(Environment.GetEnvironmentVariable("POLYTRANSIT_AMQP_URL") ?? "amqp://guest:guest@localhost:5672/");
var builder = Host.CreateApplicationBuilder([]);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddMessaging(options =>
{
    options.ApplicationName = args[1];
    options.UseContractRegistry(Environment.GetEnvironmentVariable("POLYTRANSIT_REGISTRY_URL") ?? "http://localhost:5050");
    options.UseRabbitMq(r =>
    {
        r.Host = amqp.Host;
        r.Port = amqp.Port > 0 ? amqp.Port : 5672;
        var user = amqp.UserInfo.Split(':', 2);
        if (user[0].Length > 0) r.UserName = Uri.UnescapeDataString(user[0]);
        if (user.Length > 1) r.Password = Uri.UnescapeDataString(user[1]);
    });
    if (args[0] == "consume")
    {
        options.AddConsumer<OrderSubmitted, Print<OrderSubmitted>>();
        options.AddConsumer<OrderCancelled, Print<OrderCancelled>>();
    }
    else
    {
        options.AddPublisher<OrderSubmitted>();
        options.AddPublisher<OrderCancelled>();
    }
});

using var host = builder.Build();
await host.StartAsync();
if (args[0] == "consume")
{
    Console.WriteLine("READY");
    await host.WaitForShutdownAsync();
    return 0;
}

var publisher = host.Services.GetRequiredService<IMessagePublisher>();
var orderId = Guid.NewGuid();
await publisher.PublishAsync(new OrderSubmitted(orderId, 19.99m, DateTimeOffset.UtcNow));
await publisher.PublishAsync(new OrderCancelled(orderId, "interop", DateTimeOffset.UtcNow));
Console.WriteLine(JsonSerializer.Serialize(new { orderId }));
await host.StopAsync();
return 0;

[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmitted(Guid OrderId, decimal Total, DateTimeOffset SubmittedAt);

[MessageContract("orders.order-cancelled", Version = "1.0")]
public sealed record OrderCancelled(Guid OrderId, string Reason, DateTimeOffset CancelledAt);

public sealed class Print<T> : IMessageConsumer<T> where T : class
{
    public Task ConsumeAsync(MessageContext<T> context, CancellationToken cancellationToken)
    {
        var orderId = (context.Message as OrderSubmitted)?.OrderId ?? (context.Message as OrderCancelled)!.OrderId;
        Console.WriteLine($"RECEIVED {context.Contract.Name} {orderId} {context.Source}");
        return Task.CompletedTask;
    }
}
