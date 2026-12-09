using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;
using Sample.Consumer;
using Sample.Contracts;

var builder = Host.CreateApplicationBuilder(args);

// Reads Messaging:ApplicationName, Messaging:ContractRegistry:BaseUrl and Messaging:RabbitMq:* (env vars override).
builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>();
    options.AddConsumer<OrderCancelled, OrderCancelledConsumer>();
    options.AddCommandHandler<CancelOrderCommand, CancelOrderHandler>();
});

await builder.Build().RunAsync();
