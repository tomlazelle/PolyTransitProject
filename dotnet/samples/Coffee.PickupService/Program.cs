using Coffee.Contracts;
using Coffee.PickupService;
using PolyTransit.Client.Hosting;
using PolyTransit.RabbitMQ.Configuration;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddMessaging(builder.Configuration.GetSection("Messaging"), options =>
{
    options.UseRabbitMq();
    options.AddConsumer<DrinkReady, DrinkReadyConsumer>();
    options.AddPublisher<DrinkDelivered>();
});

await builder.Build().RunAsync();
