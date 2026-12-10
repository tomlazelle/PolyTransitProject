using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Hosting;
using PolyTransit.Consumers;
using PolyTransit.Contracts;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;

namespace PolyTransit.IntegrationTests;

[MessageContract("scratch.free-form", Version = "1.0")]
public sealed record FreeForm(string Anything, int[] Numbers);

public sealed class FreeFormSink { public ConcurrentQueue<FreeForm> Got { get; } = new(); }

public sealed class FreeFormConsumer(FreeFormSink sink) : IMessageConsumer<FreeForm>
{
    public Task ConsumeAsync(MessageContext<FreeForm> context, CancellationToken ct)
    {
        sink.Got.Enqueue(context.Message);
        return Task.CompletedTask;
    }
}

/// <summary>PT-512: with the explicit opt-in a contract needs no registration and no registry; the message still goes through the broker.</summary>
[Collection("rabbit")]
public class UnvalidatedPubSubTests(RabbitMqFixture rabbit)
{
    [Fact]
    public async Task Publish_and_consume_work_with_no_registered_contract_and_no_registry_url()
    {
        var sink = new FreeFormSink();
        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l => l.SetMinimumLevel(LogLevel.Warning))
            .ConfigureServices(s =>
            {
                s.AddSingleton(sink);
                s.AddMessaging(o =>
                {
                    o.ApplicationName = $"unvalidated-{Guid.NewGuid():N}"[..24];
                    o.UseRabbitMq(rabbit.Configure);                       // no UseContractRegistry at all
                    o.AddPublisher<FreeForm>().AddConsumer<FreeForm, FreeFormConsumer>().AllowUnvalidated<FreeForm>();
                });
            }).Build();
        await host.StartAsync();
        try
        {
            await host.Services.GetRequiredService<IMessagePublisher>().PublishAsync(new FreeForm("hello", [1, 2]));
            for (var i = 0; i < 200 && sink.Got.IsEmpty; i++) await Task.Delay(50);
        }
        finally { await host.StopAsync(); }

        var got = Assert.Single(sink.Got);
        Assert.Equal("hello", got.Anything);
        Assert.Equal([1, 2], got.Numbers);
    }
}
