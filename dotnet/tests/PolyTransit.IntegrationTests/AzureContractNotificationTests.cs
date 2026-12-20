using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Runtime;
using PolyTransit.ContractRegistry.Api.Persistence;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Contracts;
using PolyTransit.Transport;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// The .NET Azure listener against the Service Bus emulator and a real (in-process) registry that announces to the same topic. The emulator has no management API, so the listener
/// uses the pre-created subscription named in <c>NotificationSubscription</c>. The per-instance subscription (created and deleted through the management API) is NOT exercised here: it
/// needs a real namespace (#295).
/// </summary>
public class AzureContractNotificationTests(NotificationServiceBusFixture bus) : IClassFixture<NotificationServiceBusFixture>
{
    private sealed class Registry(string connection) : WebApplicationFactory<Program>
    {
        protected override void ConfigureWebHost(IWebHostBuilder builder)
        {
            builder.ConfigureAppConfiguration((_, c) => c.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Auth:Mode"] = "Disabled", ["Notifications:Transport"] = "azureservicebus", ["Notifications:AzureServiceBus:ConnectionString"] = connection,
            }));
            builder.ConfigureServices(s =>
            {
                s.RemoveAll<IContractRepository>();
                s.AddSingleton<IContractRepository, InMemoryContractRepository>();
            });
        }
    }

    private static async Task<string> RegisterAsync(HttpClient http, string version)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "..", "..", "contracts", "orders", "order-submitted", "1.0.json");
        var json = (await File.ReadAllTextAsync(Path.GetFullPath(path))).Replace("order-submitted:1.0", $"order-submitted:{version}");
        var response = await http.PostAsJsonAsync("/contracts", new
        {
            name = "orders.order-submitted", version, schemaType = "json-schema", schemaVersion = "2020-12", schema = JsonDocument.Parse(json).RootElement,
        });
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("hash").GetString()!;
    }

    private static async Task<bool> UntilAsync(Func<bool> condition)
    {
        for (var i = 0; i < 400; i++)
        {
            if (condition()) return true;
            await Task.Delay(50);
        }
        return false;
    }

    private IHost Build(Registry registry, Action<MessagingOptions> configure, Action<AzureServiceBusOptions>? tune = null) =>
        Microsoft.Extensions.Hosting.Host.CreateDefaultBuilder()
            .ConfigureLogging(l => l.SetMinimumLevel(LogLevel.Warning))
            .ConfigureServices(s =>
            {
                s.AddSingleton(new Received());
                s.AddMessaging(o =>
                {
                    o.ApplicationName = NotificationServiceBusFixture.ConsumerApplication;
                    o.UseContractRegistry("http://registry");
                    o.UseAzureServiceBus(a =>
                    {
                        a.ConnectionString = bus.ConnectionString;
                        a.UseManagementApi = false;   // the emulator has none
                        a.NotificationSubscription = NotificationServiceBusFixture.Subscription;
                        tune?.Invoke(a);
                    });
                    configure(o);
                });
                s.AddSingleton<IContractRegistryClient>(new HttpContractRegistryClient(registry.CreateClient()));
            })
            .Build();

    [Fact]
    public async Task A_version_published_after_startup_is_loaded_from_the_announcement_without_a_restart()
    {
        using var registry = new Registry(bus.ConnectionString);
        await RegisterAsync(registry.CreateClient(), "1.0");
        using var host = Build(registry, o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().AcceptContractVersions<OrderSubmitted>("1.1").RefreshContractsOnAzureNotification());
        await host.StartAsync();
        try
        {
            var runtime = host.Services.GetRequiredService<MessagingRuntime>();
            var v11 = new ContractIdentity("orders.order-submitted", "1.1");
            Assert.False(runtime.Contracts.TryGet(v11, out _));
            Assert.True(host.Services.GetRequiredService<AzureServiceBusTransport>().Capabilities.HasFlag(TransportCapabilities.ContractNotifications));

            var hash = await RegisterAsync(registry.CreateClient(), "1.1");
            Assert.True(await UntilAsync(() => runtime.Contracts.TryGet(v11, out var d) && d.Hash == hash), "the announced version was not loaded");
        }
        finally { await host.StopAsync(); }
    }

    [Fact]
    public async Task Without_a_listener_the_transport_does_not_claim_the_capability()
    {
        using var registry = new Registry(bus.ConnectionString);
        await RegisterAsync(registry.CreateClient(), "1.0");
        using var host = Build(registry, o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await host.StartAsync();
        try { Assert.False(host.Services.GetRequiredService<AzureServiceBusTransport>().Capabilities.HasFlag(TransportCapabilities.ContractNotifications)); }
        finally { await host.StopAsync(); }
    }

    [Fact]
    public async Task A_subscription_that_does_not_exist_stops_startup_and_names_it()
    {
        using var registry = new Registry(bus.ConnectionString);
        await RegisterAsync(registry.CreateClient(), "1.0");
        using var host = Build(registry, o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().RefreshContractsOnAzureNotification(), a => a.NotificationSubscription = "no-such-subscription");
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync());
        Assert.Contains("no-such-subscription", Flatten(ex), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Without_a_named_subscription_and_without_create_rights_startup_says_what_is_needed()
    {
        using var registry = new Registry(bus.ConnectionString);
        await RegisterAsync(registry.CreateClient(), "1.0");
        using var host = Build(registry, o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>().RefreshContractsOnAzureNotification(), a => a.NotificationSubscription = null);
        var ex = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync());
        var text = Flatten(ex);
        Assert.Contains("NotificationSubscription", text);
        Assert.Contains("CreateIfMissing", text);
    }

    private static string Flatten(Exception ex) => ex.ToString();
}
