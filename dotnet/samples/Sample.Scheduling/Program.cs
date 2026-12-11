// Scheduling abstraction demo (docs/adr/008-scheduling-abstraction.md). Runs with no broker and no database:
//   * contracts come from the repository's contracts/ directory (still validated at submission),
//   * the transport prints what it would publish,
//   * the provider is the in-memory FakeScheduleProvider, polled here by a stand-in worker.
// A production provider replaces the fake and its own worker; application code (IMessageScheduler) does not change.
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Hosting;
using PolyTransit.Client.Scheduling;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.ContractRegistry.Client.Models;
using PolyTransit.Contracts;
using PolyTransit.Scheduling;
using PolyTransit.Transport;
using Sample.Contracts;

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);

builder.Services.AddMessaging(options =>
{
    options.ApplicationName = "sample-scheduling";
    options.UseContractRegistry("http://not-used.invalid");   // replaced below by the file-backed registry
    options.AddPublisher<OrderCancelled>();
    options.AddCommandSender<CancelOrderCommand>();
});
builder.Services.Replace(ServiceDescriptor.Singleton<IContractRegistryClient>(new FileContractRegistry(FindContractsDirectory())));
builder.Services.AddSingleton<IMessageTransport, ConsoleTransport>();

builder.Services.AddSingleton<FakeScheduleProvider>();
builder.Services.AddMessageScheduling(sp => sp.GetRequiredService<FakeScheduleProvider>(), o => o.Owner = "sample-scheduling");

using var host = builder.Build();
await host.StartAsync();

var scheduler = host.Services.GetRequiredService<IMessageScheduler>();
var provider = host.Services.GetRequiredService<FakeScheduleProvider>();
var dispatcher = host.Services.GetRequiredService<IScheduledMessageDispatcher>();

var orderId = Guid.NewGuid();
var now = DateTimeOffset.UtcNow;

// An event, due in 1 second.
var reminder = await scheduler.ScheduleEventAsync(
    new OrderCancelled(orderId, "payment window expired", now.AddSeconds(1)), now.AddSeconds(1),
    new ScheduleOptions { IdempotencyKey = $"payment-window:{orderId}" });
Console.WriteLine($"scheduled event   {reminder.Id}  {reminder.Outcome}  due {reminder.DueAtUtc:HH:mm:ss}");

// The same idempotency key and content returns the same schedule instead of a duplicate.
var again = await scheduler.ScheduleEventAsync(
    new OrderCancelled(orderId, "payment window expired", now.AddSeconds(1)), now.AddSeconds(1),
    new ScheduleOptions { IdempotencyKey = $"payment-window:{orderId}" });
Console.WriteLine($"retried create    {again.Id}  {again.Outcome}");

// A command to one endpoint, due in 2 seconds, then rescheduled to 1 second.
var command = await scheduler.ScheduleCommandAsync("billing", new CancelOrderCommand(orderId, "cleanup"), now.AddSeconds(2));
var moved = await scheduler.RescheduleAsync(command.Id, now.AddSeconds(1));
Console.WriteLine($"scheduled command {command.Id}  rescheduled: {moved.Outcome}");

// A third schedule that is cancelled before it is due: it is never published.
var cancelled = await scheduler.ScheduleEventAsync(new OrderCancelled(Guid.NewGuid(), "not needed", now), now.AddSeconds(1));
Console.WriteLine($"cancel            {cancelled.Id}  {await scheduler.CancelAsync(cancelled.Id)}");

// Stand-in worker: a real provider runs its own. Nothing is published before its due time.
while ((await scheduler.GetStatusAsync(reminder.Id))!.Status != ScheduleStatus.Dispatched
       || (await scheduler.GetStatusAsync(command.Id))!.Status != ScheduleStatus.Dispatched)
{
    await provider.RunDueAsync(dispatcher);
    await Task.Delay(100);
}

foreach (var id in new[] { reminder.Id, command.Id, cancelled.Id })
{
    var info = (await scheduler.GetStatusAsync(id))!;
    Console.WriteLine($"status            {id}  {info.Status}");
}
await host.StopAsync();

static string FindContractsDirectory()
{
    for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        if (Directory.Exists(Path.Combine(dir.FullName, "contracts", "orders"))) return Path.Combine(dir.FullName, "contracts");
    throw new DirectoryNotFoundException("Run this sample from inside the repository: contracts/ was not found.");
}

/// <summary>Serves contracts from <c>contracts/&lt;domain&gt;/&lt;name&gt;/&lt;version&gt;.json</c> so the sample validates for real without a registry.</summary>
sealed class FileContractRegistry(string root) : IContractRegistryClient
{
    public Task<RegistryContract?> GetContractAsync(ContractIdentity identity, CancellationToken cancellationToken)
    {
        var dot = identity.Name.IndexOf('.');
        var path = Path.Combine(root, identity.Name[..dot], identity.Name[(dot + 1)..], identity.Version + ".json");
        if (!File.Exists(path)) return Task.FromResult<RegistryContract?>(null);
        using var doc = JsonDocument.Parse(File.ReadAllText(path));
        return Task.FromResult<RegistryContract?>(new RegistryContract(identity, "json-schema", "2020-12", doc.RootElement.Clone(), "sha256:sample"));
    }
}

/// <summary>Prints each message instead of sending it to a broker.</summary>
sealed class ConsoleTransport : ICommandTransport
{
    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task PublishAsync(OutboundTransportMessage message, CancellationToken cancellationToken)
    {
        var target = message.Endpoint is null ? "event" : $"command -> {message.Endpoint}";
        Console.WriteLine($"PUBLISHED         {message.ContractName} ({target}) at {DateTimeOffset.UtcNow:HH:mm:ss}");
        return Task.CompletedTask;
    }
}
