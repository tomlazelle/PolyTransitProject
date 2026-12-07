using PolyTransit.Client.Runtime;
using Microsoft.Extensions.Hosting;

namespace PolyTransit.Client.Hosting;

/// <summary>Drives the async lifecycle of the singleton runtime. A start failure fails host startup.</summary>
public sealed class MessagingHostedService(MessagingRuntime runtime) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) => runtime.StartAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => runtime.StopAsync(cancellationToken);
}
