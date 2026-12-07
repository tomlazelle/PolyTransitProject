using PolyTransit.Client.Runtime;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace PolyTransit.Client.Hosting;

/// <summary>
/// Readiness: Healthy only in <see cref="MessagingRuntimeState.Ready"/>, which is reached only after required contracts
/// are loaded, validators compiled, the transport connected and consumer topology started.
/// </summary>
public sealed class MessagingHealthCheck(MessagingRuntime runtime, IMessageTransport? transport = null) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var state = runtime.State;
        var data = new Dictionary<string, object>
        {
            ["state"] = state.ToString(),
            ["contracts"] = runtime.LoadedContractCount,
        };

        return Task.FromResult(state switch
        {
            MessagingRuntimeState.Ready when transport is ITransportStatus { IsConnected: false } =>
                HealthCheckResult.Unhealthy("Messaging runtime is ready but the broker connection is down (recovering).", data: data),
            MessagingRuntimeState.Ready => HealthCheckResult.Healthy("Messaging runtime is ready.", data),
            MessagingRuntimeState.Faulted => HealthCheckResult.Unhealthy(
                $"Messaging runtime is faulted: {runtime.FailureMessage}", data: data),
            _ => HealthCheckResult.Unhealthy($"Messaging runtime is {state}.", data: data),
        });
    }
}

public static class HealthChecksBuilderExtensions
{
    public static IHealthChecksBuilder AddMessaging(
        this IHealthChecksBuilder builder, string name = "messaging", IEnumerable<string>? tags = null) =>
        builder.AddCheck<MessagingHealthCheck>(name, failureStatus: null, tags: tags ?? ["ready"]);
}
