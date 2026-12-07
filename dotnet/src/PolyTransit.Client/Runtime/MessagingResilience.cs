using PolyTransit.Client.Configuration;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Transport;
using Microsoft.Extensions.Logging;
using Polly;
using Polly.Retry;

namespace PolyTransit.Client.Runtime;

/// <summary>
/// Startup resilience, built on Polly. The runtime asks the DI-registered <c>ResiliencePipelineProvider&lt;string&gt;</c>
/// for the pipeline <see cref="StartupPipelineKey"/>; when an application has not registered one, a default is built from
/// <see cref="MessagingOptions.StartupRetryTimeout"/>. To customize (policy, telemetry, Microsoft.Extensions.Resilience
/// enrichment), register your own: <c>services.AddResiliencePipeline(MessagingResilience.StartupPipelineKey, b =&gt; ...)</c>
/// and use <see cref="IsTransientStartupFailure"/> as the retry predicate.
/// </summary>
public static class MessagingResilience
{
    /// <summary>Key of the pipeline wrapped around each startup dependency call (registry fetch, broker connect).</summary>
    public const string StartupPipelineKey = "polytransit-startup";

    /// <summary>True for "the dependency is not reachable yet" failures. Anything else is permanent and must not be retried.</summary>
    public static bool IsTransientStartupFailure(Exception exception) =>
        exception is ContractRegistryUnavailableException or TransportUnavailableException;

    internal static ResiliencePipeline CreateDefaultStartupPipeline(MessagingOptions options, ILogger logger)
    {
        if (options.StartupRetryTimeout <= TimeSpan.Zero) return ResiliencePipeline.Empty;   // fail fast (the default)

        return new ResiliencePipelineBuilder()
            // Outer: one total window for every attempt and every wait between them.
            .AddTimeout(options.StartupRetryTimeout)
            // Inner: exponential backoff with jitter, only for "not reachable yet".
            .AddRetry(new RetryStrategyOptions
            {
                ShouldHandle = new PredicateBuilder().Handle<Exception>(IsTransientStartupFailure),
                MaxRetryAttempts = int.MaxValue,           // the timeout above is the real bound
                BackoffType = DelayBackoffType.Exponential,
                UseJitter = true,
                Delay = TimeSpan.FromMilliseconds(250),
                MaxDelay = TimeSpan.FromSeconds(2),
                OnRetry = args =>
                {
                    logger.LogWarning("A startup dependency is not available yet (attempt {Attempt}); retrying in {Delay}: {Reason}",
                        args.AttemptNumber + 1, args.RetryDelay, args.Outcome.Exception?.Message);
                    return default;
                },
            })
            .Build();
    }
}
