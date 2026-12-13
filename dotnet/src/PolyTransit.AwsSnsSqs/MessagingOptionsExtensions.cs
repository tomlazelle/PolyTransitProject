using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using PolyTransit.Client.Configuration;
using PolyTransit.Transport;

namespace PolyTransit.AwsSnsSqs;

public static class MessagingOptionsExtensions
{
    /// <summary>
    /// Uses AWS SNS and SQS (Standard) as the event transport. Values come from the "AwsSnsSqs" subsection of the Messaging configuration (when present), then <paramref name="configure"/> overrides them.
    /// Commands, request/response, FIFO and scheduling are not supported by this transport.
    /// </summary>
    public static MessagingOptions UseAwsSnsSqs(this MessagingOptions options, Action<AwsSnsSqsOptions>? configure = null)
    {
        var aws = new AwsSnsSqsOptions();
        if (options.Configuration?.GetSection("AwsSnsSqs") is { } section) aws.ReadFrom(section);
        configure?.Invoke(aws);
        aws.Validate();   // fail at configuration time, before any connection

        return options.ConfigureServices(services =>
        {
            services.TryAddSingleton(aws);
            services.TryAddSingleton<AwsSnsSqsTransport>();
            services.TryAddSingleton<IMessageTransport>(sp => sp.GetRequiredService<AwsSnsSqsTransport>());
        });
    }
}
