namespace PolyTransit.Scheduling.Gateway;

/// <summary>Settings of <see cref="GatewayMessageScheduler"/> (docs/scheduling-gateway.md).</summary>
public sealed class GatewaySchedulingOptions
{
    /// <summary>The gateway's base address, for example <c>https://scheduling.internal</c>. Required.</summary>
    public string? BaseUrl { get; set; }

    /// <summary>A static bearer token. Prefer <see cref="TokenProvider"/> so a rotated token is picked up. Never logged or put in an exception.</summary>
    public string? Token { get; set; }

    /// <summary>Asked before every request; wins over <see cref="Token"/>.</summary>
    public Func<CancellationToken, ValueTask<string?>>? TokenProvider { get; set; }

    /// <summary>
    /// The transport of the adapter your application uses (<c>rabbitmq</c>, <c>azureservicebus</c> or <c>awssnssqs</c>). When the gateway reports another one, start is refused with
    /// <see cref="SchedulerTransportMismatchException"/>; a gateway that reports none (an older one) is accepted. Null: no check.
    /// </summary>
    public string? ExpectedTransport { get; set; }

    /// <summary>Bounds each request. Default 10 seconds.</summary>
    public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(10);

    internal void Validate()
    {
        if (!Uri.TryCreate(BaseUrl, UriKind.Absolute, out var uri) || uri.Scheme is not ("http" or "https"))
            throw new InvalidOperationException("GatewaySchedulingOptions.BaseUrl must be an absolute http(s) URL.");
        if (Timeout <= TimeSpan.Zero) throw new InvalidOperationException("GatewaySchedulingOptions.Timeout must be positive.");
    }
}
