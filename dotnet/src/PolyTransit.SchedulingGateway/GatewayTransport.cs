using PolyTransit.AwsSnsSqs;
using PolyTransit.AzureServiceBus;
using PolyTransit.Client.Configuration;
using PolyTransit.RabbitMQ.Configuration;

namespace PolyTransit.SchedulingGateway;

/// <summary>The broker a gateway deployment dispatches to (<c>Gateway:Transport</c>, docs/scheduling-gateway-cloud-design.md). One per deployment; there is no default.</summary>
public enum GatewayTransport { RabbitMq, AzureServiceBus, AwsSnsSqs }

public static class GatewayTransports
{
    /// <summary>The canonical identifiers, as reported by <c>GET /v1/capabilities</c> and recorded in the engine database.</summary>
    public static string Id(this GatewayTransport transport) => transport switch
    {
        GatewayTransport.RabbitMq => "rabbitmq",
        GatewayTransport.AzureServiceBus => "azureservicebus",
        GatewayTransport.AwsSnsSqs => "awssnssqs",
        _ => throw new ArgumentOutOfRangeException(nameof(transport)),
    };

    public static GatewayTransport Parse(string? raw)
    {
        const string accepted = "'rabbitmq', 'azureservicebus' or 'awssnssqs'";
        if (string.IsNullOrWhiteSpace(raw))
            throw new InvalidOperationException($"Gateway:Transport is not set. Use {accepted}: the gateway publishes to exactly one broker. See docs/scheduling-gateway.md.");
        return raw.Trim().ToLowerInvariant() switch
        {
            "rabbitmq" => GatewayTransport.RabbitMq,
            "azureservicebus" => GatewayTransport.AzureServiceBus,
            "awssnssqs" => GatewayTransport.AwsSnsSqs,
            _ => throw new InvalidOperationException($"Gateway:Transport is '{raw}'. Use {accepted}."),
        };
    }

    /// <summary>Selects the transport; its own settings come from the <c>Messaging</c> section as for any service.</summary>
    public static MessagingOptions Use(this MessagingOptions options, GatewayTransport transport) => transport switch
    {
        GatewayTransport.RabbitMq => options.UseRabbitMq(),
        GatewayTransport.AzureServiceBus => options.UseAzureServiceBus(),
        GatewayTransport.AwsSnsSqs => options.UseAwsSnsSqs(),
        _ => throw new ArgumentOutOfRangeException(nameof(transport)),
    };
}
