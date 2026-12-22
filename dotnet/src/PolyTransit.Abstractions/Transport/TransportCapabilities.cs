namespace PolyTransit.Transport;

/// <summary>
/// What a transport can do, as far as the framework needs to know (ADR 015). The framework asks before it relies on a feature and refuses deterministically
/// (at startup, or at the call) when the answer is no; it never degrades silently (a command is never fanned out as an event, a delayed message is never delivered at once).
/// </summary>
[Flags]
public enum TransportCapabilities
{
    None = 0,

    /// <summary>Publishes events to every interested application (every <see cref="IMessageTransport"/>).</summary>
    Events = 1,

    /// <summary>Delivers messages to endpoints (<see cref="IConsumerTransport"/>).</summary>
    Consuming = 2,

    /// <summary>Point-to-point commands to one named endpoint (<see cref="ICommandTransport"/>).</summary>
    Commands = 4,

    /// <summary>Request/response with a private reply address (<see cref="IRequestTransport"/>).</summary>
    RequestReply = 8,

    /// <summary>Can create the route of an event contract on demand, for processes that never declared it (<see cref="IEventRouteTransport"/>).</summary>
    EventRouteProvisioning = 16,

    /// <summary>The broker can hold a message and deliver it later (native scheduled/delayed delivery). Declared only; nothing is emulated.</summary>
    DelayedDelivery = 32,

    /// <summary>A publish to a destination nobody consumes from is reported (<see cref="UnroutableMessageException"/>) instead of being silently dropped.</summary>
    UnroutableDetection = 64,

    /// <summary>The adapter may create its broker resources (topics, queues, subscriptions) idempotently: <see cref="TransportProvisioningMode.CreateIfMissing"/>.</summary>
    CreatesResources = 128,

    /// <summary>The adapter can run against resources an administrator created, with no create permission: <see cref="TransportProvisioningMode.VerifyExisting"/>.</summary>
    PreprovisionedResources = 256,

    /// <summary>The adapter can list failed (dead-lettered or parked) messages without removing them (docs/failed-messages-design.md).</summary>
    FailedMessageInspect = 512,

    /// <summary>The adapter can count failed messages per entity.</summary>
    FailedMessageCount = 1024,

    /// <summary>The adapter can re-enqueue failed messages to their source and settle the originals.</summary>
    FailedMessageReplay = 2048,

    /// <summary>Reserved. No transport implements purging failed messages; it is never set.</summary>
    FailedMessagePurge = 4096,

    /// <summary>The cloud adapter listens for the registry's contract-published notifications (docs/contract-notifications-cloud-design.md). Declared only while a listener is configured; the RabbitMQ listener belongs to the runtime and does not declare it.</summary>
    ContractNotifications = 8192,
}

/// <summary>
/// Optional on a transport: names the adapter and declares what it supports. The capabilities backed by an interface (<see cref="TransportCapabilities.Consuming"/>,
/// <see cref="TransportCapabilities.Commands"/>, <see cref="TransportCapabilities.RequestReply"/>, <see cref="TransportCapabilities.EventRouteProvisioning"/>) are derived from the
/// interfaces and need not be declared; declaring one the transport does not implement is an error. The rest can only be declared.
/// A transport without this interface keeps working: its capabilities are inferred from the interfaces it implements.
/// </summary>
public interface ITransportCapabilities
{
    /// <summary>A short stable adapter name for diagnostics ("rabbitmq", "azure-service-bus", "aws-sns-sqs").</summary>
    string Provider { get; }

    TransportCapabilities Capabilities { get; }
}

/// <summary>
/// Optional: an adapter that knows the broker entity names. A span's <c>messaging.destination.name</c> is then the real topic, queue or exchange; a transport
/// without it reports the RabbitMQ names (<c>message.&lt;contract&gt;</c>, <c>&lt;endpoint&gt;.&lt;contract&gt;._command</c>).
/// </summary>
public interface ITransportDestinations
{
    /// <summary>The entity an event of <paramref name="contractName"/> is published to (a topic).</summary>
    string EventDestination(string contractName);

    /// <summary>The queue a command of <paramref name="contractName"/> for <paramref name="endpoint"/> is sent to.</summary>
    string CommandDestination(string endpoint, string contractName);
}

/// <summary>How an adapter treats the broker resources it needs. Chosen by configuration; an adapter that cannot honour the mode refuses it.</summary>
public enum TransportProvisioningMode
{
    /// <summary>Create missing resources idempotently; fail with <see cref="TopologyConflictException"/> (or an adapter equivalent) when an existing one is incompatible. Needs create permission.</summary>
    CreateIfMissing,

    /// <summary>Never create anything: check that every resource exists and is usable, and fail at startup with <see cref="TransportResourceMissingException"/> naming it. Needs no create permission.</summary>
    VerifyExisting,
}

/// <summary>A resource the adapter needs does not exist (or cannot be accessed) and it was told not to create it, or could not. The message names the resource and what is missing.</summary>
public sealed class TransportResourceMissingException(string resource, string message, Exception? inner = null) : Exception(message, inner)
{
    public string Resource { get; } = resource;
}

/// <summary>A feature the configured transport does not support was used. Raised at configuration/startup or at the call, never after a silent downgrade.</summary>
public sealed class UnsupportedTransportCapabilityException(string provider, TransportCapabilities capability, string message) : InvalidOperationException(message)
{
    public string Provider { get; } = provider;

    public TransportCapabilities Capability { get; } = capability;
}

public static class TransportCapabilityExtensions
{
    private const TransportCapabilities InterfaceBacked =
        TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply | TransportCapabilities.EventRouteProvisioning;

    /// <summary>The adapter name: declared, or the type name.</summary>
    public static string ProviderName(this IMessageTransport transport) =>
        transport is ITransportCapabilities { Provider.Length: > 0 } declared ? declared.Provider : transport.GetType().Name;

    /// <summary>
    /// The transport's capabilities: <see cref="TransportCapabilities.Events"/>, plus those its interfaces provide, plus those it declares.
    /// Throws <see cref="UnsupportedTransportCapabilityException"/> when it declares an interface-backed capability it does not implement.
    /// </summary>
    public static TransportCapabilities GetCapabilities(this IMessageTransport transport)
    {
        ArgumentNullException.ThrowIfNull(transport);
        var found = TransportCapabilities.Events;
        if (transport is IConsumerTransport) found |= TransportCapabilities.Consuming;
        if (transport is ICommandTransport) found |= TransportCapabilities.Commands;
        if (transport is IRequestTransport) found |= TransportCapabilities.RequestReply;
        if (transport is IEventRouteTransport) found |= TransportCapabilities.EventRouteProvisioning;
        if (transport is not ITransportCapabilities declared) return found;

        var missing = declared.Capabilities & InterfaceBacked & ~found;
        if (missing != TransportCapabilities.None)
            throw new UnsupportedTransportCapabilityException(transport.ProviderName(), missing,
                $"Transport '{transport.ProviderName()}' declares {missing} but does not implement the interface that provides it.");
        return found | (declared.Capabilities & ~InterfaceBacked);
    }

    public static bool Supports(this IMessageTransport transport, TransportCapabilities capability) => (transport.GetCapabilities() & capability) == capability;

    /// <summary>Throws <see cref="UnsupportedTransportCapabilityException"/> naming <paramref name="feature"/> when the transport lacks <paramref name="capability"/>.</summary>
    public static void Require(this IMessageTransport transport, TransportCapabilities capability, string feature)
    {
        if (!transport.Supports(capability))
            throw new UnsupportedTransportCapabilityException(transport.ProviderName(), capability,
                $"{feature} requires the transport capability {capability}, which '{transport.ProviderName()}' does not support.");
    }

    /// <summary>Refuses a provisioning mode the adapter cannot honour (create permission assumed where there is none, or the reverse).</summary>
    public static void RequireProvisioning(this IMessageTransport transport, TransportProvisioningMode mode) =>
        transport.Require(mode == TransportProvisioningMode.CreateIfMissing ? TransportCapabilities.CreatesResources : TransportCapabilities.PreprovisionedResources,
            $"Provisioning mode {mode}");
}
