using PolyTransit.Consumers;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace PolyTransit.Client.Configuration;

public enum ConsumerFailureBehavior
{
    /// <summary>Make the message available again (at-least-once). A permanently failing message will redeliver repeatedly.</summary>
    Requeue,

    /// <summary>Drop the message.</summary>
    Discard,
}

public sealed record ConsumerRegistration(Type MessageType, Type ConsumerType);

/// <summary>Declares what this application publishes and consumes; this determines which contracts are loaded at startup.</summary>
public sealed class MessagingOptions
{
    private readonly List<Type> _publishers = [];
    private readonly List<ConsumerRegistration> _consumers = [];
    private readonly List<Action<IServiceCollection>> _serviceRegistrations = [];

    /// <summary>Used in queue names and as the envelope <c>source</c>. Defaults to the host application name.</summary>
    public string? ApplicationName { get; set; }

    /// <summary>The "Messaging" configuration section when <c>AddMessaging(IConfiguration, ...)</c> was used; transports read their own subsections from it.</summary>
    public IConfiguration? Configuration { get; internal set; }

    public string? ContractRegistryBaseUrl { get; private set; }

    /// <summary>What happens to a message whose consumer throws. Contract-invalid messages never use this (they go to the invalid queue).</summary>
    public ConsumerFailureBehavior OnConsumerFailure { get; set; } = ConsumerFailureBehavior.Requeue;

    public TimeSpan ContractRegistryTimeout { get; set; } = TimeSpan.FromSeconds(30);

    public IReadOnlyList<Type> Publishers => _publishers;

    public IReadOnlyList<ConsumerRegistration> Consumers => _consumers;

    /// <summary>Extension point for transports: registrations applied to the service collection by AddMessaging.</summary>
    public MessagingOptions ConfigureServices(Action<IServiceCollection> registration)
    {
        _serviceRegistrations.Add(registration);
        return this;
    }

    internal IReadOnlyList<Action<IServiceCollection>> ServiceRegistrations => _serviceRegistrations;

    public MessagingOptions UseContractRegistry(string baseUrl)
    {
        ContractRegistryBaseUrl = baseUrl;
        return this;
    }

    public MessagingOptions AddPublisher<TMessage>()
    {
        if (!_publishers.Contains(typeof(TMessage))) _publishers.Add(typeof(TMessage));
        return this;
    }

    public MessagingOptions AddConsumer<TMessage, TConsumer>() where TConsumer : class, IMessageConsumer<TMessage>
    {
        var registration = new ConsumerRegistration(typeof(TMessage), typeof(TConsumer));
        if (!_consumers.Contains(registration)) _consumers.Add(registration);
        return this;
    }
}
