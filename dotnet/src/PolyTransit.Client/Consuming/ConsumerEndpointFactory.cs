using PolyTransit.Client.Configuration;
using PolyTransit.Contracts;
using PolyTransit.Serialization;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace PolyTransit.Client.Consuming;

public interface IConsumerEndpointFactory
{
    /// <summary>Creates one endpoint per registered consumer. All contracts must already be in <paramref name="cache"/>.</summary>
    IReadOnlyCollection<ConsumerEndpoint> Create(IContractCache cache);
}

public sealed class ConsumerEndpointFactory(
    MessagingOptions options,
    IMessageSerializer serializer,
    IServiceScopeFactory scopeFactory,
    ILoggerFactory loggerFactory,
    Inbox.InboxGuard? inbox = null,
    IServiceProvider? services = null) : IConsumerEndpointFactory
{
    public IReadOnlyCollection<ConsumerEndpoint> Create(IContractCache cache) =>
        options.Consumers.Select(reg =>
        {
            var identity = ContractMetadata.GetIdentity(reg.MessageType);
            var descriptor = cache.Get(identity);
            var handlerType = typeof(ConsumerEndpointHandler<,>).MakeGenericType(reg.MessageType, reg.ConsumerType);
            var logger = loggerFactory.CreateLogger($"PolyTransit.Consumer.{reg.ConsumerType.Name}");
            var accepted = services?.GetService<Runtime.MessagingRuntime>()?.AcceptedVersionsFor(reg.MessageType);
            var handler = (IInboundMessageHandler)Activator.CreateInstance(
                handlerType, descriptor, options.OnConsumerFailure, Math.Max(1, options.MaxConsumerAttempts), serializer, scopeFactory, logger, inbox, $"{options.ApplicationName}.{identity.Name}", accepted, options.Tracing)!;
            return new ConsumerEndpoint(identity, handler);
        }).ToList();
}
