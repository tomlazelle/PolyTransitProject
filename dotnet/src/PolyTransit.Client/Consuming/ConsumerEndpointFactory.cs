using PolyTransit.Client.Configuration;
using PolyTransit.Client.Diagnostics;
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
            var system = MessagingTelemetry.SystemFor(services?.GetService<IMessageTransport>());
            var identity = ContractMetadata.GetIdentity(reg.MessageType);
            var descriptor = cache.Get(identity);
            var handlerType = typeof(ConsumerEndpointHandler<,>).MakeGenericType(reg.MessageType, reg.ConsumerType);
            var logger = loggerFactory.CreateLogger($"PolyTransit.Consumer.{reg.ConsumerType.Name}");
            var accepted = services?.GetService<Runtime.MessagingRuntime>()?.AcceptedVersionsFor(reg.MessageType);
            // The consumer key is the queue name; a command handler's queue differs from an event consumer's for the same contract.
            var key = reg.IsCommand ? PolyTransit.Publishing.CommandEndpoints.QueueName(options.ApplicationName!, identity.Name) : $"{options.ApplicationName}.{identity.Name}";
            var handler = (IInboundMessageHandler)Activator.CreateInstance(
                handlerType, descriptor, options.OnConsumerFailure, Math.Max(1, options.MaxConsumerAttempts), serializer, scopeFactory, logger, inbox, key, accepted, options.Tracing, system)!;
            if (reg.ResponseType is not null && services?.GetService<Publishing.RequestReplier>() is { } replier)
                handler = new RequestFailureNotifier(handler, replier);
            return new ConsumerEndpoint(identity, handler, reg.IsCommand);
        }).ToList();
}
