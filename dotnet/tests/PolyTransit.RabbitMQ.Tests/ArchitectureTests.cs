using System.Reflection;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using PolyTransit.Transport;

namespace PolyTransit.RabbitMQ.Tests;

/// <summary>Executable form of the dependency rules (spec sections 2, 6, 29, 43).</summary>
public class ArchitectureTests
{
    private static readonly Assembly Abstractions = typeof(ContractIdentity).Assembly;
    private static readonly Assembly Client = typeof(PolyTransit.Client.Runtime.MessagingRuntime).Assembly;
    private static readonly Assembly RabbitMq = typeof(PolyTransit.RabbitMQ.Publishing.RabbitMqTransport).Assembly;
    private static readonly Assembly AzureServiceBus = typeof(PolyTransit.AzureServiceBus.AzureServiceBusTransport).Assembly;
    private static readonly Assembly AwsSnsSqs = typeof(PolyTransit.AwsSnsSqs.AwsSnsSqsTransport).Assembly;
    private static readonly Assembly RegistryClient = typeof(PolyTransit.ContractRegistry.Client.Http.HttpContractRegistryClient).Assembly;
    private static readonly Assembly RegistryApi = typeof(PolyTransit.ContractRegistry.Api.Services.ContractService).Assembly;
    private static readonly Assembly Sample = typeof(Sample.Contracts.OrderSubmitted).Assembly;

    private static IEnumerable<string> References(Assembly a) => a.GetReferencedAssemblies().Select(r => r.Name!);

    private static string Name(Assembly a) => a.GetName().Name!;

    [Theory]
    [InlineData("PolyTransit.Abstractions", new[] { "Azure.Messaging.ServiceBus", "AWSSDK.SQS", "AWSSDK.SimpleNotificationService", "PolyTransit.AzureServiceBus", "PolyTransit.AwsSnsSqs", "RabbitMQ.Client", "PolyTransit.RabbitMQ", "PolyTransit.Client", "PolyTransit.ContractRegistry.Client", "PolyTransit.ContractRegistry.Api", "Sample.Contracts" })]
    [InlineData("PolyTransit.Client", new[] { "Azure.Messaging.ServiceBus", "AWSSDK.SQS", "AWSSDK.SimpleNotificationService", "PolyTransit.AzureServiceBus", "PolyTransit.AwsSnsSqs", "RabbitMQ.Client", "PolyTransit.RabbitMQ", "PolyTransit.ContractRegistry.Api", "Sample.Contracts" })]
    [InlineData("PolyTransit.ContractRegistry.Client", new[] { "RabbitMQ.Client", "PolyTransit.RabbitMQ", "PolyTransit.Client", "PolyTransit.ContractRegistry.Api", "Sample.Contracts" })]
    // The registry may use the raw broker client to announce contracts (docs/contract-notifications.md); it must stay independent of the SDK transport.
    [InlineData("PolyTransit.ContractRegistry.Api", new[] { "PolyTransit.RabbitMQ", "PolyTransit.Client", "PolyTransit.ContractRegistry.Client", "Sample.Contracts" })]
    // Providers are isolated: the Azure adapter references no other broker, and the other brokers do not reference it.
    [InlineData("PolyTransit.AzureServiceBus", new[] { "RabbitMQ.Client", "PolyTransit.RabbitMQ", "AWSSDK.SQS", "AWSSDK.SimpleNotificationService", "PolyTransit.AwsSnsSqs", "PolyTransit.ContractRegistry.Api", "Sample.Contracts" })]
    [InlineData("PolyTransit.AwsSnsSqs", new[] { "RabbitMQ.Client", "PolyTransit.RabbitMQ", "Azure.Messaging.ServiceBus", "PolyTransit.AzureServiceBus", "PolyTransit.ContractRegistry.Api", "Sample.Contracts" })]
    [InlineData("PolyTransit.RabbitMQ", new[] { "Azure.Messaging.ServiceBus", "AWSSDK.SQS", "AWSSDK.SimpleNotificationService", "PolyTransit.AzureServiceBus", "PolyTransit.AwsSnsSqs", "PolyTransit.ContractRegistry.Api", "Sample.Contracts" })]
    public void Assembly_does_not_reference_forbidden_assemblies(string assemblyName, string[] forbidden)
    {
        var assembly = new[] { Abstractions, Client, RabbitMq, AzureServiceBus, AwsSnsSqs, RegistryClient, RegistryApi }.Single(a => Name(a) == assemblyName);
        Assert.Empty(References(assembly).Intersect(forbidden));
    }

    [Fact]
    public void Sample_contracts_are_not_required_by_any_framework_assembly()
    {
        foreach (var a in new[] { Abstractions, Client, RabbitMq, RegistryClient, RegistryApi })
            Assert.DoesNotContain("Sample.Contracts", References(a));
        Assert.Contains("PolyTransit.Abstractions", References(Sample)); // samples depend on the framework, never the reverse
    }

    [Theory]
    [InlineData("PolyTransit.Abstractions")]
    [InlineData("PolyTransit.Client")]
    [InlineData("PolyTransit.ContractRegistry.Client")]
    [InlineData("PolyTransit.RabbitMQ")]
    public void Public_api_exposes_no_rabbitmq_client_types(string assemblyName)
    {
        var assembly = new[] { Abstractions, Client, RabbitMq, RegistryClient }.Single(a => Name(a) == assemblyName);
        var leaks = PublicSignatureTypes(assembly)
            .Where(x => x.Type.Assembly.GetName().Name == "RabbitMQ.Client")
            .Select(x => $"{x.Owner}: {x.Type.FullName}")
            .ToList();
        Assert.Empty(leaks);
    }

    [Fact]
    public void Wire_models_carry_no_clr_type_information()
    {
        var forbidden = new[] { typeof(Type), typeof(Assembly), typeof(System.Reflection.MemberInfo) };
        foreach (var model in new[] { typeof(MessageEnvelope), typeof(OutboundTransportMessage), typeof(InboundTransportMessage) })
        {
            var props = model.GetProperties().Select(p => p.PropertyType);
            Assert.DoesNotContain(props, t => forbidden.Any(f => f.IsAssignableFrom(t)));
        }
    }

    [Fact]
    public void Contract_identity_is_name_and_version_only()
    {
        var props = typeof(ContractIdentity).GetProperties().Select(p => p.Name).Order().ToArray();
        Assert.Equal(["Name", "Version"], props);
    }

    private static IEnumerable<(string Owner, Type Type)> PublicSignatureTypes(Assembly assembly)
    {
        const BindingFlags Flags = BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;
        foreach (var type in assembly.GetExportedTypes())
        {
            foreach (var t in Expand(type.BaseType)) yield return (type.FullName!, t);
            foreach (var i in type.GetInterfaces()) foreach (var t in Expand(i)) yield return (type.FullName!, t);

            foreach (var m in type.GetMembers(Flags))
            {
                var owner = $"{type.FullName}.{m.Name}";
                switch (m)
                {
                    case MethodBase mb:
                        foreach (var p in mb.GetParameters()) foreach (var t in Expand(p.ParameterType)) yield return (owner, t);
                        if (mb is MethodInfo mi) foreach (var t in Expand(mi.ReturnType)) yield return (owner, t);
                        break;
                    case PropertyInfo pi:
                        foreach (var t in Expand(pi.PropertyType)) yield return (owner, t);
                        break;
                    case FieldInfo fi:
                        foreach (var t in Expand(fi.FieldType)) yield return (owner, t);
                        break;
                    case EventInfo ei:
                        foreach (var t in Expand(ei.EventHandlerType)) yield return (owner, t);
                        break;
                }
            }
        }
    }

    private static IEnumerable<Type> Expand(Type? type)
    {
        if (type is null) yield break;
        if (type.HasElementType) { foreach (var t in Expand(type.GetElementType())) yield return t; yield break; }
        yield return type;
        if (type.IsGenericType) foreach (var a in type.GetGenericArguments()) foreach (var t in Expand(a)) yield return t;
    }

    [Fact]
    public void The_rabbitmq_adapter_declares_its_capabilities_through_the_neutral_contract()
    {
        static PolyTransit.RabbitMQ.Publishing.RabbitMqTransport Create(bool failOnUnroutable)
        {
            var options = new PolyTransit.RabbitMQ.Configuration.RabbitMqOptions { FailOnUnroutable = failOnUnroutable };
            return new(new PolyTransit.Client.Configuration.MessagingOptions(), options,
                new PolyTransit.RabbitMQ.Connections.RabbitMqConnection(options, Microsoft.Extensions.Logging.Abstractions.NullLogger<PolyTransit.RabbitMQ.Connections.RabbitMqConnection>.Instance),
                Microsoft.Extensions.Logging.Abstractions.NullLogger<PolyTransit.RabbitMQ.Publishing.RabbitMqTransport>.Instance);
        }
        var transport = Create(failOnUnroutable: true);
        Assert.Equal("rabbitmq", transport.ProviderName());
        var all = TransportCapabilities.Events | TransportCapabilities.Consuming | TransportCapabilities.Commands | TransportCapabilities.RequestReply
                  | TransportCapabilities.EventRouteProvisioning | TransportCapabilities.UnroutableDetection | TransportCapabilities.CreatesResources;
        Assert.Equal(all, transport.GetCapabilities());
        Assert.False(Create(failOnUnroutable: false).Supports(TransportCapabilities.UnroutableDetection));   // by default an unroutable event is dropped by the broker, so the capability is not claimed
        Assert.False(transport.Supports(TransportCapabilities.DelayedDelivery));            // no native scheduled delivery: never emulated silently
        Assert.False(transport.Supports(TransportCapabilities.PreprovisionedResources));    // creates its topology; a verify-only mode is not offered
        Assert.Throws<UnsupportedTransportCapabilityException>(() => transport.RequireProvisioning(TransportProvisioningMode.VerifyExisting));
    }
}
