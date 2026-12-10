using PolyTransit.Client.Contracts;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Runtime;
using PolyTransit.Consumers;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.Contracts;
using PolyTransit.Transport;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.Client.Tests;

public sealed class OrderSubmittedConsumer : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct) => Task.CompletedTask;
}

public sealed class OtherConsumer : IMessageConsumer<OrderSubmitted>
{
    public Task ConsumeAsync(MessageContext<OrderSubmitted> context, CancellationToken ct) => Task.CompletedTask;
}

[MessageContract("orders.order-submitted", Version = "1.0")]
public sealed record OrderSubmittedClone(Guid OrderId);

public sealed class FakeEndpointFactory : PolyTransit.Client.Consuming.IConsumerEndpointFactory
{
    private sealed class NoopHandler : IInboundMessageHandler
    {
        public Task<InboundResult> HandleAsync(InboundTransportMessage m, CancellationToken ct) => Task.FromResult(InboundResult.Ack);
    }

    public IReadOnlyCollection<ConsumerEndpoint> Create(IContractCache cache) =>
        [new ConsumerEndpoint(new ContractIdentity("orders.order-submitted", "1.0"), new NoopHandler())];
}

public sealed class FakeTransport : IRequestTransport, IConsumerTransport, ITransportStatus
{
    public bool Connected { get; set; } = true;
    public bool IsConnected => Connected;
    /// <summary>The first this-many starts throw <see cref="TransportUnavailableException"/> (broker still booting).</summary>
    public int UnavailableFirst;
    public int StartAttempts;
    public List<ConsumerEndpoint> Endpoints { get; } = [];
    public Task StartConsumingAsync(IReadOnlyCollection<ConsumerEndpoint> endpoints, CancellationToken ct)
    {
        Endpoints.AddRange(endpoints);
        return Task.CompletedTask;
    }

    public bool Started, Stopped;
    public Exception? FailOnStart;
    public Task StartAsync(CancellationToken ct)
    {
        if (Interlocked.Increment(ref StartAttempts) <= UnavailableFirst) throw new TransportUnavailableException("broker is starting");
        if (FailOnStart is not null) throw FailOnStart;
        Started = true;
        return Task.CompletedTask;
    }
    public Task StopAsync(CancellationToken ct) { Stopped = true; return Task.CompletedTask; }

    /// <summary>The caller's reply consumer, once started (request/response).</summary>
    public Func<InboundTransportMessage, Task>? OnReply { get; private set; }
    public List<(string ReplyTo, ReadOnlyMemory<byte> Body, IReadOnlyDictionary<string, string> Headers)> Replies { get; } = [];
    public Task<string> StartReplyConsumerAsync(Func<InboundTransportMessage, Task> onReply, CancellationToken ct)
    {
        OnReply = onReply;
        return Task.FromResult("test-app._reply.0123456789abcdef0123456789abcdef");
    }
    public Task PublishReplyAsync(string replyTo, ReadOnlyMemory<byte> body, IReadOnlyDictionary<string, string> headers, CancellationToken ct)
    {
        Replies.Add((replyTo, body, headers));
        return Task.CompletedTask;
    }
    public List<OutboundTransportMessage> Sent { get; } = [];
    /// <summary>When set, publishing throws it (after the message would have been handed to the broker).</summary>
    public Exception? PublishFailure { get; set; }
    public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct)
    {
        if (PublishFailure is not null) throw PublishFailure;
        Sent.Add(m);
        return Task.CompletedTask;
    }
}

public sealed class CloneConsumer : IMessageConsumer<OrderSubmittedClone>
{
    public Task ConsumeAsync(MessageContext<OrderSubmittedClone> context, CancellationToken ct) => Task.CompletedTask;
}

public sealed class PublishOnlyTransport : IMessageTransport
{
    public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
    public Task StopAsync(CancellationToken ct) => Task.CompletedTask;
    public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct) => Task.CompletedTask;
}

public class RuntimeTests
{
    private static MessagingOptions Options(Action<MessagingOptions>? more = null)
    {
        var o = new MessagingOptions { ApplicationName = "test-app" };
        o.UseContractRegistry("http://registry");
        o.AddPublisher<OrderSubmitted>();
        more?.Invoke(o);
        return o;
    }

    private static FakeRegistryClient Registry() => new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);

    private static MessagingRuntime Runtime(MessagingOptions o, FakeRegistryClient r, FakeTransport? t = null) =>
        new(o, r, NullLogger<MessagingRuntime>.Instance, t, new FakeEndpointFactory());

    [Fact]
    public async Task Start_loads_contracts_and_becomes_ready()
    {
        var registry = Registry();
        var t = new FakeTransport();
        var rt = Runtime(Options(o => o.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>()), registry, t);
        Assert.Equal(MessagingRuntimeState.NotStarted, rt.State);

        await rt.StartAsync(default);

        Assert.Equal(MessagingRuntimeState.Ready, rt.State);
        Assert.True(t.Started);
        Assert.Equal(new ContractIdentity("orders.order-submitted", "1.0"), Assert.Single(t.Endpoints).Contract);
        Assert.Equal(1, registry.Calls); // publisher + consumer of same type -> one fetch
        var id = new ContractIdentity("orders.order-submitted", "1.0");
        Assert.True(rt.Contracts.Get(id).Validator.Validate(Schemas.Bytes("{}")) is { IsValid: false });
        Assert.Equal(id, rt.TypeContracts[typeof(OrderSubmitted)]);
    }

    [Fact]
    public async Task Cache_serves_validation_without_further_registry_calls()
    {
        var registry = Registry();
        var rt = Runtime(Options(), registry);
        await rt.StartAsync(default);
        var before = registry.Calls;
        var id = rt.TypeContracts[typeof(OrderSubmitted)];
        for (var i = 0; i < 10; i++) rt.Contracts.Get(id).Validator.Validate(Schemas.Bytes("{}"));
        Assert.Equal(before, registry.Calls);
    }

    [Fact]
    public async Task Missing_contract_fails_naming_contract_and_local_type()
    {
        var rt = Runtime(Options(), new FakeRegistryClient());
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        Assert.Equal(MessagingRuntimeState.Faulted, rt.State);
        Assert.Contains("Required contract was not found.", ex.Message);
        Assert.Contains("orders.order-submitted:1.0", ex.Message);
        Assert.Contains(typeof(OrderSubmitted).FullName!, ex.Message);
        Assert.Equal(0, ((ContractCache)rt.Contracts).Count);
    }

    [Fact]
    public async Task Registry_unavailable_fails()
    {
        var r = new FakeRegistryClient();
        r.Failures[new ContractIdentity("orders.order-submitted", "1.0")] =
            new ContractRegistryUnavailableException("registry down");
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(Options(), r).StartAsync(default));
        Assert.Contains("Contract Registry is unavailable.", ex.Message);
        Assert.Contains("registry down", ex.Message);
    }

    [Fact]
    public async Task Malformed_contract_fails()
    {
        var r = new FakeRegistryClient();
        r.Failures[new ContractIdentity("orders.order-submitted", "1.0")] = new MalformedContractException("bad body");
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(Options(), r).StartAsync(default));
        Assert.Contains("malformed", ex.Message);
    }

    [Fact]
    public async Task Invalid_schema_from_registry_fails()
    {
        var r = new FakeRegistryClient().Add("orders.order-submitted", "1.0", """{"type":"not-a-type"}""");
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(Options(), r).StartAsync(default));
        Assert.Contains("invalid JSON Schema", ex.Message);
    }

    [Fact]
    public async Task Unsupported_schema_type_fails()
    {
        var r = new FakeRegistryClient().Add("orders.order-submitted", "1.0", "{}", type: "avro");
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(Options(), r).StartAsync(default));
        Assert.Contains("unsupported schema type", ex.Message);
    }

    [Fact]
    public async Task Type_without_contract_metadata_fails()
    {
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            Runtime(Options(o => o.AddPublisher<NoContract>()), Registry()).StartAsync(default));
        Assert.Contains("lacks valid contract metadata", ex.Message);
        Assert.Contains(typeof(NoContract).FullName!, ex.Message);
    }

    [Fact]
    public async Task Two_types_implementing_one_contract_conflict()
    {
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            Runtime(Options(o => o.AddPublisher<OrderSubmittedClone>()), Registry()).StartAsync(default));
        Assert.Contains("Conflicting local registrations", ex.Message);
    }

    [Fact]
    public async Task Two_consumers_for_one_message_type_conflict()
    {
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            Runtime(Options(o => o
                .AddConsumer<OrderSubmitted, OrderSubmittedConsumer>()
                .AddConsumer<OrderSubmitted, OtherConsumer>()), Registry()).StartAsync(default));
        Assert.Contains("several consumers", ex.Message);
    }

    [Fact]
    public async Task Missing_configuration_fails_without_calling_registry()
    {
        var registry = Registry();
        var o = new MessagingOptions().AddPublisher<OrderSubmitted>();
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(o, registry).StartAsync(default));
        Assert.Equal(2, ex.Failures.Count);
        Assert.Equal(0, registry.Calls);
    }

    [Fact]
    public async Task All_failures_are_reported_together()
    {
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            Runtime(Options(o => o.AddPublisher<NoContract>()), new FakeRegistryClient()).StartAsync(default));
        Assert.Contains("lacks valid contract metadata", ex.Message);
    }

    [Fact]
    public async Task Transport_start_failure_faults_runtime()
    {
        var t = new FakeTransport { FailOnStart = new InvalidOperationException("rabbit down") };
        var rt = Runtime(Options(), Registry(), t);
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        Assert.Contains("rabbit down", ex.Message);
        Assert.Equal(MessagingRuntimeState.Faulted, rt.State);
    }

    [Fact]
    public async Task Stop_stops_transport_and_reaches_Stopped()
    {
        var t = new FakeTransport();
        var rt = Runtime(Options(), Registry(), t);
        await rt.StartAsync(default);
        await rt.StopAsync(default);
        Assert.True(t.Stopped);
        Assert.Equal(MessagingRuntimeState.Stopped, rt.State);
    }

    [Fact]
    public async Task Consumers_without_any_transport_fail_startup()
    {
        var rt = Runtime(Options(o => o.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>()), Registry());
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        Assert.Contains("no message transport", ex.Message);
    }

    [Fact]
    public async Task Consumers_on_a_publish_only_transport_fail_startup()
    {
        var registry = Registry();
        var publishOnly = new PublishOnlyTransport();
        var rt = new MessagingRuntime(
            Options(o => o.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>()), registry,
            NullLogger<MessagingRuntime>.Instance, publishOnly, new FakeEndpointFactory());
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => rt.StartAsync(default));
        Assert.Contains("cannot consume", ex.Message);
    }

    [Fact]
    public async Task Consumers_of_two_versions_of_one_contract_name_conflict_on_queue()
    {
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            Runtime(Options(o => o
                .AddConsumer<OrderSubmitted, OrderSubmittedConsumer>()
                .AddConsumer<OrderSubmittedClone, CloneConsumer>()), Registry(), new FakeTransport()).StartAsync(default));
        Assert.Contains("share a queue", ex.Message);
    }

    [Fact]
    public async Task Cannot_start_twice()
    {
        var rt = Runtime(Options(), Registry());
        await rt.StartAsync(default);
        await Assert.ThrowsAsync<InvalidOperationException>(() => rt.StartAsync(default));
    }
}
