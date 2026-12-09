using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.Consumers;
using PolyTransit.Messages;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Topology;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.Client.Tests;

/// <summary>Command addressing and the send pipeline (docs/commands.md).</summary>
public class CommandTests
{
    private static readonly string Root = FindRoot();

    private static string FindRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, "conformance"))) return Path.Combine(dir.FullName, "conformance", "commands");
        throw new DirectoryNotFoundException("conformance directory not found");
    }

    public static TheoryData<string> AddressingCases()
    {
        var data = new TheoryData<string>();
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "addressing.json")));
        foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray()) data.Add(c.GetProperty("name").GetString()!);
        return data;
    }

    [Theory]
    [MemberData(nameof(AddressingCases))]
    public void Addressing_vector(string name)
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "addressing.json")));
        var c = doc.RootElement.GetProperty("cases").EnumerateArray().Single(x => x.GetProperty("name").GetString() == name);
        var endpoint = c.GetProperty("endpoint").GetString();

        Assert.Equal(c.GetProperty("valid").GetBoolean(), CommandEndpoints.IsValid(endpoint));
        if (c.TryGetProperty("queue", out var queue))
            Assert.Equal(queue.GetString(), RabbitMqTopology.CommandQueueName(endpoint!, c.GetProperty("contract").GetString()!));
    }

    [Fact]
    public void A_null_endpoint_is_invalid() => Assert.False(CommandEndpoints.IsValid(null));

    private sealed record Fixture(MessagePublisher Sender, FakeTransport Transport);

    private static async Task<Fixture> CreateAsync(Action<MessagingOptions>? configure = null)
    {
        var registry = new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
        var options = new MessagingOptions { ApplicationName = "sender" };
        options.UseContractRegistry("http://registry").AddCommandSender<OrderSubmitted>();
        configure?.Invoke(options);
        var transport = new FakeTransport();
        var runtime = new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, transport);
        await runtime.StartAsync(default);
        return new Fixture(new MessagePublisher(runtime, options, new SystemTextJsonMessageSerializer(), transport,
            NullLogger<MessagePublisher>.Instance), transport);
    }

    private static readonly OrderSubmitted Order = new(Guid.Parse("f779d3b7-7792-4e25-b93f-90eac0658ef4"), 125.50m, DateTimeOffset.UtcNow);

    [Fact]
    public async Task A_command_carries_the_endpoint_and_kind_headers_and_the_canonical_envelope()
    {
        var f = await CreateAsync();
        await f.Sender.SendAsync("billing", Order, new PublishOptions { CorrelationId = "order-42" });

        var sent = Assert.Single(f.Transport.Sent);
        Assert.Equal("billing", sent.Endpoint);
        Assert.Equal("command", sent.Headers[MessageHeaders.MessageKind]);
        Assert.Equal("billing", sent.Headers[MessageHeaders.Endpoint]);
        Assert.Equal("order-42", sent.Headers[MessageHeaders.CorrelationId]);
        using var envelope = JsonDocument.Parse(sent.Body);
        Assert.Equal("orders.order-submitted", envelope.RootElement.GetProperty("messageType").GetString());
        Assert.Equal("sender", envelope.RootElement.GetProperty("source").GetString());
        Assert.Equal(sent.Headers[MessageHeaders.MessageId], envelope.RootElement.GetProperty("messageId").GetString());
    }

    [Fact]
    public async Task An_undeclared_type_cannot_be_sent()
    {
        var f = await CreateAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => f.Sender.SendAsync("billing", new NoContract(1)));
        Assert.Empty(f.Transport.Sent);
    }

    [Theory]
    [InlineData("")]
    [InlineData("bad endpoint")]
    [InlineData("billing\n")]
    public async Task A_bad_endpoint_is_refused_before_anything_is_sent(string endpoint)
    {
        var f = await CreateAsync();
        await Assert.ThrowsAsync<ArgumentException>(() => f.Sender.SendAsync(endpoint, Order));
        Assert.Empty(f.Transport.Sent);
    }

    [Fact]
    public async Task Only_declared_command_types_can_be_sent_and_events_are_not_commands()
    {
        var f = await CreateAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(() => f.Sender.PublishAsync(Order));   // sendable, but not declared as a published event
        var g = await CreateAsync(o => o.AddPublisher<OrderSubmitted>());
        await g.Sender.PublishAsync(Order);
        Assert.Null(Assert.Single(g.Transport.Sent).Endpoint);                                      // an event has no endpoint
        Assert.DoesNotContain(MessageHeaders.MessageKind, g.Transport.Sent[0].Headers.Keys);
    }

    [Fact]
    public async Task A_command_handler_needs_a_valid_application_name_and_cannot_also_be_an_event_consumer()
    {
        var registry = new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
        var bad = new MessagingOptions { ApplicationName = "not valid" };
        bad.UseContractRegistry("http://registry").AddCommandHandler<OrderSubmitted, RecordingConsumer>();
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            new MessagingRuntime(bad, registry, NullLogger<MessagingRuntime>.Instance, new FakeTransport()).StartAsync(default));
        Assert.Contains(ex.Failures, f => f.Reason.Contains("not a valid endpoint name"));

        var both = new MessagingOptions { ApplicationName = "billing" };
        both.UseContractRegistry("http://registry").AddCommandHandler<OrderSubmitted, RecordingConsumer>().AddConsumer<OrderSubmitted, RecordingConsumer>();
        var ex2 = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            new MessagingRuntime(both, registry, NullLogger<MessagingRuntime>.Instance, new FakeTransport()).StartAsync(default));
        Assert.Contains(ex2.Failures, f => f.Reason.Contains("both as an event consumer and as a command handler"));
    }
}
