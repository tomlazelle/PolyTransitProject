using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.Contracts;
using PolyTransit.Messages;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.Client.Tests;

public class PublisherTests
{
    private static readonly DateTimeOffset Now = new(2026, 10, 2, 20, 30, 0, TimeSpan.Zero);

    private sealed class FixedClock(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    private sealed record Fixture(MessagePublisher Publisher, FakeTransport Transport, FakeRegistryClient Registry, MessagingRuntime Runtime);

    private static async Task<Fixture> CreateAsync(bool start = true)
    {
        var registry = new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
        var options = new MessagingOptions { ApplicationName = "sample-producer" };
        options.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();
        var transport = new FakeTransport();
        var runtime = new MessagingRuntime(options, registry, NullLogger<MessagingRuntime>.Instance, transport);
        if (start) await runtime.StartAsync(default);
        var publisher = new MessagePublisher(runtime, options, new SystemTextJsonMessageSerializer(), transport,
            NullLogger<MessagePublisher>.Instance, new FixedClock(Now));
        return new Fixture(publisher, transport, registry, runtime);
    }

    private static readonly OrderSubmitted Valid =
        new(Guid.Parse("f779d3b7-7792-4e25-b93f-90eac0658ef4"), 125.50m, Now);

    [Fact]
    public async Task Valid_message_is_published_with_language_neutral_envelope()
    {
        var f = await CreateAsync();
        await f.Publisher.PublishAsync(Valid);

        var sent = Assert.Single(f.Transport.Sent);
        Assert.Equal("orders.order-submitted", sent.ContractName);

        using var doc = JsonDocument.Parse(sent.Body);
        var root = doc.RootElement;
        Assert.Equal("orders.order-submitted", root.GetProperty("messageType").GetString());
        Assert.Equal("1.0", root.GetProperty("contractVersion").GetString());
        Assert.Equal("2026-10-02T20:30:00Z", root.GetProperty("timestamp").GetString());
        Assert.Equal("sample-producer", root.GetProperty("source").GetString());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("correlationId").ValueKind);
        Assert.Equal(JsonValueKind.Null, root.GetProperty("causationId").ValueKind);
        Assert.True(Guid.TryParse(root.GetProperty("messageId").GetString(), out _));
        var payload = root.GetProperty("payload");
        Assert.Equal("f779d3b7-7792-4e25-b93f-90eac0658ef4", payload.GetProperty("orderId").GetString());
        Assert.Equal(125.50m, payload.GetProperty("total").GetDecimal());
        Assert.Equal("2026-10-02T20:30:00Z", payload.GetProperty("submittedAt").GetString());
    }

    [Fact]
    public async Task Headers_carry_transport_neutral_metadata()
    {
        var f = await CreateAsync();
        await f.Publisher.PublishAsync(Valid);
        var h = f.Transport.Sent.Single().Headers;
        using var doc = JsonDocument.Parse(f.Transport.Sent.Single().Body);

        Assert.Equal(doc.RootElement.GetProperty("messageId").GetString(), h[MessageHeaders.MessageId]);
        Assert.Equal("orders.order-submitted", h[MessageHeaders.MessageType]);
        Assert.Equal("1.0", h[MessageHeaders.ContractVersion]);
        Assert.Equal("1", h[MessageHeaders.ProtocolVersion]);
        Assert.Equal("sample-producer", h[MessageHeaders.Source]);
        Assert.DoesNotContain(MessageHeaders.CorrelationId, h.Keys);
    }

    [Fact]
    public async Task Wire_message_contains_no_dotnet_identity()
    {
        var f = await CreateAsync();
        await f.Publisher.PublishAsync(Valid);
        var sent = f.Transport.Sent.Single();
        var wire = System.Text.Encoding.UTF8.GetString(sent.Body.Span) + string.Join("|", sent.Headers.Select(h => h.Key + h.Value));

        foreach (var forbidden in new[] { "$type", "Sample", "PolyTransit.Client.Tests", "Version=", "PublicKeyToken", "System.", ".dll", "OrderSubmitted," })
            Assert.DoesNotContain(forbidden, wire);
    }

    [Fact]
    public async Task Each_publish_gets_a_distinct_message_id()
    {
        var f = await CreateAsync();
        await f.Publisher.PublishAsync(Valid);
        await f.Publisher.PublishAsync(Valid);
        var ids = f.Transport.Sent.Select(m => m.Headers[MessageHeaders.MessageId]).ToList();
        Assert.Equal(2, ids.Distinct().Count());
    }

    [Fact]
    public async Task Invalid_payload_throws_and_nothing_reaches_transport()
    {
        var f = await CreateAsync();

        // A decimal cannot violate "type":"number", so use a contract that also demands total >= 0.
        var strict = new FakeRegistryClient().Add("orders.order-submitted", "1.0", """
            {"type":"object","required":["orderId","total","submittedAt"],
             "properties":{"total":{"type":"number","minimum":0}}}
            """);
        var options = new MessagingOptions { ApplicationName = "p" };
        options.UseContractRegistry("http://registry").AddPublisher<OrderSubmitted>();
        var runtime = new MessagingRuntime(options, strict, NullLogger<MessagingRuntime>.Instance, f.Transport);
        await runtime.StartAsync(default);
        var publisher = new MessagePublisher(runtime, options, new SystemTextJsonMessageSerializer(), f.Transport,
            NullLogger<MessagePublisher>.Instance);

        var ex = await Assert.ThrowsAsync<ContractValidationException>(() =>
            publisher.PublishAsync(Valid with { Total = -1m }));

        Assert.Equal(new ContractIdentity("orders.order-submitted", "1.0"), ex.Contract);
        Assert.Equal(typeof(OrderSubmitted).FullName, ex.MessageType);
        Assert.Contains(ex.Errors, e => e.Path == "$.total");
        Assert.Empty(f.Transport.Sent);
    }

    [Fact]
    public async Task Publishing_makes_no_registry_calls()
    {
        var f = await CreateAsync();
        var before = f.Registry.Calls;
        for (var i = 0; i < 5; i++) await f.Publisher.PublishAsync(Valid);
        Assert.Equal(before, f.Registry.Calls);
    }

    [Fact]
    public async Task Unregistered_message_type_is_rejected()
    {
        var f = await CreateAsync();
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => f.Publisher.PublishAsync(new WithEnum(Status.Done, null)));
        Assert.Contains("not registered as a published message", ex.Message);
        Assert.Empty(f.Transport.Sent);
    }

    [Fact]
    public async Task Publishing_before_ready_is_rejected()
    {
        var f = await CreateAsync(start: false);
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => f.Publisher.PublishAsync(Valid));
        Assert.Contains("NotStarted", ex.Message);
    }
}
