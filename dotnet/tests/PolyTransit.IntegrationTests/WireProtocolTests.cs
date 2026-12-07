using System.Text;
using System.Text.Json;
using Json.Schema;
using PolyTransit.Client.Configuration;
using PolyTransit.Publishing;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>
/// Spec section 43: a raw broker message must be understandable from the protocol spec + the JSON envelope +
/// the JSON Schema contract alone. These tests deliberately use no framework types to read or write the wire.
/// </summary>
[Collection("rabbit")]
public class WireProtocolTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>, IAsyncLifetime
{
    private const string Contract = "orders.order-submitted";
    private readonly List<IAsyncDisposable> _cleanup = [];
    private IConnection _raw = null!;

    public async Task InitializeAsync() => _raw = await rabbit.OpenRawConnectionAsync();

    public async Task DisposeAsync()
    {
        foreach (var c in _cleanup) await c.DisposeAsync();
        await _raw.CloseAsync();
    }

    private static string SchemaFile()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !Directory.Exists(Path.Combine(dir.FullName, "contracts"))) dir = dir.Parent;
        return Path.Combine(dir!.FullName, "contracts", "orders", "order-submitted", "1.0.json");
    }

    [Fact]
    public async Task A_message_from_a_foreign_producer_written_only_from_the_spec_is_consumed()
    {
        var app = await TestApp.StartAsync(registry, rabbit, "consumer",
            o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        _cleanup.Add(app);

        // As a Python/Go/TypeScript producer might emit it: reordered fields, an unknown envelope field,
        // a non-UTC offset, upper-case UUIDs, exponent-form number, and a correlation id.
        var orderId = Guid.NewGuid();
        var messageId = Guid.NewGuid();
        var body = $$"""
            { "payload": { "submittedAt": "2026-10-02T22:30:00+02:00", "total": 1.2550E2,
                           "orderId": "{{orderId.ToString().ToUpperInvariant()}}" },
              "source": "py-producer", "futureField": [1, 2, 3],
              "timestamp": "2026-10-02T22:30:00.123+02:00", "contractVersion": "1.0",
              "correlationId": "corr-42", "causationId": null,
              "messageType": "orders.order-submitted", "messageId": "{{messageId.ToString().ToUpperInvariant()}}" }
            """;
        await Raw.PublishAsync(_raw, Contract, body, new Dictionary<string, object?> { ["x-messaging-protocol-version"] = "1" });

        Assert.True(await Raw.UntilAsync(() => !app.Received.Messages.IsEmpty, TimeSpan.FromSeconds(10)));
        var ctx = app.Received.Messages.Single();
        Assert.Equal(orderId, ctx.Message.OrderId);
        Assert.Equal(125.5m, ctx.Message.Total);
        Assert.Equal(new DateTimeOffset(2026, 10, 2, 20, 30, 0, TimeSpan.Zero), ctx.Message.SubmittedAt);
        Assert.Equal(messageId, ctx.MessageId);
        Assert.Equal("py-producer", ctx.Source);
        Assert.Equal("corr-42", ctx.CorrelationId);
        Assert.Equal(new DateTimeOffset(2026, 10, 2, 20, 30, 0, 123, TimeSpan.Zero), ctx.Timestamp);
    }

    [Fact]
    public async Task A_framework_message_is_fully_verifiable_by_a_reader_using_only_json_and_the_schema_file()
    {
        var producer = await TestApp.StartAsync(registry, rabbit, "producer", o => o.AddPublisher<OrderSubmitted>());
        _cleanup.Add(producer);
        var channel = await _raw.CreateChannelAsync();
        _cleanup.Add(new Closer(channel));
        var queue = (await channel.QueueDeclareAsync(exclusive: true)).QueueName;
        await channel.QueueBindAsync(queue, $"message.{Contract}", string.Empty);

        await producer.Services.GetRequiredService<IMessagePublisher>()
            .PublishAsync(new OrderSubmitted(Guid.NewGuid(), 99.95m, DateTimeOffset.UtcNow));
        var msg = await Raw.WaitForAsync(channel, queue, TimeSpan.FromSeconds(10));
        Assert.NotNull(msg);

        // --- the independent reader: raw JSON + a JSON Schema library, nothing from Messaging.* ---
        var wire = Encoding.UTF8.GetString(msg.Body.Span);
        using var doc = JsonDocument.Parse(wire);
        var env = doc.RootElement;

        // Envelope per protocol v1
        foreach (var required in new[] { "messageId", "messageType", "contractVersion", "timestamp", "source", "payload" })
            Assert.True(env.TryGetProperty(required, out _), $"envelope is missing '{required}'");
        Assert.True(Guid.TryParse(env.GetProperty("messageId").GetString(), out _));
        Assert.True(DateTimeOffset.TryParse(env.GetProperty("timestamp").GetString(), out _));
        Assert.Equal(JsonValueKind.Object, env.GetProperty("payload").ValueKind);

        // Protocol version lives in the transport header, independent of the contract version
        var headers = msg.BasicProperties.Headers!;
        Assert.Equal("1", Encoding.UTF8.GetString((byte[])headers["x-messaging-protocol-version"]!));
        Assert.Equal("1.0", env.GetProperty("contractVersion").GetString());

        // The payload satisfies the canonical schema, checked with the schema library directly
        var schema = JsonSchema.FromText(await File.ReadAllTextAsync(SchemaFile()),
            new BuildOptions { SchemaRegistry = new SchemaRegistry() });
        var result = schema.Evaluate(env.GetProperty("payload"), new EvaluationOptions { RequireFormatValidation = true });
        Assert.True(result.IsValid);

        // No .NET identity anywhere: body, header names, header values, AMQP type/app-id properties.
        var everything = new StringBuilder(wire).Append(msg.BasicProperties.Type).Append(msg.BasicProperties.AppId);
        foreach (var (key, value) in headers) everything.Append(key).Append(value is byte[] b ? Encoding.UTF8.GetString(b) : value);
        var text = everything.ToString();

        var clr = typeof(OrderSubmitted);
        var forbidden = new[]
        {
            clr.FullName!, clr.Namespace!, clr.Assembly.GetName().Name!, clr.Name,           // this message type's .NET identity
            "PolyTransit.Abstractions", "PolyTransit.Client", "PolyTransit.RabbitMQ",             // framework assemblies
            "$type", "$id", "System.", "mscorlib", "Culture=", "PublicKeyToken", "Version=", ".dll", "x-dotnet",
        };
        foreach (var token in forbidden) Assert.DoesNotContain(token, text);
    }

    private sealed class Closer(IChannel channel) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            try { await channel.CloseAsync(); } catch { /* best-effort */ }
        }
    }
}
