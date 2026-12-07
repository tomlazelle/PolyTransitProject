using System.Text;
using System.Text.Json;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Consuming;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Serialization;
using PolyTransit.Contracts;
using PolyTransit.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace PolyTransit.Client.Tests;

/// <summary>
/// Runs the language-neutral conformance suite in /conformance against this implementation. The same files are meant to be
/// run by every SDK, so these tests define what "interoperable" means.
/// </summary>
public class ConformanceTests
{
    private static readonly string Root = FindRoot();

    private static string FindRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, "conformance"))) return Path.Combine(dir.FullName, "conformance");
        throw new DirectoryNotFoundException("conformance directory not found above " + AppContext.BaseDirectory);
    }

    private static JsonElement LoadSchema(string relativePath) =>
        JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "..", relativePath))).RootElement.Clone();

    public static TheoryData<string> InboundCases()
    {
        var data = new TheoryData<string>();
        foreach (var f in Directory.GetFiles(Path.Combine(Root, "inbound"), "*.json").Order()) data.Add(Path.GetFileName(f));
        return data;
    }

    [Fact]
    public void Suite_is_not_empty() => Assert.True(Directory.GetFiles(Path.Combine(Root, "inbound"), "*.json").Length >= 30);

    [Theory]
    [MemberData(nameof(InboundCases))]
    public async Task Inbound_case(string file)
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Root, "inbound", file)));
        var c = doc.RootElement;
        var headers = c.GetProperty("headers").EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString()!);
        var body = c.TryGetProperty("bodyText", out var t) ? t.GetString()! : c.GetProperty("body").GetRawText();

        var recorder = new Recorder();
        if (c.GetProperty("handler").GetString() == "throws") recorder.Throw = new InvalidOperationException("boom");
        var services = new ServiceCollection();
        services.AddSingleton(recorder);
        services.AddScoped<RecordingConsumer>();
        var sp = services.BuildServiceProvider();

        var descriptor = new ContractDescriptor(new ContractIdentity("orders.order-submitted", "1.0"), "json-schema", "2020-12", "sha256:x",
            JsonSchemaMessageValidator.Create(LoadSchema("contracts/orders/order-submitted/1.0.json")));
        var handler = new ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer>(
            descriptor, ConsumerFailureBehavior.Retry, c.GetProperty("maxAttempts").GetInt32(),
            new SystemTextJsonMessageSerializer(), sp.GetRequiredService<IServiceScopeFactory>(), NullLogger.Instance);

        var result = await handler.HandleAsync(new InboundTransportMessage(Encoding.UTF8.GetBytes(body), headers), default);

        var expect = c.GetProperty("expect");
        var wanted = Enum.Parse<InboundDisposition>(expect.GetProperty("disposition").GetString()!, ignoreCase: true);
        Assert.True(wanted == result.Disposition, $"{file}: expected {wanted} but got {result.Disposition} ({result.Reason})");
        Assert.Equal(expect.GetProperty("handlerCalled").GetBoolean(),
            recorder.Received.Count > 0 || recorder.Throw is not null && result.Disposition is InboundDisposition.Retry or InboundDisposition.Fault);
        if (expect.TryGetProperty("errorPath", out var path))
            Assert.Contains(result.Errors ?? [], e => e.Path.Contains(path.GetString()!));
    }

    [Fact]
    public void Payload_cases()
    {
        foreach (var file in Directory.GetFiles(Path.Combine(Root, "payloads"), "*.json"))
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(file));
            var validator = JsonSchemaMessageValidator.Create(LoadSchema(doc.RootElement.GetProperty("schema").GetString()!));
            foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray())
            {
                var result = validator.Validate(Encoding.UTF8.GetBytes(c.GetProperty("payload").GetRawText()));
                Assert.True(c.GetProperty("valid").GetBoolean() == result.IsValid, $"{Path.GetFileName(file)}: {c.GetProperty("name").GetString()}");
            }
        }
    }
}
