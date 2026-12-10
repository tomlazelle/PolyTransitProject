// Benchmark program of the .NET SDK (PT-402). Driven by bench/run.py; see docs/benchmarks.md.
//
//   Bench.Cli --scenario publish-confirm|consume|concurrency|validation --variant sdk|raw|validate|parse
//             --profile small|full --run-id <id> --workloads bench/workloads.json
//
// Prints one JSON object on the last line of stdout. `raw` variants use RabbitMQ.Client directly (the library the SDK is built on), with the
// same queue type, persistence, publisher confirms, prefetch and dispatch concurrency as the SDK, so the difference is what the SDK adds:
// contract validation, the envelope, headers, tracing and its consumer pipeline.
using System.Diagnostics;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Bench.Cli;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Hosting;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;
using RabbitMQ.Client;

var amqp = new Uri(Environment.GetEnvironmentVariable("POLYTRANSIT_AMQP_URL") ?? "amqp://guest:guest@localhost:5672/");
if (amqp.Scheme != "amqp") throw new ArgumentException("the benchmark harness supports plain amqp:// URLs only (no TLS)");
var registry = Environment.GetEnvironmentVariable("POLYTRANSIT_REGISTRY_URL") ?? "http://localhost:5050";

// `--selftest <fixture>`: percentiles of the shared fixture vectors, one JSON array on stdout (checked by bench/run.py --selftest).
if (Array.IndexOf(args, "--selftest") is var st and >= 0)
{
    using var fixture = JsonDocument.Parse(File.ReadAllText(args[st + 1]));
    Console.WriteLine(JsonSerializer.Serialize(fixture.RootElement.GetProperty("vectors").EnumerateArray().Select(v =>
    {
        var values = v.GetProperty("values");
        double[] data;
        if (values.ValueKind == JsonValueKind.String)   // "range:1..200"
        {
            var bounds = values.GetString()!["range:".Length..].Split("..").Select(int.Parse).ToArray();
            data = Enumerable.Range(bounds[0], bounds[1] - bounds[0] + 1).Select(i => (double)i).ToArray();
        }
        else data = values.EnumerateArray().Select(x => x.GetDouble()).ToArray();
        return Scenarios.PercentilesOf(data);
    })));
    return 0;
}

string Arg(string name)
{
    var i = Array.IndexOf(args, "--" + name);
    return i >= 0 && i + 1 < args.Length ? args[i + 1] : throw new ArgumentException($"missing --{name}");
}

var scenario = Arg("scenario");
var variant = Arg("variant");
var profile = Arg("profile");
var runId = Arg("run-id");
using var workloads = JsonDocument.Parse(File.ReadAllText(Arg("workloads")));
var spec = workloads.RootElement.GetProperty("profiles").GetProperty(profile).GetProperty("scenarios").GetProperty(scenario);
if (!spec.GetProperty("variants").EnumerateArray().Any(v => v.GetString() == variant))
    throw new ArgumentException($"variant {variant} is not part of {scenario}");

var cases = new List<object>();
var n = 0;
foreach (var c in spec.GetProperty("cases").EnumerateArray())
{
    var name = $"{runId}-net-{scenario[..4]}-{variant[..3]}-{n}";
    Console.Error.WriteLine($"  case {n + 1}/{spec.GetProperty("cases").GetArrayLength()}: {c.GetRawText()}");
    cases.Add(scenario switch
    {
        "publish-confirm" => await Scenarios.PublishConfirmAsync(variant, spec, c, name, amqp, registry),
        "consume" or "concurrency" => await Scenarios.ConsumeAsync(variant, spec, c, name, amqp, registry),
        "validation" => Scenarios.Validation(variant, spec, c, workloads.RootElement.GetProperty("contract").GetProperty("schema")),
        _ => throw new ArgumentException($"unknown scenario {scenario}"),
    });
    n++;
}

var sdkVersion = typeof(MessagingOptions).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion.Split('+')[0] ?? "?";
var rabbitVersion = typeof(ConnectionFactory).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion.Split('+')[0] ?? "?";
Console.WriteLine(JsonSerializer.Serialize(new
{
    sdk = "dotnet", scenario, variant, profile,
    environment = new
    {
        runtime = $".NET {Environment.Version}, polytransit {sdkVersion}, RabbitMQ.Client {rabbitVersion}",
        os = System.Runtime.InteropServices.RuntimeInformation.OSDescription, cpus = Environment.ProcessorCount,
        memoryMb = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes / 1048576,
    },
    cases,
}));
return 0;
