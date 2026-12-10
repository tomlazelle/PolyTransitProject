// Tiny CLI used by the cross-language interop matrix (interop/run.py), the .NET counterpart of python/examples/interop.py:
//
//   dotnet run --project dotnet/samples/Interop.Cli -- respond <application-name>
//       prints READY, answers {"n":N} with {"doubled":2N}
//   dotnet run --project dotnet/samples/Interop.Cli -- request <source-name> <endpoint>
//       sends {"n":21}; prints RESPONSE <json> | FAILED <code> | TIMEOUT | ENDPOINT-NOT-FOUND
//
// The request / response contracts are the C# types below (a .NET contract's name comes from its attribute, so REQ_CONTRACT / RESP_CONTRACT
// may be unset or must name these). The CLI registers their schemas in the registry itself (idempotent). Env: POLYTRANSIT_REGISTRY_URL,
// POLYTRANSIT_AMQP_URL.
using System.Net.Http.Json;
using System.Text.Json;
using Interop.Cli;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using PolyTransit.Client.Hosting;
using PolyTransit.Publishing;
using PolyTransit.RabbitMQ.Configuration;
using PolyTransit.Transport;

var registryUrl = Environment.GetEnvironmentVariable("POLYTRANSIT_REGISTRY_URL") ?? "http://localhost:5050";
var amqp = new Uri(Environment.GetEnvironmentVariable("POLYTRANSIT_AMQP_URL") ?? "amqp://guest:guest@localhost:5672/");

if (args.Length < 2 || args[0] is not ("respond" or "request") || (args[0] == "request" && args.Length < 3))
{
    Console.Error.WriteLine("usage: respond <application-name> | request <source-name> <endpoint>");
    return 2;
}
foreach (var (variable, expected) in new[] { ("REQ_CONTRACT", $"{DoubleContracts.Request}:1.0"), ("RESP_CONTRACT", $"{DoubleContracts.Response}:1.0") })
    if (Environment.GetEnvironmentVariable(variable) is { Length: > 0 } actual && actual != expected)
    {
        Console.Error.WriteLine($"{variable}={actual}: the .NET interop CLI only speaks {expected}");
        return 2;
    }

await RegisterAsync();

var mode = args[0];
var builder = Host.CreateApplicationBuilder([]);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.AddMessaging(options =>
{
    options.ApplicationName = args[1];
    options.UseContractRegistry(registryUrl);
    options.UseRabbitMq(r =>
    {
        r.Host = amqp.Host;
        r.Port = amqp.Port > 0 ? amqp.Port : 5672;
        var user = amqp.UserInfo.Split(':', 2);
        if (user[0].Length > 0) r.UserName = Uri.UnescapeDataString(user[0]);
        if (user.Length > 1) r.Password = Uri.UnescapeDataString(user[1]);
    });
    if (mode == "respond") options.AddRequestHandler<DoubleRequest, DoubleResponse, DoubleHandler>();
    else options.AddRequestSender<DoubleRequest, DoubleResponse>();
});

using var host = builder.Build();
await host.StartAsync();
if (mode == "respond")
{
    Console.WriteLine("READY");
    await host.WaitForShutdownAsync();
    return 0;
}

try
{
    var response = await host.Services.GetRequiredService<IRequestSender>().RequestAsync<DoubleRequest, DoubleResponse>(
        args[2], new DoubleRequest(21), new RequestOptions { Timeout = TimeSpan.FromSeconds(20) });
    Console.WriteLine("RESPONSE " + JsonSerializer.Serialize(new { doubled = response.Doubled }));
}
catch (RequestTimeoutException) { Console.WriteLine("TIMEOUT"); }
catch (RequestFailedException ex) { Console.WriteLine("FAILED " + ex.Code); }
catch (EndpointNotFoundException) { Console.WriteLine("ENDPOINT-NOT-FOUND"); }
await host.StopAsync();
return 0;

async Task RegisterAsync()
{
    using var http = new HttpClient { BaseAddress = new Uri(registryUrl) };
    foreach (var (name, schema) in new[] { (DoubleContracts.Request, DoubleContracts.RequestSchema), (DoubleContracts.Response, DoubleContracts.ResponseSchema) })
    {
        var result = await http.PostAsJsonAsync("/contracts", new
        {
            name, version = "1.0", schemaType = "json-schema", schemaVersion = "2020-12", schema = JsonDocument.Parse(schema).RootElement,
        });
        result.EnsureSuccessStatusCode();
    }
}
