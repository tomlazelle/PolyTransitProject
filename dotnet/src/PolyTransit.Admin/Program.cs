using System.Text.Json;
using PolyTransit.RabbitMQ.Admin;

const string usage = """
    polytransit-admin [--amqp-url URL] inspect <queue> [--limit N] [--show-payload]
    polytransit-admin [--amqp-url URL] replay <queue> [--id ID]... [--limit N] [--dry-run]
    Broker URL defaults to $POLYTRANSIT_AMQP_URL. <queue> must end in ._error or ._invalid.
    """;

string? url = Environment.GetEnvironmentVariable("POLYTRANSIT_AMQP_URL");
int? limit = null;
var ids = new List<string>();
var dryRun = false;
var showPayload = false;
var positional = new List<string>();
try
{
    for (var i = 0; i < args.Length; i++)
    {
        switch (args[i])
        {
            case "--amqp-url": url = args[++i]; break;
            case "--limit": limit = int.Parse(args[++i]); break;
            case "--id": ids.Add(args[++i]); break;
            case "--dry-run": dryRun = true; break;
            case "--show-payload": showPayload = true; break;
            default: positional.Add(args[i]); break;
        }
    }
}
catch (Exception ex) when (ex is IndexOutOfRangeException or FormatException)
{
    Console.Error.WriteLine(usage);
    return 2;
}

if (url is null || positional.Count != 2 || positional[0] is not ("inspect" or "replay"))
{
    Console.Error.WriteLine(usage);
    return 2;
}

var json = new JsonSerializerOptions(JsonSerializerDefaults.Web) { WriteIndented = true, DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull };
try
{
    var admin = new FailedMessageAdmin(new Uri(url));
    if (positional[0] == "inspect")
    {
        Console.WriteLine(JsonSerializer.Serialize(await admin.InspectAsync(positional[1], limit ?? 20, showPayload), json));
        return 0;
    }
    using var cts = new CancellationTokenSource();
    Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };
    var report = await admin.ReplayAsync(positional[1], ids, limit ?? 10, dryRun, cts.Token);
    Console.WriteLine(JsonSerializer.Serialize(report, json));
    return report.Failed is null && !report.Incomplete ? 0 : 1;
}
catch (AdminException ex)
{
    Console.Error.WriteLine($"error: {ex.Message}");
    return 2;
}
