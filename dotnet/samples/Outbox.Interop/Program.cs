// Cross-SDK outbox interop tool (test tooling, PT-957 follow-up; docs/outbox.md). Same command line in every SDK:
//   write    --scope S --contract C --text T   enqueue one prepared event row in scope S inside a committed transaction; prints "WROTE <message-id>"
//   dispatch --scope S                         start the real samples/Outbox.Worker for scope S and print "READY" once its /health/ready answers 200;
//                                              terminates it (and exits 0) on SIGTERM/SIGINT
// Environment: POLYTRANSIT_POSTGRES_URL (postgresql://user:pw@host:port/db), POLYTRANSIT_TRANSPORT (rabbitmq|azure|aws), POLYTRANSIT_AMQP_URL,
// POLYTRANSIT_ASB_CONNECTION_STRING, AWS_REGION + the default credential chain, POLYTRANSIT_AWS_NAME_PREFIX (default "ptsmoke-"),
// POLYTRANSIT_AWS_ENDPOINT_URL (or AWS_ENDPOINT_URL). Logs go to stderr; secrets are never printed. Run: dotnet run --project samples/Outbox.Interop -- write ...
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text.Json;
using Npgsql;
using PolyTransit.Client.Serialization;
using PolyTransit.Messages;
using PolyTransit.Outbox;
using PolyTransit.Outbox.Postgres;

try
{
    if (args.Length == 0 || args[0] is not ("write" or "dispatch")) return Usage();
    var opts = new Dictionary<string, string>();
    for (var i = 1; i < args.Length; i += 2)
    {
        if (!args[i].StartsWith("--") || i + 1 >= args.Length) return Usage();
        opts[args[i][2..]] = args[i + 1];
    }
    if (!opts.TryGetValue("scope", out var scope) || scope.Length == 0) return Fail("--scope is required and must not be empty");
    var connection = NpgsqlConnectionString(Env("POLYTRANSIT_POSTGRES_URL") ?? throw new InvalidOperationException("Set POLYTRANSIT_POSTGRES_URL."));

    if (args[0] == "write")
    {
        if (!opts.TryGetValue("contract", out var contract) || !opts.TryGetValue("text", out var text)) return Fail("write needs --contract and --text");
        return await WriteAsync(connection, scope, contract, text);
    }
    return await DispatchAsync(connection, scope);
}
catch (Exception ex)
{
    Console.Error.WriteLine($"error: {ex.GetType().Name}: {ex.Message}");
    return 1;
}

static async Task<int> WriteAsync(string connection, string scope, string contract, string text)
{
    await using var data = NpgsqlDataSource.Create(connection);
    var store = new PostgresOutboxStore(data, createSchema: true, scope: scope);
    await store.EnsureSchemaAsync();
    var writer = new PostgresOutboxWriter(store);

    // The prepared-message level (no registry, no validation): the envelope and headers exactly as the publisher would build them.
    var id = Guid.NewGuid();
    var correlation = Guid.NewGuid().ToString();
    using var payload = JsonDocument.Parse(JsonSerializer.Serialize(new { text, writer = "dotnet" }));
    var envelope = new MessageEnvelope
    {
        MessageId = id, MessageType = contract, ContractVersion = "1.0", Timestamp = DateTimeOffset.UtcNow,
        CorrelationId = correlation, Source = "outbox-interop-dotnet", Payload = payload.RootElement.Clone(),
    };
    var headers = new Dictionary<string, string>
    {
        [MessageHeaders.MessageId] = id.ToString(),
        [MessageHeaders.MessageType] = contract,
        [MessageHeaders.ContractVersion] = "1.0",
        [MessageHeaders.ProtocolVersion] = MessageEnvelope.ProtocolVersion.ToString(),
        [MessageHeaders.Source] = envelope.Source,
        [MessageHeaders.CorrelationId] = correlation,
    };
    var body = System.Text.Encoding.UTF8.GetString(new SystemTextJsonMessageSerializer().Serialize(envelope).Span);

    await using var conn = await data.OpenConnectionAsync();
    await using var tx = await conn.BeginTransactionAsync();
    await writer.WriteAsync(tx, new NewOutboxEntry(id, contract, null, $"interop-{id}", headers, body), CancellationToken.None);   // keyed like the real .NET writer, so the other SDKs claim a keyed row
    await tx.CommitAsync();
    Console.WriteLine($"WROTE {id}");
    return 0;
}

static async Task<int> DispatchAsync(string connection, string scope)
{
    // The worker never creates the schema (createSchema: false); the harness creates it idempotently first, as the other SDKs' dispatchers do.
    await using (var data = NpgsqlDataSource.Create(connection))
        await new PostgresOutboxStore(data, createSchema: true, scope: scope).EnsureSchemaAsync();

    var transport = (Env("POLYTRANSIT_TRANSPORT") ?? "rabbitmq").ToLowerInvariant();
    var port = FreePort();
    var dll = WorkerDll();
    var psi = new ProcessStartInfo("dotnet") { UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true };
    psi.ArgumentList.Add(dll);
    void Set(string key, string? value) { if (value is not null) psi.Environment[key] = value; }
    Set("ASPNETCORE_URLS", $"http://127.0.0.1:{port}");
    Set("Outbox__ConnectionString", connection);
    Set("Outbox__Scope", scope);
    Set("Outbox__Dispatch__PollInterval", "00:00:00.200");
    Set("Messaging__ApplicationName", "outbox-interop-dotnet");
    Set("Messaging__Transport", transport);
    switch (transport)
    {
        case "rabbitmq":
            var amqp = new Uri(Env("POLYTRANSIT_AMQP_URL") ?? "amqp://guest:guest@localhost:5672/");
            var user = amqp.UserInfo.Split(':', 2);
            Set("Messaging__RabbitMq__Host", amqp.Host);
            if (amqp.Port > 0) Set("Messaging__RabbitMq__Port", amqp.Port.ToString());
            if (user[0].Length > 0) Set("Messaging__RabbitMq__UserName", Uri.UnescapeDataString(user[0]));
            if (user.Length > 1) Set("Messaging__RabbitMq__Password", Uri.UnescapeDataString(user[1]));
            var vhost = Uri.UnescapeDataString(amqp.AbsolutePath.TrimStart('/'));
            if (vhost.Length > 0) Set("Messaging__RabbitMq__VirtualHost", vhost);
            break;
        case "azure":
            Set("Messaging__AzureServiceBus__ConnectionString", Env("POLYTRANSIT_ASB_CONNECTION_STRING") ?? throw new InvalidOperationException("Set POLYTRANSIT_ASB_CONNECTION_STRING."));
            Set("Messaging__AzureServiceBus__ProvisioningMode", "CreateIfMissing");
            break;
        case "aws":
            Set("Messaging__AwsSnsSqs__Region", Env("AWS_REGION") ?? Env("AWS_DEFAULT_REGION"));
            Set("Messaging__AwsSnsSqs__ServiceUrl", Env("POLYTRANSIT_AWS_ENDPOINT_URL") ?? Env("AWS_ENDPOINT_URL"));
            Set("Messaging__AwsSnsSqs__NamePrefix", Env("POLYTRANSIT_AWS_NAME_PREFIX") ?? "ptsmoke-");
            Set("Messaging__AwsSnsSqs__ProvisioningMode", "CreateIfMissing");
            break;
        default:
            return Fail($"POLYTRANSIT_TRANSPORT '{transport}' must be rabbitmq, azure or aws");
    }

    using var worker = Process.Start(psi) ?? throw new InvalidOperationException("Could not start the worker.");
    worker.OutputDataReceived += (_, e) => { if (e.Data is not null) Console.Error.WriteLine(e.Data); };   // worker logs on stderr; stdout is the tool's protocol
    worker.ErrorDataReceived += (_, e) => { if (e.Data is not null) Console.Error.WriteLine(e.Data); };
    worker.BeginOutputReadLine();
    worker.BeginErrorReadLine();

    var stop = new TaskCompletionSource();
    using var term = PosixSignalRegistration.Create(PosixSignal.SIGTERM, c => { c.Cancel = true; stop.TrySetResult(); });
    using var intr = PosixSignalRegistration.Create(PosixSignal.SIGINT, c => { c.Cancel = true; stop.TrySetResult(); });

    using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
    var ready = false;
    var deadline = DateTime.UtcNow.AddMinutes(2);
    while (!stop.Task.IsCompleted && !worker.HasExited && DateTime.UtcNow < deadline)
    {
        try
        {
            using var response = await http.GetAsync($"http://127.0.0.1:{port}/health/ready");
            if (response.StatusCode == HttpStatusCode.OK) { ready = true; break; }
        }
        catch (HttpRequestException) { }
        catch (TaskCanceledException) { }
        await Task.Delay(200);
    }
    if (ready) Console.WriteLine("READY");
    else if (!stop.Task.IsCompleted) Console.Error.WriteLine(worker.HasExited ? "the worker exited before it was ready" : "the worker was not ready within two minutes");

    if (ready) await Task.WhenAny(stop.Task, worker.WaitForExitAsync());
    if (!worker.HasExited)
    {
        kill(worker.Id, 15);   // SIGTERM: the worker's graceful shutdown releases its batch
        if (!worker.WaitForExit(TimeSpan.FromSeconds(30))) worker.Kill(entireProcessTree: true);
    }
    return stop.Task.IsCompleted || ready ? 0 : 1;
}

static string? Env(string name) => Environment.GetEnvironmentVariable(name) is { Length: > 0 } v ? v : null;

static string NpgsqlConnectionString(string url)
{
    if (!url.StartsWith("postgres://") && !url.StartsWith("postgresql://")) return url;   // already an Npgsql connection string
    var uri = new Uri(url);
    var user = uri.UserInfo.Split(':', 2);
    var b = new NpgsqlConnectionStringBuilder
    {
        Host = uri.Host, Port = uri.Port > 0 ? uri.Port : 5432, Database = Uri.UnescapeDataString(uri.AbsolutePath.TrimStart('/')),
        Username = Uri.UnescapeDataString(user[0]),
    };
    if (user.Length > 1) b.Password = Uri.UnescapeDataString(user[1]);
    return b.ConnectionString;
}

static int FreePort()
{
    var listener = new TcpListener(IPAddress.Loopback, 0);
    listener.Start();
    var port = ((IPEndPoint)listener.LocalEndpoint).Port;
    listener.Stop();
    return port;
}

static string WorkerDll()
{
    if (Env("POLYTRANSIT_OUTBOX_WORKER_DLL") is { } explicitPath) return explicitPath;
    // <samples>/Outbox.Interop/bin/<config>/net10.0/ -> <samples>/Outbox.Worker/bin/<config>/net10.0/Outbox.Worker.dll (built alongside by the project reference)
    var tfm = new DirectoryInfo(AppContext.BaseDirectory.TrimEnd(Path.DirectorySeparatorChar));
    var path = Path.Combine(tfm.Parent!.Parent!.Parent!.Parent!.FullName, "Outbox.Worker", "bin", tfm.Parent.Name, tfm.Name, "Outbox.Worker.dll");
    return File.Exists(path) ? path : throw new FileNotFoundException($"Outbox.Worker.dll not found at {path}; build samples/Outbox.Interop (it builds the worker) or set POLYTRANSIT_OUTBOX_WORKER_DLL.");
}

static int Usage() => Fail("usage: write --scope S --contract C --text T | dispatch --scope S");

static int Fail(string message)
{
    Console.Error.WriteLine(message);
    return 2;
}

[DllImport("libc", SetLastError = true)]
static extern int kill(int pid, int sig);
