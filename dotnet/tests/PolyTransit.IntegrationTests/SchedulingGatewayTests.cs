using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Claims;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.IdentityModel.JsonWebTokens;
using Microsoft.IdentityModel.Tokens;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.SchedulingGateway;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>The scheduling gateway hosted in process (test server) over a real PostgreSQL database and broker, with the registry from <see cref="TestRegistry"/>.</summary>
public sealed class GatewayInstance : IAsyncDisposable
{
    public const string Audience = "polytransit-scheduling";
    public const string Issuer = "https://issuer.test/";
    public const string Key = "a-test-signing-key-of-at-least-32-bytes!!";

    // Hangfire keeps process-wide static state (job storage, log provider, filters), and xUnit runs collections in parallel:
    // two Hangfire gateways alive at once make each other's jobs vanish or stall. Hangfire gateways therefore run one at a time.
    private static readonly SemaphoreSlim HangfireGate = new(1, 1);

    private readonly WebApplication _app;
    private readonly bool _holdsGate;
    public HttpClient Client { get; }

    private GatewayInstance(WebApplication app, bool holdsGate) => (_app, Client, _holdsGate) = (app, app.GetTestClient(), holdsGate);

    public static async Task<GatewayInstance> StartAsync(
        string backend, string connection, TestRegistry registry, RabbitMqFixture? rabbit, bool dispatch = true, Dictionary<string, string?>? extra = null)
    {
        var hangfire = string.Equals(backend, "hangfire", StringComparison.OrdinalIgnoreCase);
        if (hangfire && !await HangfireGate.WaitAsync(TimeSpan.FromMinutes(5))) throw new TimeoutException("Another Hangfire gateway never released the test gate (a test leaked its GatewayInstance).");
        try
        {
            return await StartCoreAsync(backend, connection, registry, rabbit, dispatch, extra, hangfire);
        }
        catch
        {
            if (hangfire) HangfireGate.Release();
            throw;
        }
    }

    private static async Task<GatewayInstance> StartCoreAsync(
        string backend, string connection, TestRegistry registry, RabbitMqFixture? rabbit, bool dispatch, Dictionary<string, string?>? extra, bool holdsGate)
    {
        await registry.SeedOrderSubmittedAsync();
        await registry.SeedAsync("orders.order-cancelled", "1.0");
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Production" });
        builder.WebHost.UseTestServer();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        var settings = new Dictionary<string, string?>
        {
            ["Gateway:Backend"] = backend,
            ["Gateway:Transport"] = "rabbitmq",
            ["Gateway:ConnectionString"] = connection,
            ["Gateway:Contracts:0"] = "orders.order-submitted:1.0",
            ["Gateway:Contracts:1"] = "orders.order-cancelled:1.0",
            ["Gateway:Dispatch"] = dispatch.ToString(),
            ["Auth:Mode"] = "Jwt",
            ["Auth:Jwt:Audience"] = Audience,
            ["Auth:Jwt:Issuer"] = Issuer,
            ["Auth:Jwt:SymmetricKey"] = Key,
            ["Messaging:ApplicationName"] = "scheduling-gateway",
            ["Messaging:ContractRegistry:BaseUrl"] = "http://registry",
            ["Messaging:RabbitMq:Host"] = rabbit?.Host,
            ["Messaging:RabbitMq:Port"] = rabbit?.Port.ToString(),
            ["Messaging:RabbitMq:UserName"] = rabbit is null ? null : "test",
            ["Messaging:RabbitMq:Password"] = rabbit is null ? null : "test",
        };
        foreach (var (k, v) in extra ?? []) settings[k] = v;
        foreach (var (k, v) in settings.Where(s => s.Value is null).ToList()) settings.Remove(k);
        builder.Configuration.AddInMemoryCollection(settings);
        GatewayApp.Compose(builder);
        builder.Services.AddSingleton<IContractRegistryClient>(new HttpContractRegistryClient(registry.CreateClient()));
        var app = builder.Build();
        GatewayApp.Map(app);
        await app.StartAsync();
        return new GatewayInstance(app, holdsGate);
    }

    public IServiceProvider Services => _app.Services;

    public static string Token(string? scope = "schedules:manage", string? namespaces = "*", string? tenant = null, string sub = "svc-test", string state = "valid", bool noOwner = false)
    {
        if (state == "malformed") return "not.a.jwt";
        var claims = new List<Claim>();
        if (!noOwner) claims.Add(new("sub", sub));
        if (tenant is not null) claims.Add(new("tenant", tenant));
        if (scope is not null) claims.Add(new("scope", scope));
        if (namespaces is not null) claims.Add(new("namespaces", namespaces));
        var now = DateTime.UtcNow;
        return new JsonWebTokenHandler().CreateToken(new SecurityTokenDescriptor
        {
            Subject = new ClaimsIdentity(claims),
            Issuer = Issuer,
            Audience = state == "wrongAudience" ? "someone-else" : Audience,
            NotBefore = state == "expired" ? now.AddHours(-2) : now.AddMinutes(-1),
            Expires = state == "expired" ? now.AddHours(-1) : now.AddHours(1),
            SigningCredentials = new SigningCredentials(
                new SymmetricSecurityKey(Encoding.UTF8.GetBytes(state == "wrongKey" ? "another-signing-key-another-signing-key-99" : Key)), SecurityAlgorithms.HmacSha256),
        });
    }

    public HttpRequestMessage Request(HttpMethod method, string path, string? token, object? body = null, string? rawBody = null)
    {
        var request = new HttpRequestMessage(method, path);
        if (token is not null) request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        if (rawBody is not null) request.Content = new StringContent(rawBody, Encoding.UTF8, "application/json");
        else if (body is not null) request.Content = JsonContent.Create(body);
        return request;
    }

    private int _disposed;

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        try
        {
            Client.Dispose();
            await _app.StopAsync();
            await _app.DisposeAsync();
            Npgsql.NpgsqlConnection.ClearAllPools();
            // AddHangfire points Hangfire's process-wide log provider at the host's logger factory; once that host is disposed, other tests would hit the disposed factory.
            Hangfire.Logging.LogProvider.SetCurrentLogProvider(null);
        }
        finally
        {
            if (_holdsGate) HangfireGate.Release();
        }
    }
}

/// <summary>Replays the language-neutral files in conformance/scheduling/ (shared with the Python, TypeScript and Go clients).</summary>
public static class SchedulingConformance
{
    public static string Dir()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, "conformance", "scheduling"))) return Path.Combine(dir.FullName, "conformance", "scheduling");
        throw new DirectoryNotFoundException("conformance/scheduling not found");
    }

    public static IEnumerable<string> ScenarioNames() =>
        Directory.GetFiles(Path.Combine(Dir(), "scenarios"), "*.json").Select(f => Path.GetFileNameWithoutExtension(f)!).OrderBy(n => n, StringComparer.Ordinal);

    public static Dictionary<string, string> Vars(JsonElement doc)
    {
        var vars = new Dictionary<string, string>();
        if (!doc.TryGetProperty("vars", out var spec)) return vars;
        foreach (var p in spec.EnumerateObject())
        {
            var text = p.Value.GetString()!;
            vars[p.Name] = text == "uuid" ? Guid.NewGuid().ToString()
                : Regex.Match(text, @"^now([+-])(\d+)s$") is { Success: true } m
                    ? Instant(DateTimeOffset.UtcNow.AddSeconds((m.Groups[1].Value == "-" ? -1 : 1) * double.Parse(m.Groups[2].Value)))
                    : throw new InvalidOperationException($"Unknown variable spec '{text}'.");
        }
        return vars;
    }

    public static string Instant(DateTimeOffset value) => value.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture);

    public static string Render(string text, Dictionary<string, string> vars) => Regex.Replace(text, @"\{\{(\w+)\}\}", m => vars[m.Groups[1].Value]);

    /// <summary>Renders every string in a JSON value, returning new JSON.</summary>
    public static JsonElement Render(JsonElement value, Dictionary<string, string> vars) =>
        JsonDocument.Parse(JsonSerializer.Serialize(RenderNode(value, vars))).RootElement.Clone();

    private static object? RenderNode(JsonElement v, Dictionary<string, string> vars) => v.ValueKind switch
    {
        JsonValueKind.String => Render(v.GetString()!, vars),
        JsonValueKind.Object => v.EnumerateObject().ToDictionary(p => p.Name, p => RenderNode(p.Value, vars)),
        JsonValueKind.Array => v.EnumerateArray().Select(e => RenderNode(e, vars)).ToList(),
        JsonValueKind.Number => v.GetDecimal(),
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        _ => null,
    };

    /// <summary>The matcher rules from conformance/scheduling/README.md.</summary>
    public static void Match(JsonElement expected, JsonElement? actual, string path)
    {
        switch (expected.ValueKind)
        {
            case JsonValueKind.Object:
                Assert.True(actual is { ValueKind: JsonValueKind.Object }, $"{path}: expected an object, got {actual?.ValueKind.ToString() ?? "nothing"}");
                foreach (var p in expected.EnumerateObject())
                {
                    var has = actual!.Value.TryGetProperty(p.Name, out var a);
                    if (p.Value.ValueKind == JsonValueKind.String && p.Value.GetString() == "$absent") { Assert.False(has, $"{path}.{p.Name}: must be absent"); continue; }
                    Match(p.Value, has ? a : null, $"{path}.{p.Name}");
                }
                break;
            case JsonValueKind.String:
                var text = expected.GetString()!;
                var s = actual is { ValueKind: JsonValueKind.String } ? actual.Value.GetString() : null;
                switch (text)
                {
                    case "$any": Assert.True(actual is { ValueKind: not JsonValueKind.Null }, $"{path}: expected a value"); break;
                    case "$null": Assert.True(actual is null or { ValueKind: JsonValueKind.Null }, $"{path}: expected null"); break;
                    case "$uuid": Assert.True(Guid.TryParse(s, out _), $"{path}: expected a uuid, got {s}"); break;
                    case "$id": Assert.True(s is not null && Regex.IsMatch(s, @"^[A-Za-z0-9._:-]{1,128}$"), $"{path}: expected a schedule id, got {s}"); break;
                    case "$instant": Assert.True(s is not null && Regex.IsMatch(s, @"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$"), $"{path}: expected a UTC instant, got {s}"); break;
                    case "$nonEmpty": Assert.True(actual is { ValueKind: JsonValueKind.Array } && actual.Value.GetArrayLength() > 0, $"{path}: expected a non-empty array"); break;
                    default: Assert.True(s == text, $"{path}: expected '{text}', got '{s ?? actual?.ToString()}'"); break;
                }
                break;
            case JsonValueKind.Number:
                Assert.True(actual is { ValueKind: JsonValueKind.Number } && actual.Value.GetDecimal() == expected.GetDecimal(), $"{path}: expected {expected}, got {actual}");
                break;
            default:
                Assert.True(actual is not null && actual.Value.ValueKind == expected.ValueKind, $"{path}: expected {expected.ValueKind}, got {actual?.ValueKind}");
                break;
        }
    }
}

/// <summary>The gateway's authorization decisions, from conformance/scheduling/auth.json, against every backend's wiring (the rules do not depend on it).</summary>
[Collection("rabbit")]
public class SchedulingGatewayAuthTests(TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg) : IClassFixture<TestRegistry>
{
    [Fact]
    public async Task Every_case_in_auth_json_is_decided_as_documented()
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        await using var gateway = await GatewayInstance.StartAsync("postgres", connection, registry, rabbit, dispatch: false);
        var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(SchedulingConformance.Dir(), "auth.json"))).RootElement;
        var vars = SchedulingConformance.Vars(doc);
        foreach (var c in doc.GetProperty("cases").EnumerateArray())
        {
            string? token = null;
            if (c.GetProperty("token").ValueKind == JsonValueKind.Object)
            {
                var t = c.GetProperty("token");
                string? Get(string n) => t.TryGetProperty(n, out var v) ? v.GetString() : null;
                token = GatewayInstance.Token(Get("scope"), Get("namespaces"), state: Get("state")!, noOwner: t.TryGetProperty("noOwner", out var no) && no.GetBoolean());
            }
            var r = c.GetProperty("request");
            var path = r.GetProperty("path").GetString()!;
            var body = r.TryGetProperty("body", out var b) ? SchedulingConformance.Render(b, vars) : (JsonElement?)null;
            using var response = await gateway.Client.SendAsync(gateway.Request(new HttpMethod(r.GetProperty("method").GetString()!), path, token, body));
            Assert.True((int)response.StatusCode == c.GetProperty("expect").GetProperty("status").GetInt32(),
                $"{c.GetProperty("name").GetString()}: expected {c.GetProperty("expect").GetProperty("status")}, got {(int)response.StatusCode}");
        }
    }

    [Fact]
    public async Task A_caller_sees_and_changes_only_its_own_schedules_even_with_every_scope()
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        await using var gateway = await GatewayInstance.StartAsync("postgres", connection, registry, rabbit, dispatch: false);
        var due = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddHours(1));
        var body = new { kind = "event", contract = "orders.order-submitted", contractVersion = "1.0", dueAtUtc = due, payload = new { orderId = Guid.NewGuid(), total = 1, submittedAt = "2030-01-01T00:00:00Z" } };
        var alice = GatewayInstance.Token(tenant: "tenant-a");
        var bob = GatewayInstance.Token(tenant: "tenant-b");

        using var created = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", alice, body));
        var id = (await created.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetString();

        Assert.Equal(HttpStatusCode.OK, (await gateway.Client.SendAsync(gateway.Request(HttpMethod.Get, $"/v1/schedules/{id}", alice))).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await gateway.Client.SendAsync(gateway.Request(HttpMethod.Get, $"/v1/schedules/{id}", bob))).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, $"/v1/schedules/{id}/cancel", bob))).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, $"/v1/schedules/{id}/reschedule", bob, new { dueAtUtc = due }))).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await gateway.Client.SendAsync(gateway.Request(HttpMethod.Get, $"/v1/schedules/{id}", alice))).StatusCode);   // still alice's, untouched
    }

    [Fact]
    public async Task A_schedule_in_a_namespace_the_caller_lost_access_to_reads_as_not_found()
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        await using var gateway = await GatewayInstance.StartAsync("postgres", connection, registry, rabbit, dispatch: false);
        var body = new { kind = "event", contract = "orders.order-submitted", contractVersion = "1.0", dueAtUtc = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddHours(1)), payload = new { orderId = Guid.NewGuid(), total = 1, submittedAt = "2030-01-01T00:00:00Z" } };
        using var created = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", GatewayInstance.Token(namespaces: "orders")));
        var wide = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", GatewayInstance.Token(namespaces: "orders"), body));
        var id = (await wide.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetString();

        var narrow = GatewayInstance.Token(namespaces: "payments");      // same owner, other namespace
        Assert.Equal(HttpStatusCode.NotFound, (await gateway.Client.SendAsync(gateway.Request(HttpMethod.Get, $"/v1/schedules/{id}", narrow))).StatusCode);
    }

    [Fact]
    public async Task A_message_over_the_scheduling_body_limit_is_413_and_server_storage_needs_a_path()
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        await using var gateway = await GatewayInstance.StartAsync("postgres", connection, registry, rabbit, dispatch: false, extra: new() { ["Scheduling:BodyStore:MaxBodyBytes"] = "120" });
        var body = new
        {
            kind = "event", contract = "orders.order-submitted", contractVersion = "1.0", dueAtUtc = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddHours(1)),
            payload = new { orderId = Guid.NewGuid(), total = 1, submittedAt = "2030-01-01T00:00:00Z" },
        };
        using var response = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", GatewayInstance.Token(), body));
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal("body_too_large", (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());

        var noPath = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new() { ["Scheduling:BodyStore:Type"] = "server-storage" }));
        Assert.Contains("Scheduling:BodyStore:Path", noPath.Message);
        var unknown = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new() { ["Scheduling:BodyStore:Type"] = "carrier-pigeon" }));
        Assert.Contains("Scheduling:BodyStore:Type", unknown.Message);
        var noCredentials = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new() { ["Scheduling:BodyStore:Type"] = "azure-blob" }));
        Assert.Contains("ConnectionString or ServiceUri", noCredentials.Message);
        var both = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new()
            { ["Scheduling:BodyStore:Type"] = "azure-blob", ["Scheduling:BodyStore:Azure:ConnectionString"] = "UseDevelopmentStorage=true", ["Scheduling:BodyStore:Azure:ServiceUri"] = "https://a.blob.core.windows.net" }));
        Assert.Contains("exactly one", both.Message);
        var plainHttp = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new()
            { ["Scheduling:BodyStore:Type"] = "azure-blob", ["Scheduling:BodyStore:Azure:ServiceUri"] = "http://a.blob.core.windows.net" }));
        Assert.Contains("https", plainHttp.Message);
        var noBucket = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new() { ["Scheduling:BodyStore:Type"] = "aws-s3" }));
        Assert.Contains("Aws:Bucket", noBucket.Message);
    }

    [Fact]
    public async Task A_configured_body_store_is_part_of_gateway_readiness()
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        var dir = Path.Combine(Path.GetTempPath(), "pt-gw-bodies-" + Guid.NewGuid().ToString("N"));
        try
        {
            await using (var healthy = await GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new() { ["Scheduling:BodyStore:Type"] = "server-storage", ["Scheduling:BodyStore:Path"] = dir }))
            {
                using var ok = await healthy.Client.GetAsync("/health/ready");
                Assert.Equal(HttpStatusCode.OK, ok.StatusCode);
            }

            if (OperatingSystem.IsWindows() || Environment.UserName == "root") return;   // a read-only directory cannot stop root or be set the same way on Windows
            File.SetUnixFileMode(dir, UnixFileMode.UserRead | UnixFileMode.UserExecute);
            await using var broken = await GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new() { ["Scheduling:BodyStore:Type"] = "server-storage", ["Scheduling:BodyStore:Path"] = dir });
            using var down = await broken.Client.GetAsync("/health/ready");
            Assert.Equal(HttpStatusCode.ServiceUnavailable, down.StatusCode);
        }
        finally
        {
            if (Directory.Exists(dir)) { if (!OperatingSystem.IsWindows()) File.SetUnixFileMode(dir, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute); Directory.Delete(dir, true); }
        }
    }

    [Fact]
    public async Task The_gateway_refuses_to_start_without_an_explicit_backend_auth_mode_and_contracts()
    {
        var connection = await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString);
        var noBackend = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("", connection, registry, rabbit, extra: new() { ["Gateway:Backend"] = "" }));
        Assert.Contains("Gateway:Backend", noBackend.Message);
        var noAuth = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new() { ["Auth:Mode"] = "" }));
        Assert.Contains("Auth:Mode", noAuth.Message);
        var noContracts = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new() { ["Gateway:Contracts:0"] = "", ["Gateway:Contracts:1"] = "" }));
        Assert.Contains("Gateway:Contracts", noContracts.Message);
        var disabledInProduction = await Assert.ThrowsAsync<InvalidOperationException>(() => GatewayInstance.StartAsync("postgres", connection, registry, rabbit, extra: new() { ["Auth:Mode"] = "Disabled" }));
        Assert.Contains("Production", disabledInProduction.Message);
    }
}

/// <summary>The shared scenarios, delivery and redaction, once per backend (native PostgreSQL scheduler, Hangfire, Quartz).</summary>
[Collection("rabbit")]
public abstract class SchedulingGatewayBackendTests(string backend, TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg)
{
    private static readonly string[] Scenarios = [.. SchedulingConformance.ScenarioNames()];

    private async Task<GatewayInstance> StartAsync(bool dispatch = false) =>
        await GatewayInstance.StartAsync(backend, await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString), registry, rabbit, dispatch);

    [Fact]
    public async Task Every_shared_scenario_passes()
    {
        await using var gateway = await StartAsync();
        var token = GatewayInstance.Token();
        foreach (var name in Scenarios)
        {
            var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(SchedulingConformance.Dir(), "scenarios", name + ".json"))).RootElement;
            var vars = SchedulingConformance.Vars(doc);
            foreach (var step in doc.GetProperty("steps").EnumerateArray())
            {
                var label = $"{backend}/{name}/{step.GetProperty("name").GetString()}";
                var r = step.GetProperty("request");
                var path = SchedulingConformance.Render(r.GetProperty("path").GetString()!, vars);
                using var request = gateway.Request(new HttpMethod(r.GetProperty("method").GetString()!), path, token,
                    r.TryGetProperty("body", out var b) ? SchedulingConformance.Render(b, vars) : null,
                    r.TryGetProperty("rawBody", out var raw) ? raw.GetString() : null);
                using var response = await gateway.Client.SendAsync(request);
                var text = await response.Content.ReadAsStringAsync();
                var expect = step.GetProperty("expect");
                Assert.True((int)response.StatusCode == expect.GetProperty("status").GetInt32(), $"{label}: expected {expect.GetProperty("status")}, got {(int)response.StatusCode}: {text}");
                var body = string.IsNullOrEmpty(text) ? (JsonElement?)null : JsonDocument.Parse(text).RootElement;
                if (expect.TryGetProperty("body", out var eb)) SchedulingConformance.Match(SchedulingConformance.Render(eb, vars), body, label);
                if (step.TryGetProperty("capture", out var capture))
                    foreach (var cap in capture.EnumerateObject()) vars[cap.Name] = body!.Value.GetProperty(cap.Value.GetString()!).ToString();
            }
        }
    }

    [Fact]
    public async Task Capabilities_name_the_backend()
    {
        await using var gateway = await StartAsync();
        var caps = await (await gateway.Client.SendAsync(gateway.Request(HttpMethod.Get, "/v1/capabilities", GatewayInstance.Token()))).Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal(backend == "postgres" ? "native-postgres" : backend, caps.GetProperty("provider").GetString());
    }

    [Fact]
    public async Task A_scheduled_event_is_delivered_once_after_the_due_time_and_status_follows()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var gateway = await StartAsync(dispatch: true);
        var token = GatewayInstance.Token();
        var order = Guid.NewGuid();
        var due = DateTimeOffset.UtcNow.AddSeconds(4);

        using var created = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", token, new
        {
            kind = "event", contract = "orders.order-submitted", contractVersion = "1.0", dueAtUtc = SchedulingConformance.Instant(due),
            payload = new { orderId = order, total = 42, submittedAt = "2030-01-01T00:00:00Z" }, correlationId = "from-python",
        }));
        Assert.Equal(HttpStatusCode.Accepted, created.StatusCode);
        var accepted = await created.Content.ReadFromJsonAsync<JsonElement>();
        var id = accepted.GetProperty("id").GetString();
        Assert.Equal("not-confirmed", accepted.GetProperty("delivery").GetString());

        await Task.Delay(1500);
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == order);   // accepted is not delivered

        Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order), TimeSpan.FromSeconds(60)));
        var received = consumer.Received.Messages.Single(m => m.Message.OrderId == order);
        Assert.True(DateTimeOffset.UtcNow >= due - TimeSpan.FromMilliseconds(100));
        Assert.Equal(accepted.GetProperty("messageId").GetGuid(), received.MessageId);
        Assert.Equal("from-python", received.CorrelationId);
        Assert.Equal("scheduling-gateway", received.Source);

        JsonElement status = default;
        Assert.True(await Raw.UntilAsync(() =>
        {
            using var r = gateway.Client.SendAsync(gateway.Request(HttpMethod.Get, $"/v1/schedules/{id}", token)).Result;
            status = r.Content.ReadFromJsonAsync<JsonElement>().Result;
            return status.GetProperty("status").GetString() == "dispatched";
        }, TimeSpan.FromSeconds(20)));
        Assert.NotEqual(JsonValueKind.Null, status.GetProperty("dispatchedAtUtc").ValueKind);
        await Task.Delay(1500);
        Assert.Single(consumer.Received.Messages, m => m.Message.OrderId == order);
    }

    [Fact]
    public async Task A_cancel_that_wins_the_race_means_the_message_is_never_published_and_a_late_one_is_a_409()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var gateway = await StartAsync(dispatch: true);
        var token = GatewayInstance.Token();
        var keep = Guid.NewGuid();
        var drop = Guid.NewGuid();
        async Task<string> CreateAsync(Guid order, int seconds)
        {
            using var r = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", token, new
            {
                kind = "event", contract = "orders.order-submitted", contractVersion = "1.0", dueAtUtc = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddSeconds(seconds)),
                payload = new { orderId = order, total = 1, submittedAt = "2030-01-01T00:00:00Z" },
            }));
            return (await r.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetString()!;
        }
        var keepId = await CreateAsync(keep, 2);
        var dropId = await CreateAsync(drop, 30);

        using var cancelled = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, $"/v1/schedules/{dropId}/cancel", token));
        Assert.Equal(HttpStatusCode.OK, cancelled.StatusCode);

        Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == keep), TimeSpan.FromSeconds(60)));
        Assert.True(await Raw.UntilAsync(() =>
        {
            using var r = gateway.Client.SendAsync(gateway.Request(HttpMethod.Get, $"/v1/schedules/{keepId}", token)).Result;
            return r.Content.ReadFromJsonAsync<JsonElement>().Result.GetProperty("status").GetString() == "dispatched";
        }, TimeSpan.FromSeconds(20)));
        using var late = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, $"/v1/schedules/{keepId}/cancel", token));
        Assert.Equal(HttpStatusCode.Conflict, late.StatusCode);
        Assert.Equal("too_late", (await late.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
        using var lateMove = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, $"/v1/schedules/{keepId}/reschedule", token, new { dueAtUtc = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddHours(1)) }));
        Assert.Equal(HttpStatusCode.Conflict, lateMove.StatusCode);
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == drop);
    }

    [Fact]
    public async Task A_retry_with_the_same_payload_in_another_key_order_is_the_same_request()
    {
        await using var gateway = await StartAsync();
        var token = GatewayInstance.Token();
        var due = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddHours(1));
        var order = Guid.NewGuid();
        string Body(string payload) => $$"""{"kind":"event","contract":"orders.order-submitted","contractVersion":"1.0","dueAtUtc":"{{due}}","idempotencyKey":"k-{{order}}","payload":{{payload}}}""";

        using var first = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", token,
            rawBody: Body($$"""{"orderId":"{{order}}","total":5,"submittedAt":"2030-01-01T00:00:00Z"}""")));
        using var second = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", token,
            rawBody: Body($$"""{ "total": 5, "submittedAt": "2030-01-01T00:00:00Z", "orderId": "{{order}}" }""")));

        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.Equal(HttpStatusCode.OK, second.StatusCode);
        Assert.Equal((await first.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetString(), (await second.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetString());
    }

    [Fact]
    public async Task Payload_values_are_never_returned_in_status_errors_or_responses()
    {
        await using var gateway = await StartAsync();
        var token = GatewayInstance.Token();
        var secret = "card-4111-1111-1111-1111";

        using var invalid = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", token, new
        {
            kind = "event", contract = "orders.order-cancelled", contractVersion = "1.0", dueAtUtc = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddHours(1)),
            payload = new { orderId = Guid.NewGuid(), reason = secret, cancelledAt = "not-a-date" },      // the secret sits in a valid field, the failure in another
        }));
        Assert.Equal((HttpStatusCode)422, invalid.StatusCode);
        Assert.DoesNotContain(secret, await invalid.Content.ReadAsStringAsync());

        using var ok = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", token, new
        {
            kind = "event", contract = "orders.order-cancelled", contractVersion = "1.0", dueAtUtc = SchedulingConformance.Instant(DateTimeOffset.UtcNow.AddHours(1)),
            payload = new { orderId = Guid.NewGuid(), reason = secret, cancelledAt = "2030-01-01T00:00:00Z" },
        }));
        var text = await ok.Content.ReadAsStringAsync();
        Assert.DoesNotContain(secret, text);
        var id = JsonDocument.Parse(text).RootElement.GetProperty("id").GetString();
        using var status = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Get, $"/v1/schedules/{id}", token));
        Assert.DoesNotContain(secret, await status.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task A_request_over_the_body_limit_is_refused_and_a_dead_backend_is_a_clear_503()
    {
        var token = GatewayInstance.Token();
        await using (var gateway = await GatewayInstance.StartAsync(
            backend, await IsolatedDatabase.CreateConnectionStringAsync(pg.ConnectionString), registry, rabbit, dispatch: false, extra: new() { ["Gateway:MaxBodyBytes"] = "2048" }))
        {
            using var big = await gateway.Client.SendAsync(gateway.Request(HttpMethod.Post, "/v1/schedules", token, rawBody: new string('x', 5000)));
            Assert.Equal(HttpStatusCode.RequestEntityTooLarge, big.StatusCode);
        }

        await using var broken = await GatewayInstance.StartAsync(
            backend, "Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x;Timeout=2;Command Timeout=2", registry, rabbit, dispatch: false);
        using var down = await broken.Client.SendAsync(broken.Request(HttpMethod.Get, "/v1/schedules/sch_00000000000000000000000000000000", token));
        Assert.Equal(HttpStatusCode.ServiceUnavailable, down.StatusCode);
        Assert.Equal("scheduler_unavailable", (await down.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("code").GetString());
    }

    [Fact]
    public async Task Publish_and_consume_keep_working_without_the_gateway_and_the_openapi_document_is_served()
    {
        await using var consumer = await TestApp.StartAsync(registry, rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var publisher = await TestApp.StartAsync(registry, rabbit, "publisher", o => o.AddPublisher<OrderSubmitted>());
        await using (var gateway = await StartAsync())
        {
            using var spec = await gateway.Client.GetAsync("/v1/openapi.json");
            Assert.Contains("/v1/schedules", (await spec.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("paths").EnumerateObject().Select(p => p.Name));
        }                                                                                          // the gateway is gone

        var order = new OrderSubmitted(Guid.NewGuid(), 5m, DateTimeOffset.UtcNow);
        await publisher.Services.GetRequiredService<PolyTransit.Publishing.IMessagePublisher>().PublishAsync(order);
        Assert.True(await Raw.UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(30)));
    }
}

public class PostgresGatewayTests(TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg) : SchedulingGatewayBackendTests("postgres", registry, rabbit, pg), IClassFixture<TestRegistry>;
public class HangfireGatewayTests(TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg) : SchedulingGatewayBackendTests("hangfire", registry, rabbit, pg), IClassFixture<TestRegistry>;
public class QuartzGatewayTests(TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg) : SchedulingGatewayBackendTests("quartz", registry, rabbit, pg), IClassFixture<TestRegistry>;
