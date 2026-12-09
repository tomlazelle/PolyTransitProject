using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Consuming;
using PolyTransit.Client.Contracts;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Serialization;
using PolyTransit.ContractRegistry.Client.Http;
using PolyTransit.ContractRegistry.Client.Models;
using PolyTransit.Contracts;
using PolyTransit.Notifications;
using PolyTransit.Transport;

namespace PolyTransit.Client.Tests;

/// <summary>Runtime contract refresh (docs/contract-refresh.md): the shared decision vectors, the runtime's guarantees, and the consumer for accepted versions.</summary>
public class RefreshTests
{
    private const string A = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private const string B = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    private static readonly ContractIdentity V10 = new("orders.order-submitted", "1.0");
    private static readonly ContractIdentity V11 = new("orders.order-submitted", "1.1");

    private static string Dir()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            if (Directory.Exists(Path.Combine(dir.FullName, "conformance", "refresh")))
                return Path.Combine(dir.FullName, "conformance", "refresh");
        throw new DirectoryNotFoundException("conformance/refresh not found");
    }

    public static IEnumerable<object[]> Cases()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(Path.Combine(Dir(), "decisions.json")));
        foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray())
            yield return [c.GetProperty("name").GetString()!, c.GetRawText()];
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Decide_matches_the_conformance_vectors(string name, string json)
    {
        _ = name;
        using var doc = JsonDocument.Parse(json);
        var c = doc.RootElement;
        var b = c.GetProperty("body");
        string? S(string p) => b.TryGetProperty(p, out var v) ? v.GetString() : null;

        var d = ContractRefresh.Decide(
            ContractIdentity.Parse(c.GetProperty("identity").GetString()!),
            c.GetProperty("loadedHash").GetString(), S("name"), S("version"), S("schemaType"), S("schemaVersion"), S("hash"),
            b.GetProperty("schema").Clone(), c.TryGetProperty("expectedHash", out var e) ? e.GetString() : null);

        var expect = c.GetProperty("expect");
        Assert.Equal(expect.GetProperty("outcome").GetString(), new RefreshResult(V10, d.Outcome).OutcomeName);
        Assert.Equal(d.Outcome == RefreshOutcome.Loaded, d.Validator is not null);
        if (expect.TryGetProperty("reasonContains", out var r)) Assert.Contains(r.GetString()!, d.Reason, StringComparison.OrdinalIgnoreCase);
    }

    private sealed class Registry : IContractRegistryClient
    {
        public Dictionary<ContractIdentity, RegistryContract> Contracts { get; } = new();
        public Exception? Failure;
        public int Calls;
        public TaskCompletionSource? Gate;
        public int GateAfter;   // calls up to this many pass the gate

        public Registry Put(ContractIdentity id, string hash, string? schema = null)
        {
            Contracts[id] = new RegistryContract(id, "json-schema", "2020-12", Schemas.Parse(schema ?? Schemas.OrderSubmitted), hash);
            return this;
        }

        public async Task<RegistryContract?> GetContractAsync(ContractIdentity identity, CancellationToken ct)
        {
            var call = Interlocked.Increment(ref Calls);
            if (Gate is not null && call > GateAfter) await Gate.Task;
            if (Failure is not null) throw Failure;
            return Contracts.GetValueOrDefault(identity);
        }
    }

    private static MessagingRuntime Runtime(Registry registry, Action<MessagingOptions>? more = null, TimeSpan? interval = null)
    {
        var o = new MessagingOptions { ApplicationName = "test-app", ContractRefreshInterval = interval ?? TimeSpan.Zero };
        o.UseContractRegistry("http://registry");
        o.AddConsumer<OrderSubmitted, OrderSubmittedConsumer>().AcceptContractVersions<OrderSubmitted>("1.1");
        more?.Invoke(o);
        return new MessagingRuntime(o, registry, NullLogger<MessagingRuntime>.Instance, new FakeTransport(), new FakeEndpointFactory());
    }

    [Fact]
    public async Task A_version_that_does_not_exist_yet_does_not_block_startup_and_loads_when_it_appears()
    {
        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry);
        await rt.StartAsync(default);
        Assert.Equal(1, rt.LoadedContractCount);
        Assert.False(rt.Contracts.TryGet(V11, out _));

        registry.Put(V11, B);
        var result = await rt.RefreshContractAsync(V11);
        Assert.Equal(RefreshOutcome.Loaded, result.Outcome);
        Assert.True(rt.Contracts.TryGet(V10, out _) && rt.Contracts.TryGet(V11, out var added) && added.Hash == B);   // added, not replaced
        Assert.Equal(RefreshOutcome.Unchanged, (await rt.RefreshContractAsync(V11)).Outcome);
    }

    [Fact]
    public async Task A_failed_refresh_leaves_exactly_the_old_state()
    {
        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry);
        await rt.StartAsync(default);
        var before = rt.Contracts;

        registry.Failure = new ContractRegistryUnavailableException("down");
        Assert.Equal(RefreshOutcome.Unavailable, (await rt.RefreshContractAsync(V11)).Outcome);
        registry.Failure = new ContractRegistryAccessException("403");
        Assert.Equal(RefreshOutcome.Unavailable, (await rt.RefreshContractAsync(V11)).Outcome);
        registry.Failure = null;
        Assert.Equal(RefreshOutcome.NotFound, (await rt.RefreshContractAsync(V11)).Outcome);
        registry.Put(V11, B, """{"type":42}""");
        Assert.Equal(RefreshOutcome.InvalidSchema, (await rt.RefreshContractAsync(V11)).Outcome);

        Assert.Same(before, rt.Contracts);
        Assert.False(rt.Contracts.TryGet(V11, out _));
    }

    [Fact]
    public async Task A_loaded_version_is_never_modified()
    {
        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry);
        await rt.StartAsync(default);
        registry.Contracts[V10] = registry.Contracts[V10] with { Hash = B, Schema = Schemas.Parse("""{"type":"string"}""") };

        var result = await rt.RefreshContractAsync(V10);
        Assert.Equal(RefreshOutcome.Conflict, result.Outcome);
        Assert.True(rt.Contracts.TryGet(V10, out var held));
        Assert.Equal(A, held.Hash);
    }

    [Fact]
    public async Task Concurrent_refreshes_of_one_contract_share_one_fetch()
    {
        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry);
        await rt.StartAsync(default);
        registry.Put(V11, B);   // appears after startup
        var before = registry.Calls;
        registry.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var all = Enumerable.Range(0, 20).Select(_ => rt.RefreshContractAsync(V11)).ToArray();
        await Task.Delay(50);
        registry.Gate.SetResult();
        var results = await Task.WhenAll(all);

        Assert.Equal(1, registry.Calls - before);
        Assert.All(results, r => Assert.Equal(RefreshOutcome.Loaded, r.Outcome));
    }

    [Fact]
    public async Task A_cancelled_waiter_does_not_cancel_the_shared_fetch()
    {
        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry);
        await rt.StartAsync(default);
        registry.Put(V11, B);   // appears after startup
        registry.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource();

        var first = rt.RefreshContractAsync(V11, null, cts.Token);
        var second = rt.RefreshContractAsync(V11);
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);
        registry.Gate.SetResult();
        Assert.Equal(RefreshOutcome.Loaded, (await second).Outcome);
    }

    [Fact]
    public async Task A_joining_caller_keeps_its_own_hash_check()
    {
        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry);
        await rt.StartAsync(default);
        registry.Put(V11, A);   // the registry's hash for 1.1 is A
        registry.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var first = rt.RefreshContractAsync(V11);            // e.g. a periodic reconcile: no expectation
        var second = rt.RefreshContractAsync(V11, B);        // a notification that announced B
        await Task.Delay(50);
        registry.Gate.SetResult();

        Assert.Equal(RefreshOutcome.Loaded, (await first).Outcome);
        var rejected = await second;
        Assert.Equal(RefreshOutcome.Rejected, rejected.Outcome);
        Assert.Contains("notification", rejected.Reason);
    }

    [Fact]
    public async Task Cancelling_startup_stops_waiting_for_a_stalled_accepted_version()
    {
        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry);
        using var cts = new CancellationTokenSource();
        // Gate stays closed for the accepted 1.1 only after 1.0 has loaded: block every call after the first.
        var blocker = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        registry.GateAfter = 1;
        registry.Gate = blocker;
        var start = rt.StartAsync(cts.Token);
        await Task.Delay(100);
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => start.WaitAsync(TimeSpan.FromSeconds(5)));
        blocker.SetResult();
    }

    [Fact]
    public async Task Unknown_contracts_cannot_be_refreshed()
    {
        var rt = Runtime(new Registry().Put(V10, A));
        await rt.StartAsync(default);
        await Assert.ThrowsAsync<ArgumentException>(() => rt.RefreshContractAsync(new ContractIdentity("orders.order-submitted", "9.9")));
    }

    [Fact]
    public async Task A_notification_refreshes_only_a_configured_contract_and_only_with_a_matching_hash()
    {
        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry);
        await rt.StartAsync(default);
        registry.Put(V11, B);   // appears after startup
        var before = registry.Calls;
        ContractPublished Hint(string name, string version, string hash) => new("e", name, version, hash, DateTimeOffset.UtcNow);

        await rt.OnContractPublishedAsync(Hint("orders.other", "1.0", B));        // not configured: ignored, no registry call
        await rt.OnContractPublishedAsync(Hint("orders.order-submitted", "1.2", B));
        Assert.Equal(before, registry.Calls);

        await rt.OnContractPublishedAsync(Hint("orders.order-submitted", "1.1", A));   // announced hash differs from the registry's
        Assert.False(rt.Contracts.TryGet(V11, out _));

        await rt.OnContractPublishedAsync(Hint("orders.order-submitted", "1.1", B));
        Assert.True(rt.Contracts.TryGet(V11, out _));
    }

    [Fact]
    public async Task The_timer_reconciles_missed_notifications()
    {
        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry, interval: TimeSpan.FromMilliseconds(50));
        await rt.StartAsync(default);
        Assert.False(rt.Contracts.TryGet(V11, out _));

        registry.Put(V11, B);
        for (var i = 0; i < 100 && !rt.Contracts.TryGet(V11, out _); i++) await Task.Delay(50);
        Assert.True(rt.Contracts.TryGet(V11, out _));
        await rt.StopAsync(default);
    }

    [Fact]
    public async Task An_accepted_version_that_exists_but_is_unusable_fails_startup()
    {
        var registry = new Registry().Put(V10, A).Put(V11, B, """{"type":42}""");
        var ex = await Assert.ThrowsAsync<MessagingInitializationException>(() => Runtime(registry).StartAsync(default));
        Assert.Contains("accepted contract version", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Accepted_version_configuration_is_validated()
    {
        var same = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            Runtime(new Registry().Put(V10, A), o => o.AcceptContractVersions<OrderSubmitted>("1.0")).StartAsync(default));
        Assert.Contains("consumed version itself", same.Message);
        var bad = await Assert.ThrowsAsync<MessagingInitializationException>(() =>
            Runtime(new Registry().Put(V10, A), o => o.AcceptContractVersions<OrderSubmitted>("x")).StartAsync(default));
        Assert.Contains("invalid", bad.Message);
    }

    [Fact]
    public async Task Refresh_outcomes_are_counted_by_a_meter()
    {
        var seen = new List<string>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == MessagingRuntime.MeterName) l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            foreach (var t in tags) if (t.Key == "outcome") lock (seen) seen.Add((string)t.Value!);
        });
        listener.Start();

        var registry = new Registry().Put(V10, A);
        var rt = Runtime(registry);
        await rt.StartAsync(default);   // 1.1 is not there yet: notFound
        registry.Put(V11, B);
        await rt.RefreshContractAsync(V11);
        await rt.RefreshContractAsync(V11);

        lock (seen) Assert.Equal(["notFound", "loaded", "unchanged"], seen);
    }

    // -- consumer ----------------------------------------------------------------------------------------------

    private sealed class Accepted(ContractDescriptor? loaded, bool configured) : IAcceptedContractVersions
    {
        public readonly List<ContractIdentity> Nudged = [];
        public ContractDescriptor? Loaded = loaded;
        public ContractDescriptor? Lookup(ContractIdentity identity) => identity == V11 ? Loaded : null;
        public bool IsConfigured(ContractIdentity identity) => configured && identity == V11;
        public void Nudge(ContractIdentity identity) => Nudged.Add(identity);
    }

    private static (ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer>, Recorder) Handler(IAcceptedContractVersions accepted)
    {
        var recorder = new Recorder();
        var services = new ServiceCollection();
        services.AddSingleton(recorder);
        services.AddScoped<RecordingConsumer>();
        var sp = services.BuildServiceProvider();
        var descriptor = new ContractDescriptor(V10, "json-schema", "2020-12", A, JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted)));
        return (new ConsumerEndpointHandler<OrderSubmitted, RecordingConsumer>(descriptor, ConsumerFailureBehavior.Retry, 3,
            new SystemTextJsonMessageSerializer(), sp.GetRequiredService<IServiceScopeFactory>(), NullLogger.Instance,
            accepted: accepted), recorder);
    }

    private static InboundTransportMessage Message(string version, int retries = 0)
    {
        var body = $$$"""
            {"messageId":"a55d10e8-c722-41e8-970a-4e693640ce3d","messageType":"orders.order-submitted","contractVersion":"{{{version}}}",
             "timestamp":"2026-10-02T20:30:00Z","source":"s",
             "payload":{"orderId":"f779d3b7-7792-4e25-b93f-90eac0658ef4","total":1,"submittedAt":"2026-10-02T20:30:00Z"}}
            """;
        var headers = new Dictionary<string, string> { ["x-messaging-protocol-version"] = "1" };
        if (retries > 0) headers["x-retry-count"] = retries.ToString();
        return new InboundTransportMessage(Encoding.UTF8.GetBytes(body), headers);
    }

    [Fact]
    public async Task Consumer_retries_a_configured_version_that_is_not_loaded_and_never_drops_it_as_invalid()
    {
        var accepted = new Accepted(null, configured: true);
        var (handler, recorder) = Handler(accepted);

        var first = await handler.HandleAsync(Message("1.1"), default);
        Assert.Equal(InboundDisposition.Retry, first.Disposition);
        Assert.Equal([V11], accepted.Nudged);
        Assert.Equal(InboundDisposition.Fault, (await handler.HandleAsync(Message("1.1", retries: 2), default)).Disposition);   // not lost: the error queue
        Assert.Empty(recorder.Received);
    }

    [Fact]
    public async Task Consumer_rejects_a_version_that_was_not_configured_and_accepts_one_once_loaded()
    {
        var accepted = new Accepted(null, configured: false);
        var (handler, recorder) = Handler(accepted);
        var rejected = await handler.HandleAsync(Message("1.1"), default);
        Assert.Equal(InboundDisposition.Invalid, rejected.Disposition);
        Assert.Contains("Unknown contract", rejected.Reason);

        var (handler2, recorder2) = Handler(new Accepted(
            new ContractDescriptor(V11, "json-schema", "2020-12", B, JsonSchemaMessageValidator.Create(Schemas.Parse(Schemas.OrderSubmitted))), true));
        Assert.Equal(InboundDisposition.Ack, (await handler2.HandleAsync(Message("1.1"), default)).Disposition);
        Assert.Equal(V11, Assert.Single(recorder2.Received).Contract);
        Assert.Empty(recorder.Received);
    }
}
