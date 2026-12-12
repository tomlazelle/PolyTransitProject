using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Publishing;
using PolyTransit.Client.Runtime;
using PolyTransit.Client.Scheduling;
using PolyTransit.Client.Serialization;
using PolyTransit.Scheduling;
using PolyTransit.Scheduling.BodyStore.FileSystem;

namespace PolyTransit.Client.Tests;

/// <summary>Scheduled body storage (docs/adr/013-scheduled-body-storage.md): inline below the threshold, a stored body and a reference above it.</summary>
public class SchedulingBodyStoreTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "pt-bodystore-" + Guid.NewGuid().ToString("N"));
    public void Dispose() { if (Directory.Exists(_dir)) Directory.Delete(_dir, true); }

    private sealed class MemoryStore : IScheduledBodyStore
    {
        public ConcurrentDictionary<string, byte[]> Bodies { get; } = new();
        public MemoryStore(string type = "memory") => Type = type;
        public string Type { get; }
        public Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken ct) { Bodies[key] = body.ToArray(); WrittenAt[key] = DateTimeOffset.UtcNow; return Task.CompletedTask; }
        public Task<byte[]?> ReadAsync(string key, CancellationToken ct) => Task.FromResult(Bodies.TryGetValue(key, out var b) ? b : null);
        public Task DeleteAsync(string key, CancellationToken ct) { Bodies.TryRemove(key, out _); return Task.CompletedTask; }
        public ConcurrentDictionary<string, DateTimeOffset> WrittenAt { get; } = new();
        public async IAsyncEnumerable<StoredBodyInfo> ListAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
        {
            await Task.Yield();
            foreach (var key in Bodies.Keys.ToList()) yield return new StoredBodyInfo(key, WrittenAt.GetValueOrDefault(key, DateTimeOffset.MinValue));
        }
    }

    private sealed record Fixture(MessageScheduler Scheduler, FakeScheduleProvider Provider, FakeTransport Transport, ScheduledMessageDispatcher Dispatcher, FakeTimeProvider Time, MemoryStore Store);

    private static async Task<Fixture> CreateAsync(SchedulingOptions? options = null, MemoryStore? store = null, bool storeForDispatcher = true)
    {
        var registry = new FakeRegistryClient().Add("orders.order-submitted", "1.0", Schemas.OrderSubmitted);
        var messaging = new MessagingOptions { ApplicationName = "scheduler-app" };
        messaging.UseContractRegistry("http://registry");
        messaging.AddPublisher<OrderSubmitted>();
        var transport = new FakeTransport();
        var runtime = new MessagingRuntime(messaging, registry, NullLogger<MessagingRuntime>.Instance, transport);
        await runtime.StartAsync(default);
        var publisher = new MessagePublisher(runtime, messaging, new SystemTextJsonMessageSerializer(), transport, NullLogger<MessagePublisher>.Instance);
        var time = new FakeTimeProvider(DateTimeOffset.Parse("2030-01-01T00:00:00Z"));
        var provider = new FakeScheduleProvider(time);
        store ??= new MemoryStore();
        var scheduler = new MessageScheduler(publisher, provider, options ?? new SchedulingOptions { InlineMaxBytes = 100 }, NullLogger<MessageScheduler>.Instance, time, store);
        var dispatcher = new ScheduledMessageDispatcher(transport, NullLogger<ScheduledMessageDispatcher>.Instance, storeForDispatcher ? store : null);
        return new Fixture(scheduler, provider, transport, dispatcher, time, store);
    }

    private static readonly OrderSubmitted Order = new(Guid.Parse("f779d3b7-7792-4e25-b93f-90eac0658ef4"), 125.50m, DateTimeOffset.UtcNow);

    [Fact]
    public async Task A_body_over_the_inline_threshold_is_stored_and_the_provider_keeps_only_a_reference()
    {
        var f = await CreateAsync();
        var result = await f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1));

        var kept = Assert.Single(f.Provider.Submissions);
        Assert.StartsWith("{\"polytransit.bodyRef\":1,", Encoding.UTF8.GetString(kept.Body.Span));
        var full = Assert.Single(f.Store.Bodies);
        Assert.Equal(ScheduledBodyKey.Create(null, result.Id), full.Key);
        Assert.Contains("\"source\":\"scheduler-app\"", Encoding.UTF8.GetString(full.Value));
    }

    [Fact]
    public async Task Dispatch_publishes_the_exact_envelope_that_was_stored()
    {
        var f = await CreateAsync();
        await f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1));
        var stored = f.Store.Bodies.Values.Single();

        f.Time.Advance(TimeSpan.FromMinutes(2));
        Assert.Equal(1, await f.Provider.RunDueAsync(f.Dispatcher));

        Assert.Equal(stored, Assert.Single(f.Transport.Sent).Body.ToArray());
    }

    [Fact]
    public async Task A_body_at_or_under_the_threshold_stays_inline()
    {
        var f = await CreateAsync(new SchedulingOptions { InlineMaxBytes = 1_000_000 });
        await f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1));

        Assert.Empty(f.Store.Bodies);
        Assert.DoesNotContain("bodyRef", Encoding.UTF8.GetString(f.Provider.Submissions.Single().Body.Span));
    }

    [Fact]
    public async Task A_message_over_the_maximum_is_refused_before_anything_is_written()
    {
        var f = await CreateAsync(new SchedulingOptions { InlineMaxBytes = 100, MaxBodyBytes = 150 });
        var ex = await Assert.ThrowsAsync<ScheduleBodyTooLargeException>(() => f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1)));

        Assert.Equal(150, ex.MaxBytes);
        Assert.Empty(f.Store.Bodies);
        Assert.Empty(f.Provider.Submissions);
    }

    [Fact]
    public async Task The_maximum_applies_without_a_body_store_too()
    {
        var f = await CreateAsync(new SchedulingOptions { MaxBodyBytes = 150 });
        await Assert.ThrowsAsync<ScheduleBodyTooLargeException>(() => f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1)));
    }

    [Fact]
    public async Task A_repeated_idempotent_request_does_not_leave_a_second_body()
    {
        var f = await CreateAsync();
        var due = f.Time.GetUtcNow().AddMinutes(1);
        var first = await f.Scheduler.ScheduleEventAsync(Order, due, new ScheduleOptions { IdempotencyKey = "k1" });
        var again = await f.Scheduler.ScheduleEventAsync(Order, due, new ScheduleOptions { IdempotencyKey = "k1" });

        Assert.Equal(CreateOutcome.AlreadyExists, again.Outcome);
        Assert.Equal(first.Id, again.Id);
        Assert.Equal(ScheduledBodyKey.Create(null, first.Id), Assert.Single(f.Store.Bodies).Key);
    }

    [Fact]
    public async Task A_conflicting_idempotency_key_removes_the_body_it_wrote()
    {
        var f = await CreateAsync();
        var due = f.Time.GetUtcNow().AddMinutes(1);
        await f.Scheduler.ScheduleEventAsync(Order, due, new ScheduleOptions { IdempotencyKey = "k1" });
        await Assert.ThrowsAsync<ScheduleConflictException>(() =>
            f.Scheduler.ScheduleEventAsync(Order with { Total = 1 }, due, new ScheduleOptions { IdempotencyKey = "k1" }));

        Assert.Single(f.Store.Bodies);
    }

    [Fact]
    public async Task A_missing_body_fails_the_dispatch_with_a_clear_error()
    {
        var f = await CreateAsync();
        await f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1));
        f.Store.Bodies.Clear();

        var kept = f.Provider.Submissions.Single();
        var ex = await Assert.ThrowsAsync<ScheduledBodyUnavailableException>(() => f.Dispatcher.DispatchAsync(kept, default));
        Assert.Contains("missing", ex.Message);
        Assert.Empty(f.Transport.Sent);
    }

    [Fact]
    public async Task A_body_that_no_longer_matches_its_hash_is_never_published()
    {
        var f = await CreateAsync();
        await f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1));
        var key = f.Store.Bodies.Keys.Single();
        var tampered = f.Store.Bodies[key].ToArray();
        tampered[^2] ^= 1;
        f.Store.Bodies[key] = tampered;

        await Assert.ThrowsAsync<ScheduledBodyUnavailableException>(() => f.Dispatcher.DispatchAsync(f.Provider.Submissions.Single(), default));
        Assert.Empty(f.Transport.Sent);
    }

    [Fact]
    public async Task A_dispatcher_without_the_store_refuses_a_reference_rather_than_publish_it()
    {
        var f = await CreateAsync(storeForDispatcher: false);
        await f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1));

        var ex = await Assert.ThrowsAsync<ScheduledBodyUnavailableException>(() => f.Dispatcher.DispatchAsync(f.Provider.Submissions.Single(), default));
        Assert.Contains("none is configured", ex.Message);
        Assert.Empty(f.Transport.Sent);
    }

    [Fact]
    public async Task The_file_system_store_round_trips_replaces_and_deletes()
    {
        var store = new FileSystemBodyStore(new FileSystemBodyStoreOptions { Path = _dir });
        Assert.Equal("server-storage", store.Type);
        Assert.Null(await store.ReadAsync("sch_a", default));

        await store.WriteAsync("sch_a", new byte[] { 1, 2, 3 }, default);
        Assert.Equal(new byte[] { 1, 2, 3 }, await store.ReadAsync("sch_a", default));
        await store.WriteAsync("sch_a", new byte[] { 9 }, default);
        Assert.Equal(new byte[] { 9 }, await store.ReadAsync("sch_a", default));
        Assert.DoesNotContain(Directory.EnumerateFiles(_dir, "*.tmp", SearchOption.AllDirectories), _ => true);

        await store.DeleteAsync("sch_a", default);
        await store.DeleteAsync("sch_a", default);   // not an error
        Assert.Null(await store.ReadAsync("sch_a", default));
    }

    [Theory]
    [InlineData("../../escape")]
    [InlineData("a/b\\c")]
    [InlineData("sch:with.dots")]
    [InlineData("CON")]
    [InlineData("Ab")]
    public async Task The_file_system_store_keeps_every_key_inside_its_directory(string key)
    {
        var store = new FileSystemBodyStore(new FileSystemBodyStoreOptions { Path = _dir });
        await store.WriteAsync(key, new byte[] { 7 }, default);

        var file = Assert.Single(Directory.EnumerateFiles(_dir, "*", SearchOption.AllDirectories));
        Assert.StartsWith(Path.GetFullPath(_dir), Path.GetFullPath(file));
        Assert.Equal(new byte[] { 7 }, await store.ReadAsync(key, default));
    }

    [Fact]
    public async Task The_file_system_store_keeps_keys_that_differ_only_in_case_apart_and_deletes_a_missing_key()
    {
        var store = new FileSystemBodyStore(new FileSystemBodyStoreOptions { Path = _dir });
        await store.DeleteAsync("never-written", default);   // a missing body (and a missing shard folder) is not an error
        await store.WriteAsync("Ab", new byte[] { 1 }, default);
        await store.WriteAsync("aB", new byte[] { 2 }, default);
        Assert.Equal(new byte[] { 1 }, await store.ReadAsync("Ab", default));
        Assert.Equal(new byte[] { 2 }, await store.ReadAsync("aB", default));
    }

    [Fact]
    public async Task A_reference_with_a_missing_key_is_reported_as_unavailable()
    {
        var f = await CreateAsync();
        await f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1));
        var kept = f.Provider.Submissions.Single();
        var broken = kept with { Body = Encoding.UTF8.GetBytes("{\"polytransit.bodyRef\":1,\"store\":\"memory\",\"key\":null,\"size\":1,\"sha256\":\"x\"}") };
        await Assert.ThrowsAsync<ScheduledBodyUnavailableException>(() => f.Dispatcher.DispatchAsync(broken, default));
    }

    [Fact]
    public async Task The_file_system_store_lists_what_it_holds_with_the_original_keys()
    {
        var store = new FileSystemBodyStore(new FileSystemBodyStoreOptions { Path = _dir });
        var key = ScheduledBodyKey.Create("Tenant/A", ScheduleId.New());
        await store.WriteAsync(key, new byte[] { 1 }, default);
        await store.WriteAsync("odd key/..", new byte[] { 2 }, default);

        var listed = new List<StoredBodyInfo>();
        await foreach (var b in store.ListAsync(default)) listed.Add(b);
        Assert.Equal(new[] { key, "odd key/.." }.OrderBy(x => x), listed.Select(b => b.Key).OrderBy(x => x));
        Assert.All(listed, b => Assert.True(b.WrittenAtUtc > DateTimeOffset.UtcNow.AddMinutes(-5)));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("orders-service")]
    [InlineData("tenant:é/ü ")]
    public void A_body_key_round_trips_its_owner_and_schedule_id(string? owner)
    {
        var id = ScheduleId.New();
        Assert.True(ScheduledBodyKey.TryParse(ScheduledBodyKey.Create(owner, id), out var o, out var i));
        Assert.Equal(owner, o);
        Assert.Equal(id, i);
        Assert.False(ScheduledBodyKey.TryParse("no-dot", out _, out _));
        Assert.False(ScheduledBodyKey.TryParse("!!.sch_x", out _, out _));
    }

    [Fact]
    public void A_long_owner_gets_a_short_unique_key_that_the_sweeper_cannot_decode()
    {
        var id = ScheduleId.New();
        var a = ScheduledBodyKey.Create(new string('a', 200), id);
        var b = ScheduledBodyKey.Create(new string('a', 199) + "b", id);
        Assert.NotEqual(a, b);
        Assert.True(a.Length < 100);
        Assert.False(ScheduledBodyKey.TryParse(a, out _, out _));
    }

    [Fact]
    public async Task Cancelling_a_schedule_removes_its_stored_body()
    {
        var f = await CreateAsync();
        var kept = await f.Scheduler.ScheduleEventAsync(Order, f.Time.GetUtcNow().AddMinutes(1));
        var dropped = await f.Scheduler.ScheduleEventAsync(Order with { Total = 2 }, f.Time.GetUtcNow().AddMinutes(1));

        Assert.Equal(CancelOutcome.Cancelled, await f.Scheduler.CancelAsync(dropped.Id));
        Assert.Equal(ScheduledBodyKey.Create(null, kept.Id), Assert.Single(f.Store.Bodies).Key);
    }

    [Fact]
    public async Task The_sweeper_removes_bodies_of_dispatched_cancelled_and_vanished_schedules_and_keeps_the_rest()
    {
        var f = await CreateAsync();
        var due = f.Time.GetUtcNow().AddMinutes(1);
        var dispatched = await f.Scheduler.ScheduleEventAsync(Order, due);
        var pending = await f.Scheduler.ScheduleEventAsync(Order with { Total = 2 }, due.AddDays(1));
        f.Time.Advance(TimeSpan.FromMinutes(2));
        await f.Provider.RunDueAsync(f.Dispatcher);
        var orphan = ScheduledBodyKey.Create(null, ScheduleId.New());   // a body whose create never committed
        f.Store.Bodies[orphan] = new byte[] { 1 };
        f.Store.Bodies["not-ours"] = new byte[] { 1 };
        var fresh = ScheduledBodyKey.Create(null, ScheduleId.New());    // too young to judge
        f.Store.Bodies[fresh] = new byte[] { 1 };
        foreach (var key in f.Store.Bodies.Keys) f.Store.WrittenAt[key] = DateTimeOffset.MinValue;
        f.Store.WrittenAt[fresh] = f.Time.GetUtcNow();
        var recentOrphan = ScheduledBodyKey.Create(null, ScheduleId.New());   // unknown to the provider but younger than UnknownMinAge
        f.Store.Bodies[recentOrphan] = new byte[] { 1 };
        f.Store.WrittenAt[recentOrphan] = f.Time.GetUtcNow() - TimeSpan.FromMinutes(90);

        var sweeper = new ScheduledBodySweeper(f.Store, f.Provider, new BodySweeperOptions { MinAge = TimeSpan.FromHours(1), UnknownMinAge = TimeSpan.FromHours(2) }, NullLogger<ScheduledBodySweeper>.Instance, f.Time);
        Assert.Equal(2, await sweeper.SweepOnceAsync(default));   // the dispatched one and the orphan

        Assert.DoesNotContain(ScheduledBodyKey.Create(null, dispatched.Id), f.Store.Bodies.Keys);
        Assert.DoesNotContain(orphan, f.Store.Bodies.Keys);
        Assert.Contains(ScheduledBodyKey.Create(null, pending.Id), f.Store.Bodies.Keys);   // still scheduled
        Assert.Contains("not-ours", f.Store.Bodies.Keys);                                  // never deletes what it did not write
        Assert.Contains(fresh, f.Store.Bodies.Keys);
        Assert.Contains(recentOrphan, f.Store.Bodies.Keys);
    }

    private sealed class FailingStore : IScheduledBodyStore
    {
        public string Type => "failing-metrics-test";
        public Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken ct) => throw new IOException("disk gone");
        public Task<byte[]?> ReadAsync(string key, CancellationToken ct) => throw new IOException("disk gone");
        public Task DeleteAsync(string key, CancellationToken ct) => throw new IOException("disk gone");
        public IAsyncEnumerable<StoredBodyInfo> ListAsync(CancellationToken ct) => throw new IOException("disk gone");
    }

    [Fact]
    public async Task The_health_check_is_healthy_for_a_working_store_and_leaves_nothing_behind()
    {
        var store = new MemoryStore();
        var result = await new ScheduledBodyStoreHealthCheck(store).CheckHealthAsync(new HealthCheckContext());

        Assert.Equal(HealthStatus.Healthy, result.Status);
        Assert.Empty(store.Bodies);

        // The probe is not store traffic: nothing is recorded for it.
        var metered = new ServiceCollection().AddScheduledBodyStore(_ => new MemoryStore("probe-test")).BuildServiceProvider().GetRequiredService<IScheduledBodyStore>();
        var seen = 0;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == ScheduledBodyStoreTelemetry.MeterName) l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((i, v, tags, _) => { foreach (var t in tags) if (t.Key == "store" && t.Value as string == "probe-test") Interlocked.Increment(ref seen); });
        listener.Start();
        await new ScheduledBodyStoreHealthCheck(metered).CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(0, seen);
    }

    [Fact]
    public async Task The_health_check_is_unhealthy_when_the_store_fails_without_leaking_its_message()
    {
        var result = await new ScheduledBodyStoreHealthCheck(new FailingStore()).CheckHealthAsync(new HealthCheckContext());

        Assert.Equal(HealthStatus.Unhealthy, result.Status);
        Assert.DoesNotContain("disk gone", result.Description);
        Assert.IsType<IOException>(result.Exception);
    }

    private sealed class CountingStore : IScheduledBodyStore
    {
        public int Writes;
        public string Type => "counting";
        public Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken ct) { Interlocked.Increment(ref Writes); return Task.CompletedTask; }
        public Task<byte[]?> ReadAsync(string key, CancellationToken ct) => Task.FromResult<byte[]?>(new byte[] { 0x50, 0x54 });
        public Task DeleteAsync(string key, CancellationToken ct) => Task.CompletedTask;
        public IAsyncEnumerable<StoredBodyInfo> ListAsync(CancellationToken ct) => throw new NotSupportedException();
    }

    private sealed class HangingStore : IScheduledBodyStore
    {
        public string Type => "hanging";
        public async Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken ct) => await Task.Delay(Timeout.Infinite, ct);
        public Task<byte[]?> ReadAsync(string key, CancellationToken ct) => Task.FromResult<byte[]?>(null);
        public Task DeleteAsync(string key, CancellationToken ct) => Task.CompletedTask;
        public IAsyncEnumerable<StoredBodyInfo> ListAsync(CancellationToken ct) => throw new NotSupportedException();
    }

    [Fact]
    public async Task The_health_check_reuses_a_recent_result_and_gives_up_on_a_store_that_hangs()
    {
        var counting = new CountingStore();
        var time = new FakeTimeProvider(DateTimeOffset.Parse("2030-01-01T00:00:00Z"));
        var check = new ScheduledBodyStoreHealthCheck(counting, time) { CacheDuration = TimeSpan.FromSeconds(30) };
        for (var i = 0; i < 5; i++) Assert.Equal(HealthStatus.Healthy, (await check.CheckHealthAsync(new HealthCheckContext())).Status);
        Assert.Equal(1, counting.Writes);                                  // five probes, one storage round trip
        time.Advance(TimeSpan.FromSeconds(31));
        await check.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(2, counting.Writes);

        var hung = await new ScheduledBodyStoreHealthCheck(new HangingStore()) { Timeout = TimeSpan.FromMilliseconds(100) }.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Unhealthy, hung.Status);
        Assert.Contains("did not answer", hung.Description);
    }

    [Fact]
    public async Task The_health_check_registers_against_the_configured_store()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddScheduledBodyStore(_ => new MemoryStore());
        services.AddHealthChecks().AddScheduledBodyStoreCheck();
        await using var provider = services.BuildServiceProvider();

        var report = await provider.GetRequiredService<HealthCheckService>().CheckHealthAsync();
        Assert.Equal(HealthStatus.Healthy, report.Status);
        Assert.Contains("scheduled-body-store", report.Entries.Keys);
    }

    [Fact]
    public async Task Store_operations_are_counted_and_timed_by_outcome_and_the_sweeper_counts_removals()
    {
        var counts = new ConcurrentBag<(string Op, string Outcome, long Value)>();
        long written = 0, read = 0, swept = 0;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == ScheduledBodyStoreTelemetry.MeterName) l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((i, v, tags, _) =>
        {
            string? operation = null, outcome = null, direction = null, store = null;
            foreach (var t in tags)
            {
                if (t.Key == "store") store = t.Value?.ToString();
                if (t.Key == "operation") operation = t.Value?.ToString();
                else if (t.Key == "outcome") outcome = t.Value?.ToString();
                else if (t.Key == "direction") direction = t.Value?.ToString();
            }
            if (store is not ("metrics-test" or "failing-metrics-test")) return;   // other tests share the process-wide instruments
            if (i.Name.EndsWith("operations")) counts.Add((operation!, outcome!, v));
            else if (i.Name.EndsWith("bytes")) { if (direction == "written") Interlocked.Add(ref written, v); else Interlocked.Add(ref read, v); }
            else if (i.Name.EndsWith("swept")) Interlocked.Add(ref swept, v);
        });
        listener.Start();

        var services = new ServiceCollection();
        services.AddScheduledBodyStore(_ => new MemoryStore("metrics-test"));
        await using var provider = services.BuildServiceProvider();
        var store = provider.GetRequiredService<IScheduledBodyStore>();
        await store.WriteAsync("k", new byte[10], default);
        await store.ReadAsync("k", default);
        await store.ReadAsync("missing", default);
        await store.DeleteAsync("k", default);
        await foreach (var _ in store.ListAsync(default)) { }
        await Assert.ThrowsAsync<IOException>(() => new ServiceCollection().AddScheduledBodyStore(_ => new FailingStore()).BuildServiceProvider()
            .GetRequiredService<IScheduledBodyStore>().WriteAsync("k", new byte[1], default));

        Assert.Contains(("write", "ok", 1L), counts);
        Assert.Contains(("read", "ok", 1L), counts);
        Assert.Contains(("read", "missing", 1L), counts);
        Assert.Contains(("delete", "ok", 1L), counts);
        Assert.Contains(("list", "ok", 1L), counts);
        Assert.Contains(("write", "error", 1L), counts);
        Assert.Equal(10, written);
        Assert.Equal(10, read);

        var f = await CreateAsync(store: new MemoryStore("metrics-test"));
        f.Store.Bodies[ScheduledBodyKey.Create(null, ScheduleId.New())] = new byte[] { 1 };
        foreach (var key in f.Store.Bodies.Keys) f.Store.WrittenAt[key] = DateTimeOffset.MinValue;
        var sweeper = new ScheduledBodySweeper(f.Store, f.Provider, new BodySweeperOptions { MinAge = TimeSpan.Zero, UnknownMinAge = TimeSpan.Zero }, NullLogger<ScheduledBodySweeper>.Instance, f.Time);
        await sweeper.SweepOnceAsync(default);
        Assert.Equal(1, swept);
    }

    [Fact]
    public void The_file_system_store_needs_a_directory() =>
        Assert.Throws<InvalidOperationException>(() => new FileSystemBodyStore(new FileSystemBodyStoreOptions()));
}
