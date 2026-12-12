using System.Collections.Concurrent;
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
        public string Type => "memory";
        public Task WriteAsync(string key, ReadOnlyMemory<byte> body, CancellationToken ct) { Bodies[key] = body.ToArray(); return Task.CompletedTask; }
        public Task<byte[]?> ReadAsync(string key, CancellationToken ct) => Task.FromResult(Bodies.TryGetValue(key, out var b) ? b : null);
        public Task DeleteAsync(string key, CancellationToken ct) { Bodies.TryRemove(key, out _); return Task.CompletedTask; }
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
        Assert.Equal(result.Id.Value, full.Key);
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
        Assert.Equal(first.Id.Value, Assert.Single(f.Store.Bodies).Key);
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
    public void The_file_system_store_needs_a_directory() =>
        Assert.Throws<InvalidOperationException>(() => new FileSystemBodyStore(new FileSystemBodyStoreOptions()));
}
