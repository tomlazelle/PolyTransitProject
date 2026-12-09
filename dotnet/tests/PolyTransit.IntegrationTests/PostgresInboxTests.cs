using Npgsql;
using Testcontainers.PostgreSql;
using PolyTransit.Inbox;
using PolyTransit.Inbox.Postgres;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Inbox;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

public sealed class PostgresFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:17-alpine").Build();
    public string ConnectionString => _container.GetConnectionString();
    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();
}

[CollectionDefinition("postgres")]
public sealed class PostgresCollection : ICollectionFixture<PostgresFixture>;

public static class InboxTestExtensions
{
    public static async Task<InboxBeginResult> BeginAsync(this IInboxStore store, string consumer, string messageId, TimeSpan lease, CancellationToken ct) =>
        (await store.TryBeginAsync(consumer, messageId, lease, ct)).Result;
}

[Collection("postgres")]
public class PostgresInboxTests(PostgresFixture pg)
{
    private PostgresInboxStore NewStore() => new(NpgsqlDataSource.Create(pg.ConnectionString));
    private static string Consumer() => "app-" + Guid.NewGuid().ToString("N")[..8] + ".orders.order-submitted";

    [Fact]
    public void The_embedded_schema_matches_the_shared_schema_file()
    {
        string Normalize(string s) => string.Join('\n', s.Split('\n').Where(l => !l.TrimStart().StartsWith("--")).Select(l => l.Trim()).Where(l => l.Length > 0));
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (!File.Exists(Path.Combine(dir.FullName, "docs", "inbox-postgres.sql"))) dir = dir.Parent!;
        Assert.Equal(Normalize(File.ReadAllText(Path.Combine(dir.FullName, "docs", "inbox-postgres.sql"))), Normalize(PostgresInboxStore.Schema));
    }

    [Fact]
    public async Task Begin_complete_and_duplicate()
    {
        var store = NewStore();
        var c = Consumer();
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync(c, "m1", TimeSpan.FromMinutes(1), default));
        Assert.Equal(InboxBeginResult.InProgress, await store.BeginAsync(c, "m1", TimeSpan.FromMinutes(1), default));
        await store.CompleteAsync(c, "m1", default);
        Assert.Equal(InboxBeginResult.Duplicate, await store.BeginAsync(c, "m1", TimeSpan.FromMinutes(1), default));
    }

    [Fact]
    public async Task Fifty_concurrent_callers_for_one_key_produce_exactly_one_winner()
    {
        var store = NewStore();
        var c = Consumer();
        var results = await Task.WhenAll(Enumerable.Range(0, 50).Select(_ => Task.Run(() => store.BeginAsync(c, "m", TimeSpan.FromMinutes(1), default))));
        Assert.Equal(1, results.Count(r => r == InboxBeginResult.Started));
        Assert.Equal(49, results.Count(r => r == InboxBeginResult.InProgress));
    }

    [Fact]
    public async Task A_failure_releases_the_claim_and_other_consumers_are_independent()
    {
        var store = NewStore();
        var c = Consumer();
        var claim = await store.TryBeginAsync(c, "m", TimeSpan.FromMinutes(1), default);
        await store.AbandonAsync(c, "m", claim.Token!, default);
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync(c, "m", TimeSpan.FromMinutes(1), default));
        await store.CompleteAsync(c, "m", default);
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync(Consumer(), "m", TimeSpan.FromMinutes(1), default));
    }

    [Fact]
    public async Task Records_survive_a_process_restart()
    {
        var c = Consumer();
        var first = NewStore();
        await first.BeginAsync(c, "m", TimeSpan.FromMinutes(1), default);
        await first.CompleteAsync(c, "m", default);
        var afterRestart = NewStore();                     // new data source, new store: nothing in memory
        Assert.Equal(InboxBeginResult.Duplicate, await afterRestart.BeginAsync(c, "m", TimeSpan.FromMinutes(1), default));
    }

    [Fact]
    public async Task An_expired_lease_can_be_taken_over()
    {
        var store = NewStore();
        var c = Consumer();
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync(c, "m", TimeSpan.FromMilliseconds(300), default));
        await Task.Delay(600);
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync(c, "m", TimeSpan.FromMinutes(1), default));
    }

    [Fact]
    public async Task Purge_removes_only_processed_records_older_than_the_retention()
    {
        var store = NewStore();
        var c = Consumer();
        await store.BeginAsync(c, "old", TimeSpan.FromMinutes(1), default);
        await store.CompleteAsync(c, "old", default);
        await Task.Delay(700);
        await store.BeginAsync(c, "new", TimeSpan.FromMinutes(1), default);
        await store.CompleteAsync(c, "new", default);
        await store.BeginAsync(c, "busy", TimeSpan.FromMinutes(1), default);

        Assert.True(await store.PurgeAsync(TimeSpan.FromMilliseconds(500), [c], default) >= 1);
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync(c, "old", TimeSpan.FromMinutes(1), default));    // expired: runs again
        Assert.Equal(InboxBeginResult.Duplicate, await store.BeginAsync(c, "new", TimeSpan.FromMinutes(1), default));
        Assert.Equal(InboxBeginResult.InProgress, await store.BeginAsync(c, "busy", TimeSpan.FromMinutes(1), default));
    }

    [Fact]
    public async Task Completing_inside_the_business_transaction_commits_or_rolls_back_with_it()
    {
        var store = NewStore();
        var c = Consumer();
        await using var ds = NpgsqlDataSource.Create(pg.ConnectionString);

        await store.BeginAsync(c, "rolled-back", TimeSpan.FromMilliseconds(300), default);
        await using (var conn = await ds.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await store.CompleteAsync(c, "rolled-back", tx, default);
            await tx.RollbackAsync();                       // business write failed: the message is not marked done
        }
        await Task.Delay(600);
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync(c, "rolled-back", TimeSpan.FromMinutes(1), default));

        await store.BeginAsync(c, "committed", TimeSpan.FromMinutes(1), default);
        await using (var conn = await ds.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await store.CompleteAsync(c, "committed", tx, default);
            await tx.CommitAsync();
        }
        Assert.Equal(InboxBeginResult.Duplicate, await store.BeginAsync(c, "committed", TimeSpan.FromMinutes(1), default));
    }
}

[Collection("postgres")]
public class PostgresInboxOwnershipTests(PostgresFixture pg)
{
    private static string Consumer() => "app-" + Guid.NewGuid().ToString("N")[..8] + ".orders.order-submitted";

    [Fact]
    public async Task A_late_abandon_by_a_replaced_worker_does_not_remove_the_new_workers_claim()
    {
        var store = new PostgresInboxStore(NpgsqlDataSource.Create(pg.ConnectionString));
        var c = Consumer();
        var a = await store.TryBeginAsync(c, "m", TimeSpan.FromMilliseconds(200), default);
        await Task.Delay(500);
        var b = await store.TryBeginAsync(c, "m", TimeSpan.FromMinutes(1), default);     // A's lease expired, B took over
        Assert.Equal(InboxBeginResult.Started, b.Result);
        await store.AbandonAsync(c, "m", a.Token!, default);                              // A fails late
        Assert.Equal(InboxBeginResult.InProgress, (await store.TryBeginAsync(c, "m", TimeSpan.FromMinutes(1), default)).Result);
        await store.AbandonAsync(c, "m", b.Token!, default);
        Assert.Equal(InboxBeginResult.Started, (await store.TryBeginAsync(c, "m", TimeSpan.FromMinutes(1), default)).Result);
    }

    [Fact]
    public async Task Purge_only_touches_the_consumers_it_is_given()
    {
        var store = new PostgresInboxStore(NpgsqlDataSource.Create(pg.ConnectionString));
        var mine = Consumer();
        var other = Consumer();
        foreach (var c in new[] { mine, other })
        {
            await store.TryBeginAsync(c, "m", TimeSpan.FromMinutes(1), default);
            await store.CompleteAsync(c, "m", default);
        }
        await Task.Delay(300);
        await store.PurgeAsync(TimeSpan.FromMilliseconds(100), [mine], default);
        Assert.Equal(InboxBeginResult.Started, await store.BeginAsync(mine, "m", TimeSpan.FromMinutes(1), default));
        Assert.Equal(InboxBeginResult.Duplicate, await store.BeginAsync(other, "m", TimeSpan.FromMinutes(1), default));
    }
}

[Collection("rabbit")]
public class InboxEndToEndTests(TestRegistry registry, RabbitMqFixture rabbit) : IClassFixture<TestRegistry>
{
    [Fact]
    public async Task A_message_published_twice_runs_the_consumer_once_with_a_durable_inbox()
    {
        await using var pg = new PostgresFixture();
        await pg.InitializeAsync();
        var received = new Received();
        await using var app = await TestApp.StartAsync(registry, rabbit, "consumer", o =>
        {
            o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>();
            o.UseInboxPostgres(pg.ConnectionString);
        }, received, null, r => { });
        await using var raw = await rabbit.OpenRawConnectionAsync();

        var body = Raw.ValidEnvelope();                       // same envelope, same messageId, twice
        await Raw.PublishAsync(raw, "orders.order-submitted", body, Raw.Headers());
        await Raw.PublishAsync(raw, "orders.order-submitted", body, Raw.Headers());
        Assert.True(await Raw.UntilAsync(() => received.Messages.Count >= 1, TimeSpan.FromSeconds(15)));
        await Task.Delay(1500);
        Assert.Single(received.Messages);
    }
}
