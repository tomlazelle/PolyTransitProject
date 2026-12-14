using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PolyTransit.Client.Configuration;
using PolyTransit.Client.Outbox;
using PolyTransit.Contracts;
using PolyTransit.Outbox;
using PolyTransit.Outbox.Postgres;
using PolyTransit.Transport;
using Sample.Contracts;

namespace PolyTransit.IntegrationTests;

/// <summary>A transport that records what the dispatcher hands it and can be told to fail.</summary>
public sealed class RecordingTransport : IMessageTransport, ICommandTransport
{
    public ConcurrentQueue<OutboundTransportMessage> Sent { get; } = new();
    public Func<OutboundTransportMessage, int, Exception?> Fail { get; set; } = (_, _) => null;
    private readonly ConcurrentDictionary<string, int> _attempts = new();
    public int Calls;

    public Task StartAsync(CancellationToken ct) => Task.CompletedTask;
    public Task StopAsync(CancellationToken ct) => Task.CompletedTask;

    public Task PublishAsync(OutboundTransportMessage m, CancellationToken ct)
    {
        Interlocked.Increment(ref Calls);
        var attempt = _attempts.AddOrUpdate(m.Headers["x-message-id"], 1, (_, n) => n + 1);
        if (Fail(m, attempt) is { } ex) throw ex;
        Sent.Enqueue(m);
        return Task.CompletedTask;
    }

    public string[] Ids => Sent.Select(m => m.Headers["x-message-id"]).ToArray();
}

/// <summary>The outbox against real PostgreSQL (docs/outbox.md, ADR 004): atomicity, claims and leases, retry, poison, ordering, multi-instance, retention.</summary>
[Collection("postgres")]
public class OutboxTests(PostgresFixture pg)
{
    private static readonly OutboxOptions Fast = new()
    {
        BatchSize = 50, Lease = TimeSpan.FromMinutes(1), MaxAttempts = 3,
        RetryInitialDelay = TimeSpan.FromMilliseconds(50), RetryMaxDelay = TimeSpan.FromMilliseconds(200), RetryBackoffFactor = 2,
    };

    private static readonly ConcurrentDictionary<string, NpgsqlDataSource> Sources = new();   // one pool per database, not one per call
    private NpgsqlDataSource Source() => Sources.GetOrAdd(pg.ConnectionString, NpgsqlDataSource.Create);
    private PostgresOutboxStore NewStore() => new(Source());

    private OutboxBatchPublisher Publisher(IOutboxStore store, IMessageTransport transport, OutboxOptions? options = null) =>
        new(store, transport, options ?? Fast, NullLogger<OutboxBatchPublisher>.Instance);

    private static NewOutboxEntry Entry(string contract = "orders.order-submitted", string? key = null, string? endpoint = null)
    {
        var id = Guid.NewGuid();
        return new NewOutboxEntry(id, contract, endpoint, key,
            new Dictionary<string, string> { ["x-message-id"] = id.ToString(), ["x-message-type"] = contract, ["x-messaging-protocol-version"] = "1" },
            $$$"""{"messageId":"{{{id}}}","messageType":"{{{contract}}}","payload":{"n":1}}""");
    }

    private async Task InsertAsync(PostgresOutboxStore store, params NewOutboxEntry[] entries)
    {
        await using var conn = await Source().OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        foreach (var e in entries) await store.InsertAsync(tx, e, default);
        await tx.CommitAsync();
    }

    private async Task<string?> StateAsync(Guid id)
    {
        await using var cmd = Source().CreateCommand("SELECT state FROM polytransit_outbox WHERE message_id = $1");
        cmd.Parameters.AddWithValue(id);
        return await cmd.ExecuteScalarAsync() as string;
    }

    private async Task<int> AttemptsAsync(Guid id)
    {
        await using var cmd = Source().CreateCommand("SELECT attempts FROM polytransit_outbox WHERE message_id = $1");
        cmd.Parameters.AddWithValue(id);
        return (int)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<bool> UntilAsync(Func<Task<bool>> cond, TimeSpan wait)
    {
        var end = DateTime.UtcNow + wait;
        while (DateTime.UtcNow < end) { if (await cond()) return true; await Task.Delay(25); }
        return await cond();
    }

    [Fact]
    public async Task Stores_with_different_scopes_in_one_database_never_see_each_others_rows()
    {
        var a = new PostgresOutboxStore(Source(), scope: "scope-a-" + Guid.NewGuid().ToString("N")[..8]);
        var b = new PostgresOutboxStore(Source(), scope: "scope-b-" + Guid.NewGuid().ToString("N")[..8]);
        var ea = Entry(key: "same-key"); var eb = Entry(key: "same-key");
        await InsertAsync(a, ea);
        await InsertAsync(b, eb);

        var claimA = Assert.Single(await a.ClaimAsync(10, TimeSpan.FromMinutes(1), default));
        var claimB = Assert.Single(await b.ClaimAsync(10, TimeSpan.FromMinutes(1), default));   // the same ordering key in another scope does not block it
        Assert.Equal(ea.MessageId, claimA.MessageId);
        Assert.Equal(eb.MessageId, claimB.MessageId);

        await a.MarkFailedAsync(claimA, "poison", default);
        Assert.False(await b.RequeueFailedAsync(ea.MessageId, default));     // another scope cannot requeue or discard it
        Assert.False(await b.DiscardFailedAsync(ea.MessageId, default));
        Assert.Equal("failed", await StateAsync(ea.MessageId));
        Assert.True(await a.RequeueFailedAsync(ea.MessageId, default));

        await b.MarkSentAsync(claimB, default);
        Assert.Equal(0, await a.PurgeSentAsync(TimeSpan.Zero, default));
        Assert.Equal(1, await b.PurgeSentAsync(TimeSpan.Zero, default));
    }

    [Fact]
    public async Task The_writer_joins_an_npgsql_transaction_and_rejects_anything_else()
    {
        var store = NewStore();
        var writer = new PostgresOutboxWriter(store);
        Assert.Equal("postgres", writer.Provider);
        Assert.False(writer.CanJoin("not a transaction"));
        await Assert.ThrowsAsync<OutboxTransactionMismatchException>(() => writer.WriteAsync(new object(), Entry(), default));
        var entry = Entry();
        await using (var conn = await Source().OpenConnectionAsync())
        {
            await using var tx = await conn.BeginTransactionAsync();
            Assert.True(writer.CanJoin(tx));
            await writer.WriteAsync(tx, entry, default);
            await tx.RollbackAsync();
        }
        Assert.Null(await StateAsync(entry.MessageId));
    }

    [Fact]
    public async Task An_outbox_table_from_before_scopes_is_upgraded_and_keeps_its_rows()
    {
        var schema = "old_" + Guid.NewGuid().ToString("N")[..8];
        await using (var setup = Source().CreateCommand($"CREATE SCHEMA {schema}")) await setup.ExecuteNonQueryAsync();
        await using var source = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(pg.ConnectionString) { SearchPath = schema }.ConnectionString);
        var id = Guid.NewGuid();
        await using (var old = source.CreateCommand("""
            CREATE TABLE polytransit_outbox (seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, message_id uuid NOT NULL UNIQUE, contract text NOT NULL, endpoint text,
              ordering_key text, headers jsonb NOT NULL, body text NOT NULL, state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','sent','failed')),
              attempts integer NOT NULL DEFAULT 0, next_attempt_at timestamptz NOT NULL DEFAULT now(), lease_until timestamptz, claim_token text, last_error text,
              created_at timestamptz NOT NULL DEFAULT now(), sent_at timestamptz, failed_at timestamptz);
            CREATE INDEX polytransit_outbox_pending_idx ON polytransit_outbox (next_attempt_at, seq) WHERE state = 'pending';
            """)) await old.ExecuteNonQueryAsync();
        await using (var row = source.CreateCommand("INSERT INTO polytransit_outbox (message_id, contract, headers, body) VALUES ($1, 'c', '{}', '{}')")) { row.Parameters.AddWithValue(id); await row.ExecuteNonQueryAsync(); }

        var store = new PostgresOutboxStore(source);
        await store.EnsureSchemaAsync();
        await new PostgresOutboxStore(NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(pg.ConnectionString) { SearchPath = schema }.ConnectionString)).EnsureSchemaAsync();   // idempotent

        var claimed = Assert.Single(await store.ClaimAsync(10, TimeSpan.FromMinutes(1), default));   // the old row belongs to the default scope
        Assert.Equal(id, claimed.MessageId);
    }

    [Fact]
    public void The_embedded_schema_matches_the_shared_schema_file()
    {
        string Normalize(string s) => string.Join('\n', s.Split('\n').Where(l => !l.TrimStart().StartsWith("--")).Select(l => l.Trim()).Where(l => l.Length > 0));
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (!File.Exists(Path.Combine(dir.FullName, "docs", "outbox-postgres.sql"))) dir = dir.Parent!;
        Assert.Equal(Normalize(File.ReadAllText(Path.Combine(dir.FullName, "docs", "outbox-postgres.sql"))), Normalize(PostgresOutboxStore.Schema));
    }

    [Fact]
    public void The_embedded_functions_match_the_shared_functions_file()
    {
        string Normalize(string s) => string.Join('\n', s.Split('\n').Where(l => !l.TrimStart().StartsWith("--")).Select(l => l.Trim()).Where(l => l.Length > 0));
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (!File.Exists(Path.Combine(dir.FullName, "docs", "outbox-postgres-functions.sql"))) dir = dir.Parent!;
        Assert.Equal(Normalize(File.ReadAllText(Path.Combine(dir.FullName, "docs", "outbox-postgres-functions.sql"))), Normalize(PostgresOutboxStore.Functions));
    }

    [Fact]
    public async Task A_database_without_the_functions_names_the_migration()
    {
        var schema = "nofn_" + Guid.NewGuid().ToString("N")[..8];
        await using (var setup = Source().CreateCommand($"CREATE SCHEMA {schema}")) await setup.ExecuteNonQueryAsync();
        try
        {
            await using var source = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(pg.ConnectionString) { SearchPath = schema }.ConnectionString);
            await using (var table = source.CreateCommand(PostgresOutboxStore.Schema)) await table.ExecuteNonQueryAsync();   // the table only, as a direct-SQL installation had it
            var store = new PostgresOutboxStore(source, createSchema: false);
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => store.ClaimAsync(1, TimeSpan.FromMinutes(1), default));
            Assert.Contains("outbox-postgres-functions.sql", ex.Message);
            await using var connection = await source.OpenConnectionAsync();
            await using var tx = await connection.BeginTransactionAsync();
            var entry = new NewOutboxEntry(Guid.NewGuid(), "c", null, null, new Dictionary<string, string>(), "{}");
            ex = await Assert.ThrowsAsync<InvalidOperationException>(() => store.InsertAsync(tx, entry, default));
            Assert.Contains("outbox-postgres-functions.sql", ex.Message);
        }
        finally
        {
            await using var drop = Source().CreateCommand($"DROP SCHEMA {schema} CASCADE");
            await drop.ExecuteNonQueryAsync();
        }
    }

    [Fact]
    public async Task Creating_the_schema_never_overwrites_functions_a_newer_build_installed()
    {
        var schema = "rev_" + Guid.NewGuid().ToString("N")[..8];
        await using (var setup = Source().CreateCommand($"CREATE SCHEMA {schema}")) await setup.ExecuteNonQueryAsync();
        try
        {
            await using var source = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(pg.ConnectionString) { SearchPath = schema }.ConnectionString);
            await new PostgresOutboxStore(source).EnsureSchemaAsync();
            async Task<string?> Comment()
            {
                await using var read = source.CreateCommand("SELECT obj_description(to_regprocedure('polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text)'), 'pg_proc')");
                return (string?)await read.ExecuteScalarAsync();
            }
            Assert.Equal($"polytransit outbox functions revision {PostgresOutboxStore.FunctionsRevision}", await Comment());
            await using (var newer = source.CreateCommand("COMMENT ON FUNCTION polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text) IS 'polytransit outbox functions revision 99'"))
                await newer.ExecuteNonQueryAsync();
            await new PostgresOutboxStore(source).EnsureSchemaAsync();                       // a build with an older revision starts: leaves them alone
            Assert.Equal("polytransit outbox functions revision 99", await Comment());
        }
        finally
        {
            await using var drop = Source().CreateCommand($"DROP SCHEMA {schema} CASCADE");
            await drop.ExecuteNonQueryAsync();
        }
    }

    [Fact]
    public async Task A_writer_role_with_only_execute_on_enqueue_and_a_worker_role_with_only_execute_on_the_dispatcher_functions_work()
    {
        var store = NewStore();
        await store.EnsureSchemaAsync();
        var suffix = Guid.NewGuid().ToString("N")[..8];
        string writer = "pt954_w_" + suffix, worker = "pt954_d_" + suffix, scope = "roles-" + suffix;
        await using (var setup = Source().CreateCommand($"""
            CREATE ROLE {writer} LOGIN PASSWORD 'pw'; CREATE ROLE {worker} LOGIN PASSWORD 'pw';
            GRANT EXECUTE ON FUNCTION polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text) TO {writer};
            GRANT EXECUTE ON FUNCTION polytransit_outbox_claim_v1(text, integer, interval, text, integer, boolean), polytransit_outbox_complete_v1(text, uuid, text),
                polytransit_outbox_fail_v1(text, uuid, text, boolean, boolean, integer, double precision, double precision, double precision, text),
                polytransit_outbox_release_v1(text, uuid, text, boolean), polytransit_outbox_purge_v1(text, interval),
                polytransit_outbox_requeue_failed_v1(text, uuid), polytransit_outbox_discard_failed_v1(text, uuid) TO {worker};
            """)) await setup.ExecuteNonQueryAsync();
        try
        {
            NpgsqlDataSource As(string role) => NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(pg.ConnectionString) { Username = role, Password = "pw" }.ConnectionString);
            await using var writerSource = As(writer);
            await using var workerSource = As(worker);
            var writerStore = new PostgresOutboxStore(writerSource, createSchema: false, scope);
            var workerStore = new PostgresOutboxStore(workerSource, createSchema: false, scope);
            var ids = new[] { Guid.NewGuid(), Guid.NewGuid() };
            await using (var connection = await writerSource.OpenConnectionAsync())
            await using (var tx = await connection.BeginTransactionAsync())
            {
                foreach (var id in ids) await writerStore.InsertAsync(tx, new NewOutboxEntry(id, "c", null, null, new Dictionary<string, string>(), "{}"), default);
                await tx.CommitAsync();
            }
            await using (var read = writerSource.CreateCommand("SELECT count(*) FROM polytransit_outbox"))
                await Assert.ThrowsAsync<PostgresException>(() => read.ExecuteScalarAsync());           // no table privilege
            var claimed = await workerStore.ClaimAsync(10, TimeSpan.FromMinutes(1), default);
            Assert.Equal(2, claimed.Count);
            Assert.True(await workerStore.MarkSentAsync(claimed[0], default));
            Assert.True(await workerStore.MarkFailedAsync(claimed[1], "poison", default));
            Assert.True(await workerStore.RequeueFailedAsync(claimed[1].MessageId, default));
            Assert.True(await workerStore.DiscardFailedAsync(claimed[1].MessageId, default) is false);   // pending again, not failed
            Assert.Equal(1, await workerStore.PurgeSentAsync(TimeSpan.Zero, default));
        }
        finally
        {
            await using var cleanup = Source().CreateCommand($"DELETE FROM polytransit_outbox WHERE owner = '{scope}'; DROP OWNED BY {writer}; DROP ROLE {writer}; DROP OWNED BY {worker}; DROP ROLE {worker};");
            await cleanup.ExecuteNonQueryAsync();
        }
    }

    [Fact]
    public async Task The_row_commits_or_rolls_back_with_the_business_change()
    {
        var store = NewStore();
        await store.EnsureSchemaAsync();
        var table = "orders_" + Guid.NewGuid().ToString("N")[..8];
        await using (var setup = Source().CreateCommand($"CREATE TABLE {table} (id uuid PRIMARY KEY)")) await setup.ExecuteNonQueryAsync();

        async Task WriteAsync(Guid orderId, NewOutboxEntry entry, bool commit)
        {
            await using var conn = await Source().OpenConnectionAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await using (var cmd = new NpgsqlCommand($"INSERT INTO {table} VALUES ($1)", conn, tx)) { cmd.Parameters.AddWithValue(orderId); await cmd.ExecuteNonQueryAsync(); }
            await store.InsertAsync(tx, entry, default);
            if (commit) await tx.CommitAsync(); else await tx.RollbackAsync();
        }

        var committed = Entry(); var rolledBack = Entry();
        var o1 = Guid.NewGuid(); var o2 = Guid.NewGuid();
        await WriteAsync(o1, committed, commit: true);
        await WriteAsync(o2, rolledBack, commit: false);

        Assert.Equal("pending", await StateAsync(committed.MessageId));
        Assert.Null(await StateAsync(rolledBack.MessageId));                    // the message is gone with the business row
        await using var count = Source().CreateCommand($"SELECT count(*) FROM {table}");
        Assert.Equal(1L, await count.ExecuteScalarAsync());
    }

    [Fact]
    public async Task Concurrent_first_use_creates_the_schema_without_error()
    {
        await using var drop = Source().CreateCommand("DROP TABLE IF EXISTS polytransit_outbox");
        await drop.ExecuteNonQueryAsync();
        var stores = Enumerable.Range(0, 6).Select(_ => NewStore()).ToArray();
        await Task.WhenAll(stores.Select(s => s.EnsureSchemaAsync()));
    }

    [Fact]
    public async Task Writers_of_one_ordering_key_serialize_until_commit()
    {
        var store = NewStore();
        await store.EnsureSchemaAsync();
        var key = "k-" + Guid.NewGuid().ToString("N");
        await using var c1 = await Source().OpenConnectionAsync();
        await using var t1 = await c1.BeginTransactionAsync();
        await store.InsertAsync(t1, Entry(key: key), default);

        await using var c2 = await Source().OpenConnectionAsync();
        await using var t2 = await c2.BeginTransactionAsync();
        var second = store.InsertAsync(t2, Entry(key: key), default);
        await Task.Delay(300);
        Assert.False(second.IsCompleted);           // blocked behind the first writer of the key
        await t1.CommitAsync();
        await second.WaitAsync(TimeSpan.FromSeconds(10));
        await t2.CommitAsync();
    }

    [Fact]
    public async Task A_lost_claim_is_reported_and_an_interrupted_attempt_stays_counted()
    {
        var store = NewStore();
        var entry = Entry();
        await InsertAsync(store, entry);
        var claimed = (await store.ClaimAsync(1000, TimeSpan.FromMinutes(1), default)).Single(e => e.MessageId == entry.MessageId);
        Assert.True(await store.ReleaseAsync(claimed, attempted: true, default));
        Assert.False(await store.MarkSentAsync(claimed, default));       // the claim is gone
        var again = (await store.ClaimAsync(1000, TimeSpan.FromMinutes(1), default)).Single(e => e.MessageId == entry.MessageId);
        Assert.Equal(2, again.Attempts);                                  // attempted: true kept the count
        Assert.True(await store.ReleaseAsync(again, attempted: false, default));
        var third = (await store.ClaimAsync(1000, TimeSpan.FromMinutes(1), default)).Single(e => e.MessageId == entry.MessageId);
        Assert.Equal(2, third.Attempts);                                  // attempted: false refunded it
        await store.ReleaseAsync(third, false, default);
    }

    [Fact]
    public void Options_that_cannot_work_are_rejected()
    {
        Assert.Throws<ArgumentException>(() => Publisher(NewStore(), new RecordingTransport(), new OutboxOptions { MaxAttempts = 0 }));
        Assert.Throws<ArgumentException>(() => Publisher(NewStore(), new RecordingTransport(), new OutboxOptions { BatchSize = 0 }));
        Assert.Throws<ArgumentException>(() => Publisher(NewStore(), new RecordingTransport(), new OutboxOptions { Lease = TimeSpan.Zero }));
    }

    [Fact]
    public async Task A_committed_row_is_published_once_with_its_stored_message_id_headers_and_body()
    {
        var store = NewStore();
        var entry = Entry(key: null);
        await InsertAsync(store, entry);
        var transport = new RecordingTransport();
        var publisher = Publisher(store, transport);

        while (await publisher.DispatchOnceAsync(default)) { }

        var sent = Assert.Single(transport.Sent, m => m.Headers["x-message-id"] == entry.MessageId.ToString());
        Assert.Equal(entry.Body, System.Text.Encoding.UTF8.GetString(sent.Body.Span));
        Assert.Equal(entry.Headers, sent.Headers);
        Assert.Equal("sent", await StateAsync(entry.MessageId));
        Assert.False(await publisher.DispatchOnceAsync(default) && transport.Ids.Count(i => i == entry.MessageId.ToString()) > 1);
    }

    [Fact]
    public async Task A_command_row_keeps_its_endpoint()
    {
        var store = NewStore();
        var entry = Entry(contract: "orders.cancel-order", endpoint: "billing");
        await InsertAsync(store, entry);
        var transport = new RecordingTransport();
        while (await Publisher(store, transport).DispatchOnceAsync(default)) { }
        Assert.Equal("billing", transport.Sent.Single(m => m.Headers["x-message-id"] == entry.MessageId.ToString()).Endpoint);
    }

    [Fact]
    public async Task A_failing_broker_is_retried_with_the_same_message_id_until_it_confirms()
    {
        var store = NewStore();
        var entry = Entry();
        await InsertAsync(store, entry);
        var transport = new RecordingTransport
        {
            Fail = (m, attempt) => m.Headers["x-message-id"] == entry.MessageId.ToString() && attempt < 3 ? new TransportUnavailableException("broker down") : null,
        };
        var publisher = Publisher(store, transport);

        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await StateAsync(entry.MessageId) == "sent"; }, TimeSpan.FromSeconds(10)));

        Assert.Equal(1, await AttemptsAsync(entry.MessageId));                                          // the two outages were not charged: only the successful claim counts
        Assert.Single(transport.Sent, m => m.Headers["x-message-id"] == entry.MessageId.ToString());   // published once, after two failures, same id each try
    }

    [Fact]
    public async Task A_long_broker_outage_never_poisons_committed_messages_but_other_failures_still_do()
    {
        var store = NewStore();
        var outage = Entry();
        var rejected = Entry();
        var missing = Entry();
        await InsertAsync(store, outage, rejected, missing);
        var outageCalls = 0;
        var transport = new RecordingTransport
        {
            Fail = (m, _) =>
            {
                var id = m.Headers["x-message-id"];
                if (id == outage.MessageId.ToString()) { Interlocked.Increment(ref outageCalls); return new TransportUnavailableException("broker down"); }
                return id == missing.MessageId.ToString() ? new TransportResourceMissingException("topic", "no such topic") : new PublishRejectedException("nack");
            },
        };
        var options = new OutboxOptions { BatchSize = 50, Lease = TimeSpan.FromMinutes(1), MaxAttempts = 3, RetryInitialDelay = TimeSpan.Zero, RetryMaxDelay = TimeSpan.Zero };
        var publisher = Publisher(store, transport, options);

        // The outage row is retried (at least a second apart) well past MaxAttempts while the other two reach poison.
        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return Volatile.Read(ref outageCalls) >= 5 && await StateAsync(rejected.MessageId) == "failed" && await StateAsync(missing.MessageId) == "failed"; }, TimeSpan.FromSeconds(30)));
        Assert.Equal("pending", await StateAsync(outage.MessageId));
        Assert.True(await AttemptsAsync(outage.MessageId) <= 1);                                       // refunded each time: never reaches MaxAttempts
        Assert.Equal(3, await AttemptsAsync(rejected.MessageId));                                      // a rejection is charged and poisons
        Assert.Equal(3, await AttemptsAsync(missing.MessageId));                                       // so is a missing destination (a permanent cause)
    }

    [Fact]
    public async Task A_message_that_never_publishes_becomes_poison_and_can_be_requeued()
    {
        var store = NewStore();
        var entry = Entry();
        await InsertAsync(store, entry);
        var transport = new RecordingTransport { Fail = (_, _) => new PublishRejectedException("nack") };
        var publisher = Publisher(store, transport);

        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await StateAsync(entry.MessageId) == "failed"; }, TimeSpan.FromSeconds(10)));
        var callsAtPoison = transport.Calls;
        await publisher.DispatchOnceAsync(default);
        Assert.Equal(callsAtPoison, transport.Calls);                            // poison is not retried automatically
        Assert.Equal(3, await AttemptsAsync(entry.MessageId));

        transport.Fail = (_, _) => null;
        Assert.True(await store.RequeueFailedAsync(entry.MessageId, default));
        Assert.False(await store.RequeueFailedAsync(entry.MessageId, default));  // no longer failed
        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await StateAsync(entry.MessageId) == "sent"; }, TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task A_crashed_dispatchers_claim_is_recovered_after_its_lease()
    {
        var store = NewStore();
        var entry = Entry();
        await InsertAsync(store, entry);

        var first = await store.ClaimAsync(1000, TimeSpan.FromSeconds(1), default);        // "crashes": never records a result
        Assert.Contains(first, e => e.MessageId == entry.MessageId);
        var during = await store.ClaimAsync(1000, TimeSpan.FromSeconds(1), default);
        Assert.DoesNotContain(during, e => e.MessageId == entry.MessageId);               // still leased

        await Task.Delay(1300);
        var after = await store.ClaimAsync(1000, TimeSpan.FromMinutes(1), default);
        var again = Assert.Single(after, e => e.MessageId == entry.MessageId);
        Assert.Equal(2, again.Attempts);                                                  // the crashed claim counted
        await store.MarkSentAsync(first.Single(e => e.MessageId == entry.MessageId), default);   // a stale result from the old claim is ignored
        Assert.Equal("pending", await StateAsync(entry.MessageId));
        await store.MarkSentAsync(again, default);
        Assert.Equal("sent", await StateAsync(entry.MessageId));
    }

    [Fact]
    public async Task A_message_claimed_too_often_without_a_result_is_poison_and_not_published()
    {
        var store = NewStore();
        var entry = Entry();
        await InsertAsync(store, entry);
        for (var i = 0; i < 4; i++)
        {
            Assert.Contains(await store.ClaimAsync(1000, TimeSpan.FromMilliseconds(1), default), e => e.MessageId == entry.MessageId);
            await Task.Delay(20);
        }
        var transport = new RecordingTransport();
        await Publisher(store, transport).DispatchOnceAsync(default);
        Assert.Equal("failed", await StateAsync(entry.MessageId));
        Assert.DoesNotContain(entry.MessageId.ToString(), transport.Ids);
    }

    [Fact]
    public async Task An_ordering_key_publishes_one_at_a_time_in_order_and_other_keys_are_not_held_back()
    {
        var store = NewStore();
        var key = "agg-" + Guid.NewGuid().ToString("N")[..8];
        var a = Entry(key: key); var b = Entry(key: key); var c = Entry(key: key);
        var other = Entry(key: "other-" + Guid.NewGuid().ToString("N")[..8]);
        await InsertAsync(store, a, b, c, other);
        var failA = true;
        var transport = new RecordingTransport { Fail = (m, _) => failA && m.Headers["x-message-id"] == a.MessageId.ToString() ? new TransportUnavailableException("down") : null };
        var options = new OutboxOptions { BatchSize = 50, MaxAttempts = 5, RetryInitialDelay = TimeSpan.FromMilliseconds(300), RetryMaxDelay = TimeSpan.FromMilliseconds(300) };
        var publisher = Publisher(store, transport, options);

        await publisher.DispatchOnceAsync(default);                                       // a fails, b and c must not overtake it
        Assert.Contains(other.MessageId.ToString(), transport.Ids);
        Assert.DoesNotContain(b.MessageId.ToString(), transport.Ids);
        Assert.DoesNotContain(c.MessageId.ToString(), transport.Ids);

        failA = false;
        var published = new List<string>();
        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await StateAsync(c.MessageId) == "sent"; }, TimeSpan.FromSeconds(15)));
        var order = transport.Ids.Where(i => new[] { a, b, c }.Any(x => x.MessageId.ToString() == i)).ToList();
        Assert.Equal(new[] { a, b, c }.Select(x => x.MessageId.ToString()), order);
    }

    [Fact]
    public async Task A_poison_message_blocks_its_key_until_it_is_discarded()
    {
        var store = NewStore();
        var key = "agg-" + Guid.NewGuid().ToString("N")[..8];
        var poison = Entry(key: key); var next = Entry(key: key);
        await InsertAsync(store, poison, next);
        var transport = new RecordingTransport { Fail = (m, _) => m.Headers["x-message-id"] == poison.MessageId.ToString() ? new PublishRejectedException("nack") : null };
        var publisher = Publisher(store, transport);

        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await StateAsync(poison.MessageId) == "failed"; }, TimeSpan.FromSeconds(10)));
        await publisher.DispatchOnceAsync(default);
        Assert.Equal("pending", await StateAsync(next.MessageId));                         // blocked behind the poison row

        Assert.True(await store.DiscardFailedAsync(poison.MessageId, default));
        Assert.Null(await StateAsync(poison.MessageId));
        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await StateAsync(next.MessageId) == "sent"; }, TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task Each_round_claims_at_most_one_batch()
    {
        var store = NewStore();
        var key = "batch-" + Guid.NewGuid().ToString("N")[..8];
        var rows = Enumerable.Range(0, 25).Select(_ => Entry(contract: "orders.batch-" + key)).ToArray();
        await InsertAsync(store, rows);
        var claimed = await store.ClaimAsync(10, TimeSpan.FromMinutes(1), default);
        Assert.Equal(10, claimed.Count);
        Assert.True(claimed.Zip(claimed.Skip(1)).All(p => p.First.Seq < p.Second.Seq));   // oldest first
        foreach (var e in claimed) await store.ReleaseAsync(e, false, default);
    }

    [Fact]
    public async Task Several_dispatchers_publish_every_message_exactly_once()
    {
        var contract = "orders.multi-" + Guid.NewGuid().ToString("N")[..8];
        var rows = Enumerable.Range(0, 200).Select(_ => Entry(contract: contract)).ToArray();
        await InsertAsync(NewStore(), rows);
        var transport = new RecordingTransport();
        var options = new OutboxOptions { BatchSize = 15, MaxAttempts = 3 };

        async Task RunAsync()
        {
            var publisher = Publisher(NewStore(), transport, options);   // each "instance" has its own store and connection pool
            var idle = 0;
            while (idle < 3) idle = await publisher.DispatchOnceAsync(default) ? 0 : idle + 1;
        }
        await Task.WhenAll(RunAsync(), RunAsync(), RunAsync());

        var mine = transport.Sent.Where(m => m.ContractName == contract).Select(m => m.Headers["x-message-id"]).ToList();
        Assert.Equal(200, mine.Count);
        Assert.Equal(200, mine.Distinct().Count());
    }

    [Fact]
    public async Task Concurrent_claims_never_hand_the_same_row_to_two_holders()
    {
        var contract = "orders.claim-" + Guid.NewGuid().ToString("N")[..8];
        var scope = "claims-" + Guid.NewGuid().ToString("N")[..8];   // nothing else (other tests' dispatchers) shares these rows
        PostgresOutboxStore ScopedStore() => new(Source(), scope: scope);
        await InsertAsync(ScopedStore(), Enumerable.Range(0, 120).Select(_ => Entry(contract: contract)).ToArray());

        async Task<List<OutboxEntry>> DrainAsync()
        {
            var store = ScopedStore();
            var mine = new List<OutboxEntry>();
            while (await store.ClaimAsync(7, TimeSpan.FromMinutes(5), default) is { Count: > 0 } batch) mine.AddRange(batch.Where(e => e.Contract == contract));
            return mine;
        }
        var perWorker = await Task.WhenAll(Enumerable.Range(0, 6).Select(_ => Task.Run(DrainAsync)));
        var all = perWorker.SelectMany(x => x).ToList();

        Assert.Equal(120, all.Count);
        Assert.Equal(120, all.Select(e => e.MessageId).Distinct().Count());
        Assert.True(perWorker.Count(w => w.Count > 0) > 1);   // more than one holder really took rows
        Assert.All(all, e => Assert.Equal(1, e.Attempts));
    }

    [Fact]
    public async Task A_stale_holder_cannot_record_a_result_after_its_lease_was_taken_over()
    {
        var store = new PostgresOutboxStore(Source(), scope: "fence-" + Guid.NewGuid().ToString("N")[..8]);
        var entry = Entry();
        await InsertAsync(store, entry);
        var first = Assert.Single(await store.ClaimAsync(500, TimeSpan.FromMilliseconds(100), default), e => e.MessageId == entry.MessageId);
        await Task.Delay(300);
        var second = Assert.Single(await store.ClaimAsync(500, TimeSpan.FromMinutes(1), default), e => e.MessageId == entry.MessageId);
        Assert.NotEqual(first.ClaimToken, second.ClaimToken);
        Assert.Equal(2, second.Attempts);

        Assert.False(await store.MarkSentAsync(first, default));       // fenced out by the token
        Assert.False(await store.MarkFailedAsync(first, "late", default));
        Assert.Equal("pending", await StateAsync(entry.MessageId));
        Assert.True(await store.MarkSentAsync(second, default));
    }

    /// <summary>Records the result of every store call but loses MarkSent, as a crash or a database error right after the broker confirm would.</summary>
    private sealed class LosesMarkSent(IOutboxStore inner) : IOutboxStore
    {
        public int Lost;
        public string Scope => inner.Scope;
        public Task<IReadOnlyList<OutboxEntry>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken ct) => inner.ClaimAsync(batchSize, lease, ct);
        public Task<bool> MarkSentAsync(OutboxEntry entry, CancellationToken ct) { Interlocked.Increment(ref Lost); throw new InvalidOperationException("database unavailable"); }
        public Task<bool> MarkRetryAsync(OutboxEntry entry, TimeSpan delay, string error, CancellationToken ct) => inner.MarkRetryAsync(entry, delay, error, ct);
        public bool RefundsNotSent => inner.RefundsNotSent;
        public Task<bool> MarkNotSentAsync(OutboxEntry entry, TimeSpan scheduledDelay, TimeSpan minDelay, TimeSpan maxDelay, string error, CancellationToken ct) => inner.MarkNotSentAsync(entry, scheduledDelay, minDelay, maxDelay, error, ct);
        public Task<bool> MarkFailedAsync(OutboxEntry entry, string error, CancellationToken ct) => inner.MarkFailedAsync(entry, error, ct);
        public Task<bool> ReleaseAsync(OutboxEntry entry, bool attempted, CancellationToken ct) => inner.ReleaseAsync(entry, attempted, ct);
        public Task<int> PurgeSentAsync(TimeSpan retention, CancellationToken ct) => inner.PurgeSentAsync(retention, ct);
        public Task<bool> RequeueFailedAsync(Guid messageId, CancellationToken ct) => inner.RequeueFailedAsync(messageId, ct);
        public Task<bool> DiscardFailedAsync(Guid messageId, CancellationToken ct) => inner.DiscardFailedAsync(messageId, ct);
    }

    [Fact]
    public async Task A_lost_confirm_record_means_redelivery_with_the_same_message_id_never_exactly_once()
    {
        var real = new PostgresOutboxStore(Source(), scope: "redeliver-" + Guid.NewGuid().ToString("N")[..8]);
        var entry = Entry();
        await InsertAsync(real, entry);
        var transport = new RecordingTransport();
        var options = new OutboxOptions { BatchSize = 500, Lease = TimeSpan.FromMilliseconds(300), MaxAttempts = 5 };

        // 1st dispatcher: the broker confirms, but "sent" is never recorded (crash after the confirm).
        var flaky = new LosesMarkSent(real);
        try { await Publisher(flaky, transport, options).DispatchOnceAsync(default); } catch (InvalidOperationException) { }
        Assert.Equal(1, flaky.Lost);
        Assert.Equal(1, transport.Ids.Count(i => i == entry.MessageId.ToString()));
        Assert.Equal("pending", await StateAsync(entry.MessageId));

        // After the lease another dispatcher publishes it again: same id, now recorded as sent.
        await Task.Delay(500);
        Assert.True(await UntilAsync(async () => { await Publisher(real, transport, options).DispatchOnceAsync(default); return await StateAsync(entry.MessageId) == "sent"; }, TimeSpan.FromSeconds(10)));
        Assert.Equal(2, transport.Ids.Count(i => i == entry.MessageId.ToString()));
    }

    [Fact]
    public async Task Sent_rows_are_purged_after_the_retention_and_pending_or_failed_rows_never_are()
    {
        var store = NewStore();
        var sent = Entry(); var pending = Entry(key: "held-" + Guid.NewGuid().ToString("N")[..8]);
        await InsertAsync(store, sent, pending);
        var claimed = (await store.ClaimAsync(1000, TimeSpan.FromMinutes(1), default)).Single(e => e.MessageId == sent.MessageId);
        await store.MarkSentAsync(claimed, default);
        foreach (var other in await store.ClaimAsync(1000, TimeSpan.FromMinutes(1), default)) if (other.MessageId != sent.MessageId) await store.ReleaseAsync(other, false, default);

        await store.PurgeSentAsync(TimeSpan.FromHours(1), default);
        Assert.Equal("sent", await StateAsync(sent.MessageId));                            // within retention
        await Task.Delay(50);
        Assert.True(await store.PurgeSentAsync(TimeSpan.FromMilliseconds(10), default) >= 1);
        Assert.Null(await StateAsync(sent.MessageId));
        Assert.Equal("pending", await StateAsync(pending.MessageId));
    }
}

/// <summary>The whole path: your transaction, the outbox row, the dispatcher, a real broker, a consuming application.</summary>
public class OutboxEndToEndTests(TestRegistry registry, RabbitMqFixture rabbit, PostgresFixture pg)
    : IClassFixture<TestRegistry>, IClassFixture<RabbitMqFixture>, IClassFixture<PostgresFixture>
{
    private readonly RabbitMqFixture _rabbit = rabbit;
    private readonly PostgresFixture _pg = pg;

    private static async Task<bool> UntilAsync(Func<bool> cond, TimeSpan wait) => await Raw.UntilAsync(cond, wait);

    [Fact]
    public async Task A_committed_message_reaches_a_consumer_and_a_rolled_back_one_does_not()
    {
        await using var consumer = await TestApp.StartAsync(registry, _rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var producer = await TestApp.StartAsync(registry, _rabbit, "producer", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.UseOutboxPostgres(_pg.ConnectionString, x => x.PollInterval = TimeSpan.FromMilliseconds(100));
        });
        var outbox = producer.Services.GetRequiredService<IPostgresOutbox>();
        var source = NpgsqlDataSource.Create(_pg.ConnectionString);

        var committed = new OrderSubmitted(Guid.NewGuid(), 10m, DateTimeOffset.UtcNow);
        var rolledBack = new OrderSubmitted(Guid.NewGuid(), 20m, DateTimeOffset.UtcNow);
        await using (var conn = await source.OpenConnectionAsync())
        {
            await using var tx = await conn.BeginTransactionAsync();
            await outbox.EnqueueAsync(tx, committed, new OutboxEnqueueOptions { CorrelationId = "order-1", OrderingKey = "order-" + committed.OrderId });
            await tx.CommitAsync();
        }
        await using (var conn = await source.OpenConnectionAsync())
        {
            await using var tx = await conn.BeginTransactionAsync();
            await outbox.EnqueueAsync(tx, rolledBack);
            await tx.RollbackAsync();
        }

        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == committed.OrderId), TimeSpan.FromSeconds(20)));
        await Task.Delay(500);
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == rolledBack.OrderId);
        var got = consumer.Received.Messages.Single(m => m.Message.OrderId == committed.OrderId);
        Assert.Equal("order-1", got.CorrelationId);
        Assert.Equal(producer.Name, got.Source);
    }

    [Fact]
    public async Task The_storage_neutral_IMessageOutbox_delivers_through_the_postgres_provider_and_rejects_foreign_transactions()
    {
        await using var consumer = await TestApp.StartAsync(registry, _rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var producer = await TestApp.StartAsync(registry, _rabbit, "producer", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.UseOutboxPostgres(_pg.ConnectionString, x => x.PollInterval = TimeSpan.FromMilliseconds(100), scope: "neutral-" + Guid.NewGuid().ToString("N")[..8]);
        });
        var outbox = producer.Services.GetRequiredService<IMessageOutbox>();
        var source = NpgsqlDataSource.Create(_pg.ConnectionString);
        var order = new OrderSubmitted(Guid.NewGuid(), 30m, DateTimeOffset.UtcNow);

        await Assert.ThrowsAsync<OutboxTransactionMismatchException>(() => outbox.EnqueueAsync("not a transaction", order));
        await using (var conn = await source.OpenConnectionAsync())
        {
            await using var tx = await conn.BeginTransactionAsync();
            await outbox.EnqueueAsync(tx, order);
            await tx.CommitAsync();
        }
        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(20)));
    }

    [Fact]
    public async Task The_new_registration_with_the_applications_own_data_source_and_no_first_use_ddl_delivers()
    {
        await new PostgresOutboxStore(NpgsqlDataSource.Create(_pg.ConnectionString)).EnsureSchemaAsync();   // the "migration", applied ahead of time
        var appSource = NpgsqlDataSource.Create(_pg.ConnectionString);

        await using var consumer = await TestApp.StartAsync(registry, _rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var producer = await TestApp.StartAsync(registry, _rabbit, "producer", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.UseOutbox(b => b.UsePostgres(appSource, createSchema: false, scope: "own-ds-" + Guid.NewGuid().ToString("N")[..8]), x => x.PollInterval = TimeSpan.FromMilliseconds(100));
        });
        var order = new OrderSubmitted(Guid.NewGuid(), 40m, DateTimeOffset.UtcNow);
        await using (var conn = await appSource.OpenConnectionAsync())
        {
            await using var tx = await conn.BeginTransactionAsync();
            await producer.Services.GetRequiredService<IMessageOutbox>().EnqueueAsync(tx, order);
            await tx.CommitAsync();
        }
        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(20)));
    }

    [Fact]
    public async Task A_message_that_breaks_its_contract_fails_inside_the_transaction_and_stores_nothing()
    {
        await using var producer = await TestApp.StartAsync(registry, _rabbit, "producer", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.UseOutboxPostgres(_pg.ConnectionString);
        });
        var outbox = producer.Services.GetRequiredService<IPostgresOutbox>();
        var source = NpgsqlDataSource.Create(_pg.ConnectionString);
        await using var conn = await source.OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        await Assert.ThrowsAsync<ContractValidationException>(() =>
            outbox.EnqueueAsync(tx, new OrderSubmitted(Guid.NewGuid(), -5m, DateTimeOffset.UtcNow)));   // negative total: not allowed by the contract
        await tx.RollbackAsync();
    }

    [Fact]
    public async Task A_message_enqueued_while_the_broker_is_down_is_delivered_when_it_returns()
    {
        await using var consumer = await TestApp.StartAsync(registry, _rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var producer = await TestApp.StartAsync(registry, _rabbit, "producer", o =>
        {
            o.AddPublisher<OrderSubmitted>();
            o.UseOutboxPostgres(_pg.ConnectionString, x =>
            {
                x.PollInterval = TimeSpan.FromMilliseconds(100);
                x.RetryInitialDelay = TimeSpan.FromMilliseconds(200);
                x.RetryMaxDelay = TimeSpan.FromSeconds(1);
                x.MaxAttempts = 100;
            });
        }, tune: r => r.ConfirmTimeout = TimeSpan.FromSeconds(2));
        var outbox = producer.Services.GetRequiredService<IPostgresOutbox>();
        var source = NpgsqlDataSource.Create(_pg.ConnectionString);
        var order = new OrderSubmitted(Guid.NewGuid(), 42m, DateTimeOffset.UtcNow);

        await _rabbit.PauseAsync();
        try
        {
            await using var conn = await source.OpenConnectionAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await outbox.EnqueueAsync(tx, order);                                    // the business transaction does not need the broker
            await tx.CommitAsync();
            await Task.Delay(4000);
            Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == order.OrderId);
        }
        finally { await _rabbit.UnpauseAsync(); }

        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == order.OrderId), TimeSpan.FromSeconds(60)));
    }

    // ---- Separate dispatcher worker (PT-712) ----

    private static string NewScope() => "worker-" + Guid.NewGuid().ToString("N")[..8];

    private Task<TestApp> StartWriterAsync(string scope) => TestApp.StartAsync(registry, _rabbit, "writer", o =>
    {
        o.AddPublisher<OrderSubmitted>();
        o.UseOutbox(b => b.UsePostgres(_pg.ConnectionString, scope: scope), x => x.Mode = OutboxMode.WriterOnly);
    });

    /// <summary>A dispatcher-only worker: it declares no message types and has no access to the application's process, only to its outbox database.</summary>
    private Task<TestApp> StartWorkerAsync(string scope, string? name = null, Action<OutboxOptions>? tune = null) => TestApp.StartAsync(registry, _rabbit, "worker", o =>
        o.UseOutbox(b => b.UsePostgres(_pg.ConnectionString, createSchema: false, scope: scope), x =>
        {
            x.Mode = OutboxMode.DispatcherOnly;
            x.PollInterval = TimeSpan.FromMilliseconds(100);
            x.RetryInitialDelay = TimeSpan.FromMilliseconds(200);
            x.RetryMaxDelay = TimeSpan.FromSeconds(1);
            x.MaxAttempts = 100;
            tune?.Invoke(x);
        }), name: name);

    private static async Task CommitAsync(TestApp writer, string connectionString, OrderSubmitted order, bool commit = true)
    {
        await using var conn = await NpgsqlDataSource.Create(connectionString).OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        await writer.Services.GetRequiredService<IMessageOutbox>().EnqueueAsync(tx, order);
        if (commit) await tx.CommitAsync(); else await tx.RollbackAsync();
    }

    [Fact]
    public async Task A_writer_only_application_commits_and_an_independent_worker_delivers_after_commit_and_never_after_a_rollback()
    {
        var scope = NewScope();
        await using var consumer = await TestApp.StartAsync(registry, _rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var writer = await StartWriterAsync(scope);
        Assert.DoesNotContain(writer.Services.GetServices<Microsoft.Extensions.Hosting.IHostedService>(), h => h is OutboxDispatcher);   // the application runs no dispatcher
        var committed = new OrderSubmitted(Guid.NewGuid(), 10m, DateTimeOffset.UtcNow);
        var rolledBack = new OrderSubmitted(Guid.NewGuid(), 20m, DateTimeOffset.UtcNow);
        await CommitAsync(writer, _pg.ConnectionString, committed);
        await CommitAsync(writer, _pg.ConnectionString, rolledBack, commit: false);

        await Task.Delay(1500);
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == committed.OrderId);   // nothing publishes without the worker

        await using var worker = await StartWorkerAsync(scope);
        Assert.Null(worker.Services.GetService<IMessageOutbox>());       // a worker has no write API
        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == committed.OrderId), TimeSpan.FromSeconds(30)));
        await Task.Delay(500);
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == rolledBack.OrderId);
        Assert.Single(consumer.Received.Messages, m => m.Message.OrderId == committed.OrderId);
    }

    [Fact]
    public async Task A_worker_that_is_restarted_and_a_broker_outage_lose_no_records()
    {
        var scope = NewScope();
        await using var consumer = await TestApp.StartAsync(registry, _rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var writer = await StartWriterAsync(scope);
        var first = new OrderSubmitted(Guid.NewGuid(), 1m, DateTimeOffset.UtcNow);
        var second = new OrderSubmitted(Guid.NewGuid(), 2m, DateTimeOffset.UtcNow);
        var third = new OrderSubmitted(Guid.NewGuid(), 3m, DateTimeOffset.UtcNow);

        var worker = await StartWorkerAsync(scope);
        await CommitAsync(writer, _pg.ConnectionString, first);
        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == first.OrderId), TimeSpan.FromSeconds(30)));
        await worker.DisposeAsync();                                           // the worker goes away; the application keeps committing
        await CommitAsync(writer, _pg.ConnectionString, second);
        await Task.Delay(1000);
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == second.OrderId);

        await using var restarted = await StartWorkerAsync(scope, tune: x => { });
        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == second.OrderId), TimeSpan.FromSeconds(30)));

        await _rabbit.PauseAsync();                                           // broker outage while a record is committed
        try
        {
            await CommitAsync(writer, _pg.ConnectionString, third);
            await Task.Delay(3000);
            Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == third.OrderId);
        }
        finally { await _rabbit.UnpauseAsync(); }
        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == third.OrderId), TimeSpan.FromSeconds(60)));
        Assert.Contains(consumer.Received.Messages, m => m.Message.OrderId == first.OrderId);   // delivery is at-least-once: a redelivery after the restart is allowed, a loss is not
    }

    [Fact]
    public async Task A_worker_delivers_only_its_own_scope_and_two_workers_of_one_scope_deliver_each_message_once()
    {
        var scopeA = NewScope();
        var scopeB = NewScope();
        await using var consumer = await TestApp.StartAsync(registry, _rabbit, "consumer", o => o.AddConsumer<OrderSubmitted, RecordingOrderConsumer>());
        await using var writerA = await StartWriterAsync(scopeA);
        await using var writerB = await StartWriterAsync(scopeB);
        var orders = Enumerable.Range(0, 20).Select(i => new OrderSubmitted(Guid.NewGuid(), i, DateTimeOffset.UtcNow)).ToArray();
        var foreign = new OrderSubmitted(Guid.NewGuid(), 99m, DateTimeOffset.UtcNow);
        foreach (var o in orders) await CommitAsync(writerA, _pg.ConnectionString, o);
        await CommitAsync(writerB, _pg.ConnectionString, foreign);

        await using var worker1 = await StartWorkerAsync(scopeA);
        await using var worker2 = await StartWorkerAsync(scopeA);
        Assert.True(await UntilAsync(() => orders.All(o => consumer.Received.Messages.Any(m => m.Message.OrderId == o.OrderId)), TimeSpan.FromSeconds(60)));
        await Task.Delay(1500);
        foreach (var o in orders) Assert.Single(consumer.Received.Messages, m => m.Message.OrderId == o.OrderId);   // claims never overlapped
        Assert.DoesNotContain(consumer.Received.Messages, m => m.Message.OrderId == foreign.OrderId);               // scope B is untouched

        await using var workerB = await StartWorkerAsync(scopeB);
        Assert.True(await UntilAsync(() => consumer.Received.Messages.Any(m => m.Message.OrderId == foreign.OrderId), TimeSpan.FromSeconds(30)));
    }
}
