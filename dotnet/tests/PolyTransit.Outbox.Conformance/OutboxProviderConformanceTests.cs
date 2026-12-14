using Microsoft.Extensions.Logging.Abstractions;
using PolyTransit.Client.Outbox;
using PolyTransit.Outbox;
using PolyTransit.Transport;

namespace PolyTransit.Outbox.Conformance;

/// <summary>
/// The conformance suite every outbox storage provider must pass (PT-716, ADR 014, docs/outbox-provider-conformance.md). A provider's test project subclasses
/// this and implements <see cref="CreateHarnessAsync"/>; the tests run against the real database. They assert <b>at-least-once</b> delivery with a stable
/// message id and never exactly-once. Dispatch goes through the real <see cref="OutboxBatchPublisher"/> with a stand-in transport: persistence is not the broker.
/// </summary>
public abstract class OutboxProviderConformanceTests
{
    /// <summary>Creates a fresh harness (and its database objects) for one test.</summary>
    protected abstract Task<IOutboxProviderHarness> CreateHarnessAsync();

    /// <summary>The lease the suite uses when it needs one to expire. Raise it for a provider with a coarse clock.</summary>
    protected virtual TimeSpan ShortLease => TimeSpan.FromMilliseconds(400);

    /// <summary>How long to wait after <see cref="ShortLease"/> before expecting expiry.</summary>
    protected virtual TimeSpan LeaseGrace => TimeSpan.FromMilliseconds(500);

    private static readonly TimeSpan Long = TimeSpan.FromMinutes(5);

    private static string NewScope() => "conf-" + Guid.NewGuid().ToString("N")[..10];

    private static NewOutboxEntry Entry(string? key = null, string? endpoint = null, string? body = null, string contract = "orders.order-submitted")
    {
        var id = Guid.NewGuid();
        return new NewOutboxEntry(id, contract, endpoint, key,
            new Dictionary<string, string> { ["x-message-id"] = id.ToString(), ["x-message-type"] = contract, ["x-messaging-protocol-version"] = "1" },
            body ?? $$$"""{"messageId":"{{{id}}}","messageType":"{{{contract}}}","payload":{"n":1}}""");
    }

    private static async Task WriteAsync(IOutboxProviderHarness h, OutboxProviderSession s, params NewOutboxEntry[] entries)
    {
        await using var uow = await h.BeginAsync();
        foreach (var e in entries) await s.Writer.WriteAsync(uow.Transaction, e, default);
        await uow.CommitAsync();
    }

    private static OutboxBatchPublisher Dispatcher(OutboxProviderSession s, ConformanceTransport t, OutboxOptions? o = null) =>
        new(s.Store, t, o ?? Options(), NullLogger<OutboxBatchPublisher>.Instance);

    private static OutboxOptions Options(TimeSpan? lease = null, int maxAttempts = 3) => new()
    {
        BatchSize = 50, Lease = lease ?? Long, MaxAttempts = maxAttempts,
        RetryInitialDelay = TimeSpan.FromMilliseconds(50), RetryMaxDelay = TimeSpan.FromMilliseconds(200), RetryBackoffFactor = 2,
    };

    private static async Task<bool> UntilAsync(Func<Task<bool>> condition, TimeSpan wait)
    {
        var end = DateTime.UtcNow + wait;
        while (DateTime.UtcNow < end) { if (await condition()) return true; await Task.Delay(25); }
        return await condition();
    }

    // ---- Atomicity and transaction participation ----

    [Fact]
    public async Task A_commit_makes_the_business_row_and_the_message_visible_together()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        var orderId = Guid.NewGuid();
        await using (var uow = await h.BeginAsync())
        {
            await uow.AddBusinessRowAsync(orderId);
            await s.Writer.WriteAsync(uow.Transaction, entry, default);
            Assert.Empty(await s.Store.ClaimAsync(10, Long, default));   // not claimable before the commit
            await uow.CommitAsync();
        }
        Assert.True(await h.BusinessRowExistsAsync(orderId));
        Assert.Equal(OutboxState.Pending, await h.GetStateAsync(entry.MessageId));
        Assert.Equal(entry.MessageId, Assert.Single(await s.Store.ClaimAsync(10, Long, default)).MessageId);
    }

    [Fact]
    public async Task A_rollback_discards_the_business_row_and_the_message_together()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        var orderId = Guid.NewGuid();
        await using (var uow = await h.BeginAsync())
        {
            await uow.AddBusinessRowAsync(orderId);
            await s.Writer.WriteAsync(uow.Transaction, entry, default);
            await uow.RollbackAsync();
        }
        Assert.False(await h.BusinessRowExistsAsync(orderId));
        Assert.Null(await h.GetStateAsync(entry.MessageId));
        Assert.Empty(await s.Store.ClaimAsync(10, Long, default));
    }

    [Fact]
    public async Task A_transaction_that_is_not_the_providers_is_rejected_and_nothing_is_written()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        Assert.False(s.Writer.CanJoin(new object()));
        Assert.False(s.Writer.CanJoin("a string"));
        var ex = await Assert.ThrowsAsync<OutboxTransactionMismatchException>(() => s.Writer.WriteAsync(new object(), entry, default));
        Assert.Equal(s.Writer.Provider, ex.Provider);
        Assert.Null(await h.GetStateAsync(entry.MessageId));
    }

    [Fact]
    public async Task A_transaction_on_a_different_database_is_rejected_and_nothing_is_written()
    {
        await using var h = await CreateHarnessAsync();
        if (h.OtherResourceUnsupported) return;   // documented capability exception, declared by the provider
        await using var other = await h.BeginOtherResourceAsync();
        Assert.NotNull(other);                    // otherwise the provider must be able to model one
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        Assert.False(s.Writer.CanJoin(other.Transaction));
        await Assert.ThrowsAsync<OutboxTransactionMismatchException>(() => s.Writer.WriteAsync(other.Transaction, entry, default));
        await other.CommitAsync();
        Assert.Null(await h.GetStateAsync(entry.MessageId));
    }

    [Fact]
    public async Task A_writer_never_ends_the_callers_transaction()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var a = Entry(); var b = Entry();
        await using var uow = await h.BeginAsync();
        await s.Writer.WriteAsync(uow.Transaction, a, default);
        await s.Writer.WriteAsync(uow.Transaction, b, default);   // still usable: the first write did not commit or roll back
        await uow.RollbackAsync();                                // and the caller's decision wins for both
        Assert.Null(await h.GetStateAsync(a.MessageId));
        Assert.Null(await h.GetStateAsync(b.MessageId));
    }

    // ---- Identity and the canonical envelope ----

    [Fact]
    public async Task A_repeated_message_id_never_produces_two_deliverable_rows()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        await WriteAsync(h, s, entry);
        try { await WriteAsync(h, s, entry with { Body = entry.Body }); }   // a provider may ignore the duplicate or reject it, but only with its documented rejection
        catch (Exception ex) when (h.IsDuplicateRejection(ex)) { }

        var claimed = await s.Store.ClaimAsync(10, Long, default);
        Assert.Equal(entry.MessageId, Assert.Single(claimed).MessageId);
    }

    [Fact]
    public async Task The_envelope_headers_endpoint_and_ordering_key_survive_unchanged()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var body = "{\"messageId\":\"x\",\"payload\":{\"text\":\"héllo ü \U0001F600 \\\"quoted\\\"\",\"pad\":\"" + new string('x', 200_000) + "\"}}";
        var key = h.SupportsOrderingKeys ? "order-é-1" : null;
        var entry = Entry(key: key, endpoint: "billing", body: body) with { Headers = new Dictionary<string, string> { ["x-message-id"] = "m", ["x-custom"] = "välue", ["x-empty"] = "" } };
        await WriteAsync(h, s, entry);

        var got = Assert.Single(await s.Store.ClaimAsync(10, Long, default));
        Assert.Equal(entry.MessageId, got.MessageId);
        Assert.Equal(entry.Contract, got.Contract);
        Assert.Equal("billing", got.Endpoint);
        Assert.Equal(key, got.OrderingKey);
        Assert.Equal(body, got.Body);                                   // byte-for-byte
        Assert.Equal(entry.Headers.OrderBy(p => p.Key), got.Headers.OrderBy(p => p.Key));
        Assert.Equal(1, got.Attempts);
    }

    [Fact]
    public async Task A_dispatched_message_keeps_its_stored_identity_on_every_attempt()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry(endpoint: "billing");
        await WriteAsync(h, s, entry);
        var transport = new ConformanceTransport { Fail = (_, attempt) => attempt < 3 ? new PublishRejectedException("nack") : null };
        var publisher = Dispatcher(s, transport);

        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await h.GetStateAsync(entry.MessageId) == OutboxState.Sent; }, TimeSpan.FromSeconds(15)));
        var delivered = Assert.Single(transport.Sent);
        Assert.Equal(entry.MessageId.ToString(), delivered.Headers["x-message-id"]);
        Assert.Equal(entry.Contract, delivered.ContractName);
        Assert.Equal("billing", delivered.Endpoint);
        Assert.Equal(entry.Body, System.Text.Encoding.UTF8.GetString(delivered.Body.Span));
        Assert.Equal(3, transport.Calls);                                // two rejected attempts, then the confirm, all the same message id
    }

    // ---- Ownership (scope) isolation ----

    [Fact]
    public async Task Scopes_never_see_or_change_each_others_messages()
    {
        await using var h = await CreateHarnessAsync();
        var a = h.OpenSession(NewScope());
        var b = h.OpenSession(NewScope());
        var ea = Entry(key: h.SupportsOrderingKeys ? "same" : null);
        var eb = Entry(key: h.SupportsOrderingKeys ? "same" : null);
        await WriteAsync(h, a, ea);
        await WriteAsync(h, b, eb);

        var ca = Assert.Single(await a.Store.ClaimAsync(10, Long, default));
        var cb = Assert.Single(await b.Store.ClaimAsync(10, Long, default));   // the same ordering key in another scope does not block
        Assert.Equal(ea.MessageId, ca.MessageId);
        Assert.Equal(eb.MessageId, cb.MessageId);

        Assert.False(await b.Store.MarkSentAsync(ca, default));                // a result for another scope's claim is refused
        Assert.False(await b.Store.MarkFailedAsync(ca, "x", default));
        Assert.False(await b.Store.MarkRetryAsync(ca, TimeSpan.Zero, "x", default));
        Assert.False(await b.Store.ReleaseAsync(ca, attempted: false, default));
        Assert.Equal(OutboxState.Pending, await h.GetStateAsync(ea.MessageId));
        Assert.Equal(1, await h.GetAttemptsAsync(ea.MessageId));                // untouched by the other scope: still held by a

        Assert.True(await a.Store.MarkFailedAsync(ca, "poison", default));
        Assert.False(await b.Store.RequeueFailedAsync(ea.MessageId, default));
        Assert.False(await b.Store.DiscardFailedAsync(ea.MessageId, default));
        Assert.Equal(OutboxState.Failed, await h.GetStateAsync(ea.MessageId));

        Assert.True(await b.Store.MarkSentAsync(cb, default));
        Assert.Equal(0, await a.Store.PurgeSentAsync(TimeSpan.Zero, default));
        Assert.Equal(OutboxState.Sent, await h.GetStateAsync(eb.MessageId));
        Assert.True(await b.Store.PurgeSentAsync(TimeSpan.Zero, default) >= 1);
    }

    [Fact]
    public async Task A_sessions_writer_and_store_use_the_same_scope()
    {
        await using var h = await CreateHarnessAsync();
        var scope = NewScope();
        var s = h.OpenSession(scope);
        Assert.Equal(scope, s.Store.Scope);
        Assert.Equal(scope, s.Writer.Scope);
        Assert.False(string.IsNullOrWhiteSpace(s.Writer.Provider));
    }

    // ---- Ordering keys ----

    [Fact]
    public async Task Rows_of_an_ordering_key_are_published_one_at_a_time_in_write_order()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        if (!h.SupportsOrderingKeys)
        {
            await using var uow = await h.BeginAsync();
            await Assert.ThrowsAsync<NotSupportedException>(() => s.Writer.WriteAsync(uow.Transaction, Entry(key: "k"), default));
            return;
        }
        var first = Entry(key: "k"); var second = Entry(key: "k"); var third = Entry(key: "k"); var other = Entry(key: "other");
        await WriteAsync(h, s, first, second, third, other);

        var round1 = await s.Store.ClaimAsync(10, Long, default);
        Assert.Equal([first.MessageId, other.MessageId], round1.Select(e => e.MessageId).OrderBy(i => i == first.MessageId ? 0 : 1));   // one per key
        Assert.DoesNotContain(round1, e => e.MessageId == second.MessageId || e.MessageId == third.MessageId);
        Assert.Empty(await s.Store.ClaimAsync(10, Long, default));                  // the key waits while its row is in flight
        foreach (var e in round1) Assert.True(await s.Store.MarkSentAsync(e, default));

        var round2 = Assert.Single(await s.Store.ClaimAsync(10, Long, default));
        Assert.Equal(second.MessageId, round2.MessageId);
        Assert.True(await s.Store.MarkSentAsync(round2, default));
        Assert.Equal(third.MessageId, Assert.Single(await s.Store.ClaimAsync(10, Long, default)).MessageId);
    }

    [Fact]
    public async Task A_poison_message_blocks_its_key_until_it_is_requeued_or_discarded()
    {
        await using var h = await CreateHarnessAsync();
        if (!h.SupportsOrderingKeys) return;
        var s = h.OpenSession(NewScope());
        var poison = Entry(key: "k"); var behind = Entry(key: "k"); var free = Entry(key: "free");
        await WriteAsync(h, s, poison, behind, free);

        var claimed = await s.Store.ClaimAsync(10, Long, default);
        var p = claimed.Single(e => e.MessageId == poison.MessageId);
        Assert.True(await s.Store.MarkFailedAsync(p, "boom", default));
        Assert.True(await s.Store.MarkSentAsync(claimed.Single(e => e.MessageId == free.MessageId), default));

        Assert.Empty(await s.Store.ClaimAsync(10, Long, default));                  // blocked behind the poison predecessor; other keys are not held back
        Assert.True(await s.Store.DiscardFailedAsync(poison.MessageId, default));
        Assert.Null(await h.GetStateAsync(poison.MessageId));
        Assert.Equal(behind.MessageId, Assert.Single(await s.Store.ClaimAsync(10, Long, default)).MessageId);
    }

    [Fact]
    public async Task A_requeued_poison_message_is_published_before_the_rows_behind_it()
    {
        await using var h = await CreateHarnessAsync();
        if (!h.SupportsOrderingKeys) return;
        var s = h.OpenSession(NewScope());
        var poison = Entry(key: "k"); var behind = Entry(key: "k");
        await WriteAsync(h, s, poison, behind);
        var p = Assert.Single(await s.Store.ClaimAsync(10, Long, default));
        Assert.True(await s.Store.MarkFailedAsync(p, "boom", default));
        Assert.Empty(await s.Store.ClaimAsync(10, Long, default));

        Assert.True(await s.Store.RequeueFailedAsync(poison.MessageId, default));
        Assert.Equal(poison.MessageId, Assert.Single(await s.Store.ClaimAsync(10, Long, default)).MessageId);   // first again, not the row behind it
    }

    // ---- Claims, fencing, leases ----

    [Fact]
    public async Task A_claim_is_exclusive_until_its_lease_expires_and_the_attempt_is_counted()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        await WriteAsync(h, s, entry);

        var first = Assert.Single(await s.Store.ClaimAsync(10, ShortLease, default));
        Assert.Equal(1, first.Attempts);
        Assert.Empty(await s.Store.ClaimAsync(10, ShortLease, default));            // leased
        await Task.Delay(ShortLease + LeaseGrace);
        var second = Assert.Single(await s.Store.ClaimAsync(10, Long, default));
        Assert.Equal(2, second.Attempts);                                           // the abandoned claim counted
        Assert.NotEqual(first.ClaimToken, second.ClaimToken);
    }

    [Fact]
    public async Task A_stale_holder_is_fenced_out_by_its_claim_token()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        await WriteAsync(h, s, entry);
        var stale = Assert.Single(await s.Store.ClaimAsync(10, ShortLease, default));
        await Task.Delay(ShortLease + LeaseGrace);
        var current = Assert.Single(await s.Store.ClaimAsync(10, Long, default));

        Assert.False(await s.Store.MarkSentAsync(stale, default));
        Assert.False(await s.Store.MarkRetryAsync(stale, TimeSpan.Zero, "late", default));
        Assert.False(await s.Store.MarkFailedAsync(stale, "late", default));
        Assert.False(await s.Store.ReleaseAsync(stale, attempted: false, default));
        Assert.Equal(OutboxState.Pending, await h.GetStateAsync(entry.MessageId));
        Assert.True(await s.Store.MarkSentAsync(current, default));
        Assert.Equal(OutboxState.Sent, await h.GetStateAsync(entry.MessageId));
        Assert.False(await s.Store.MarkSentAsync(current, default));                // the result of a claim can only be recorded once
    }

    [Fact]
    public async Task Concurrent_dispatchers_never_claim_the_same_row_twice()
    {
        await using var h = await CreateHarnessAsync();
        var scope = NewScope();
        var entries = Enumerable.Range(0, 120).Select(_ => Entry()).ToArray();
        await WriteAsync(h, h.OpenSession(scope), entries);

        async Task<List<OutboxEntry>> DrainAsync()
        {
            var session = h.OpenSession(scope);   // its own store instance, as another application instance would have
            var mine = new List<OutboxEntry>();
            while (await session.Store.ClaimAsync(7, Long, default) is { Count: > 0 } batch) { mine.AddRange(batch); await Task.Yield(); }
            return mine;
        }
        var perWorker = await Task.WhenAll(Enumerable.Range(0, 6).Select(_ => Task.Run(DrainAsync)));
        var all = perWorker.SelectMany(x => x).ToList();

        Assert.Equal(120, all.Count);
        Assert.Equal(120, all.Select(e => e.MessageId).Distinct().Count());
        Assert.All(all, e => Assert.Equal(1, e.Attempts));
    }

    [Fact]
    public async Task Several_dispatchers_deliver_every_message_and_record_it_once()
    {
        await using var h = await CreateHarnessAsync();
        var scope = NewScope();
        var entries = Enumerable.Range(0, 100).Select(_ => Entry()).ToArray();
        await WriteAsync(h, h.OpenSession(scope), entries);
        var transport = new ConformanceTransport();

        async Task RunAsync()
        {
            var publisher = Dispatcher(h.OpenSession(scope), transport, Options());
            var idle = 0;
            while (idle < 3) idle = await publisher.DispatchOnceAsync(default) ? 0 : idle + 1;
        }
        await Task.WhenAll(Task.Run(RunAsync), Task.Run(RunAsync), Task.Run(RunAsync));

        // No crash and no lost confirm here, so each row was delivered exactly once; a provider that double-claims would show duplicates.
        Assert.Equal(100, transport.Sent.Select(m => m.Headers["x-message-id"]).Distinct().Count());
        Assert.Equal(100, transport.Sent.Count);
        foreach (var e in entries) Assert.Equal(OutboxState.Sent, await h.GetStateAsync(e.MessageId));
    }

    [Fact]
    public async Task Release_refunds_an_unattempted_claim_and_keeps_an_attempted_one_counted()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var a = Entry(); var b = Entry();
        await WriteAsync(h, s, a, b);
        var claimed = await s.Store.ClaimAsync(10, Long, default);
        var ca = claimed.Single(e => e.MessageId == a.MessageId);
        var cb = claimed.Single(e => e.MessageId == b.MessageId);

        Assert.True(await s.Store.ReleaseAsync(ca, attempted: false, default));     // shutdown before it was handed to the transport
        Assert.True(await s.Store.ReleaseAsync(cb, attempted: true, default));      // a publish may have reached the broker
        Assert.Equal(0, await h.GetAttemptsAsync(a.MessageId));
        Assert.Equal(1, await h.GetAttemptsAsync(b.MessageId));
        Assert.Equal(2, (await s.Store.ClaimAsync(10, Long, default)).Count);       // both are claimable again at once, no lease wait
    }

    // ---- Retries, poison, retention ----

    [Fact]
    public async Task A_message_that_never_publishes_becomes_poison_and_can_be_requeued_or_discarded()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        await WriteAsync(h, s, entry);
        var transport = new ConformanceTransport { Fail = (_, _) => new PublishRejectedException("nack") };
        var publisher = Dispatcher(s, transport);

        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await h.GetStateAsync(entry.MessageId) == OutboxState.Failed; }, TimeSpan.FromSeconds(15)));
        var calls = transport.Calls;
        await publisher.DispatchOnceAsync(default);
        Assert.Equal(calls, transport.Calls);                                       // poison is not retried automatically
        Assert.Equal(3, await h.GetAttemptsAsync(entry.MessageId));

        transport.Fail = (_, _) => null;
        Assert.True(await s.Store.RequeueFailedAsync(entry.MessageId, default));
        Assert.False(await s.Store.RequeueFailedAsync(entry.MessageId, default));   // no longer failed
        Assert.Equal(0, await h.GetAttemptsAsync(entry.MessageId));                  // replay starts fresh
        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await h.GetStateAsync(entry.MessageId) == OutboxState.Sent; }, TimeSpan.FromSeconds(15)));

        var other = Entry();
        await WriteAsync(h, s, other);
        var failing = new ConformanceTransport { Fail = (_, _) => new PublishRejectedException("nack") };
        var p2 = Dispatcher(s, failing);
        Assert.True(await UntilAsync(async () => { await p2.DispatchOnceAsync(default); return await h.GetStateAsync(other.MessageId) == OutboxState.Failed; }, TimeSpan.FromSeconds(15)));
        Assert.True(await s.Store.DiscardFailedAsync(other.MessageId, default));
        Assert.False(await s.Store.DiscardFailedAsync(other.MessageId, default));
        Assert.Null(await h.GetStateAsync(other.MessageId));
        Assert.False(await s.Store.DiscardFailedAsync(entry.MessageId, default));    // only failed messages can be discarded: a sent one is not
    }

    [Fact]
    public async Task A_message_claimed_too_often_without_a_result_is_poison_and_not_published()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        await WriteAsync(h, s, entry);
        var options = Options(lease: ShortLease, maxAttempts: 2);
        for (var i = 0; i < 2; i++)                                                  // a crash loop: claimed, never recorded
        {
            Assert.Single(await s.Store.ClaimAsync(10, ShortLease, default));
            await Task.Delay(ShortLease + LeaseGrace);
        }
        var transport = new ConformanceTransport();
        await Dispatcher(s, transport, options).DispatchOnceAsync(default);

        Assert.Equal(0, transport.Calls);
        Assert.Equal(OutboxState.Failed, await h.GetStateAsync(entry.MessageId));
    }

    [Fact]
    public async Task Retention_removes_only_old_sent_rows_and_never_pending_or_failed_ones()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var sent = Entry(); var failed = Entry(); var pending = Entry();
        await WriteAsync(h, s, sent, failed, pending);
        var claimed = await s.Store.ClaimAsync(10, Long, default);
        Assert.True(await s.Store.MarkSentAsync(claimed.Single(e => e.MessageId == sent.MessageId), default));
        Assert.True(await s.Store.MarkFailedAsync(claimed.Single(e => e.MessageId == failed.MessageId), "x", default));
        Assert.True(await s.Store.ReleaseAsync(claimed.Single(e => e.MessageId == pending.MessageId), attempted: false, default));

        Assert.Equal(0, await s.Store.PurgeSentAsync(TimeSpan.FromHours(1), default));   // too recent
        Assert.Equal(OutboxState.Sent, await h.GetStateAsync(sent.MessageId));
        await Task.Delay(300);
        Assert.Equal(1, await s.Store.PurgeSentAsync(TimeSpan.FromMilliseconds(100), default));
        Assert.Null(await h.GetStateAsync(sent.MessageId));
        Assert.Equal(OutboxState.Failed, await h.GetStateAsync(failed.MessageId));
        Assert.Equal(OutboxState.Pending, await h.GetStateAsync(pending.MessageId));
        Assert.Equal(0, await s.Store.PurgeSentAsync(TimeSpan.Zero, default));
    }

    // ---- Delivery semantics under failure: at-least-once, never exactly-once ----

    [Fact]
    public async Task A_broker_outage_delays_delivery_and_recovers_with_the_same_message_id()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        await WriteAsync(h, s, entry);
        var down = true;
        var transport = new ConformanceTransport { Fail = (_, _) => down ? new InvalidOperationException("broker down") : null };
        var publisher = Dispatcher(s, transport, Options(maxAttempts: 50));

        for (var i = 0; i < 4; i++) { await publisher.DispatchOnceAsync(default); await Task.Delay(120); }
        Assert.Equal(OutboxState.Pending, await h.GetStateAsync(entry.MessageId));    // retried, not lost, not poison
        Assert.Empty(transport.Sent);
        down = false;
        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await h.GetStateAsync(entry.MessageId) == OutboxState.Sent; }, TimeSpan.FromSeconds(15)));
        Assert.Equal(1, transport.Deliveries(entry.MessageId));
    }

    [Fact]
    public async Task An_unknown_publish_outcome_is_retried_so_the_message_may_be_delivered_twice_with_one_id()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        await WriteAsync(h, s, entry);
        // The broker received it, but the confirm never came back: indistinguishable from a loss, so the dispatcher must publish again.
        var transport = new ConformanceTransport { AlsoRecord = true, Fail = (_, attempt) => attempt == 1 ? new PublishOutcomeUnknownException("confirm timed out") : null };
        var publisher = Dispatcher(s, transport);

        Assert.True(await UntilAsync(async () => { await publisher.DispatchOnceAsync(default); return await h.GetStateAsync(entry.MessageId) == OutboxState.Sent; }, TimeSpan.FromSeconds(15)));
        Assert.Equal(2, transport.Deliveries(entry.MessageId));                       // at-least-once, same id both times
        Assert.All(transport.Sent, m => Assert.Equal(entry.MessageId.ToString(), m.Headers["x-message-id"]));
    }

    [Fact]
    public async Task A_crash_after_the_broker_confirm_but_before_mark_sent_redelivers_after_the_lease_never_exactly_once()
    {
        await using var h = await CreateHarnessAsync();
        var real = h.OpenSession(NewScope());
        var entry = Entry();
        await WriteAsync(h, real, entry);
        var transport = new ConformanceTransport();
        var options = Options(lease: ShortLease);

        var crashing = new LosesMarkSent(real.Store);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Dispatcher(real with { Store = crashing }, transport, options).DispatchOnceAsync(default));
        Assert.Equal(1, transport.Deliveries(entry.MessageId));
        Assert.Equal(OutboxState.Pending, await h.GetStateAsync(entry.MessageId));    // the confirm was never recorded

        await Task.Delay(ShortLease + LeaseGrace);
        var survivor = Dispatcher(real, transport, options);
        Assert.True(await UntilAsync(async () => { await survivor.DispatchOnceAsync(default); return await h.GetStateAsync(entry.MessageId) == OutboxState.Sent; }, TimeSpan.FromSeconds(15)));
        Assert.Equal(2, transport.Deliveries(entry.MessageId));                       // redelivered: at-least-once, and the same id
        Assert.All(transport.Sent, m => Assert.Equal(entry.MessageId.ToString(), m.Headers["x-message-id"]));
    }

    [Fact]
    public async Task Shutdown_mid_publish_keeps_the_attempt_counted_and_the_message_is_published_again()
    {
        await using var h = await CreateHarnessAsync();
        var s = h.OpenSession(NewScope());
        var entry = Entry();
        await WriteAsync(h, s, entry);
        using var stop = new CancellationTokenSource();
        var transport = new ConformanceTransport { Fail = (_, _) => { stop.Cancel(); return new OperationCanceledException(stop.Token); } };

        await Dispatcher(s, transport).DispatchOnceAsync(stop.Token);
        Assert.Equal(OutboxState.Pending, await h.GetStateAsync(entry.MessageId));
        Assert.Equal(1, await h.GetAttemptsAsync(entry.MessageId));                   // outcome unknown, so the attempt stays counted

        var next = new ConformanceTransport();
        Assert.True(await UntilAsync(async () => { await Dispatcher(s, next).DispatchOnceAsync(default); return await h.GetStateAsync(entry.MessageId) == OutboxState.Sent; }, TimeSpan.FromSeconds(15)));
        Assert.Equal(1, next.Deliveries(entry.MessageId));
    }

    /// <summary>Loses the "sent" result, as a crash or a database error right after the broker confirm would.</summary>
    private sealed class LosesMarkSent(IOutboxStore inner) : IOutboxStore
    {
        public string Scope => inner.Scope;
        public Task<IReadOnlyList<OutboxEntry>> ClaimAsync(int batchSize, TimeSpan lease, CancellationToken ct) => inner.ClaimAsync(batchSize, lease, ct);
        public Task<bool> MarkSentAsync(OutboxEntry entry, CancellationToken ct) => throw new InvalidOperationException("crash after the broker confirm");
        public Task<bool> MarkRetryAsync(OutboxEntry entry, TimeSpan delay, string error, CancellationToken ct) => inner.MarkRetryAsync(entry, delay, error, ct);
        public bool RefundsNotSent => inner.RefundsNotSent;
        public Task<bool> MarkNotSentAsync(OutboxEntry entry, TimeSpan scheduledDelay, TimeSpan minDelay, TimeSpan maxDelay, string error, CancellationToken ct) => inner.MarkNotSentAsync(entry, scheduledDelay, minDelay, maxDelay, error, ct);
        public Task<bool> MarkFailedAsync(OutboxEntry entry, string error, CancellationToken ct) => inner.MarkFailedAsync(entry, error, ct);
        public Task<bool> ReleaseAsync(OutboxEntry entry, bool attempted, CancellationToken ct) => inner.ReleaseAsync(entry, attempted, ct);
        public Task<int> PurgeSentAsync(TimeSpan retention, CancellationToken ct) => inner.PurgeSentAsync(retention, ct);
        public Task<bool> RequeueFailedAsync(Guid messageId, CancellationToken ct) => inner.RequeueFailedAsync(messageId, ct);
        public Task<bool> DiscardFailedAsync(Guid messageId, CancellationToken ct) => inner.DiscardFailedAsync(messageId, ct);
    }
}
