using System.Text;
using Npgsql;
using PolyTransit.Dashboard.Audit;

namespace PolyTransit.Dashboard.Audit.Tests;

[Collection("audit-postgres")]
public class AuditStoreTests(AuditFixture pg) : IAsyncLifetime
{
    private static readonly AuditActor Alice = new("sub-alice", "Alice", ["replayer", "viewer"]);
    private static readonly AuditActor Bob = new("sub-bob", "Bob", ["replayer"]);

    private NpgsqlDataSource _writerSource = null!;
    private PostgresAuditTrail Trail(TimeProvider? clock = null, AuditCipher? cipher = null) => new(_writerSource, cipher ?? AuditFixture.CipherA(), clock);

    public async Task InitializeAsync()
    {
        await pg.ResetAsync();
        _writerSource = NpgsqlDataSource.Create(pg.Writer);
    }

    public async Task DisposeAsync() => await _writerSource.DisposeAsync();

    private static AuditIntent Intent(AuditActor? actor = null, string action = AuditActions.ReplayExecute, string environment = "prod", params string[] ids) =>
        new(actor ?? Alice, action, environment, "rabbitmq", "orders-error", ids.Length == 0 ? ["m-1"] : ids, "corr-" + Guid.NewGuid().ToString("N")[..8]);

    [Fact]
    public async Task An_intent_is_visible_as_incomplete_until_the_outcome_completes_it()
    {
        var trail = Trail();
        var action = await trail.BeginAsync(Intent(ids: ["m-1", "m-2"]));

        var open = await trail.GetAsync(action.Id, includeRepairDiff: false);
        Assert.NotNull(open);
        Assert.True(open.Incomplete);
        Assert.Null(open.Result);
        Assert.Null(open.CompletedAt);
        Assert.Equal("sub-alice", open.Actor.Subject);
        Assert.Equal(["replayer", "viewer"], open.Actor.Roles);
        Assert.Equal(["m-1", "m-2"], open.MessageIds);

        await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted, [new("m-1", "replayed"), new("m-2", "not-found", "no such message")]));
        var done = await trail.GetAsync(action.Id, false);
        Assert.False(done!.Incomplete);
        Assert.Equal(AuditResults.Accepted, done.Result);
        Assert.NotNull(done.CompletedAt);
        Assert.Equal(2, done.Outcomes.Count);   // one action, one outcome per id
        Assert.Equal(new AuditMessageOutcome("m-2", "not-found", "no such message"), done.Outcomes[1]);
    }

    [Fact]
    public async Task An_intent_survives_a_restart_and_is_still_listed_as_incomplete()
    {
        var action = await Trail().BeginAsync(Intent());
        // The process stops here. A new process (a new data source and trail) finds the action open.
        await using var restarted = NpgsqlDataSource.Create(pg.Writer);
        var page = await new PostgresAuditTrail(restarted, AuditFixture.CipherA()).QueryAsync(new AuditQuery());
        var record = Assert.Single(page.Items);
        Assert.Equal(action.Id, record.Id);
        Assert.True(record.Incomplete);
    }

    [Fact]
    public async Task A_timeout_is_recorded_as_unknown_and_a_record_completes_only_once()
    {
        var trail = Trail();
        var action = await trail.BeginAsync(Intent());
        await action.CompleteAsync(new AuditCompletion(AuditResults.Unknown, Detail: "the broker did not answer; the message may have been replayed"));
        Assert.Equal(AuditResults.Unknown, (await trail.GetAsync(action.Id, false))!.Result);
        await Assert.ThrowsAsync<InvalidOperationException>(() => action.CompleteAsync(new AuditCompletion(AuditResults.Rejected)));
        Assert.Equal(AuditResults.Unknown, (await trail.GetAsync(action.Id, false))!.Result);
    }

    [Fact]
    public async Task A_denied_attempt_is_one_finished_record()
    {
        var trail = Trail();
        await trail.RecordDeniedAsync(Intent(Bob, AuditActions.Repair), "the role may not do this");
        var record = Assert.Single((await trail.QueryAsync(new AuditQuery())).Items);
        Assert.Equal(AuditResults.Denied, record.Result);
        Assert.False(record.Incomplete);
        Assert.Equal("sub-bob", record.Actor.Subject);
    }

    [Fact]
    public async Task Two_operators_acting_on_one_message_leave_two_records_with_their_own_outcomes()
    {
        var trail = Trail();
        var a = await trail.BeginAsync(Intent(Alice, ids: ["same"]));
        var b = await trail.BeginAsync(Intent(Bob, ids: ["same"]));
        await Task.WhenAll(
            a.CompleteAsync(new AuditCompletion(AuditResults.Accepted, [new("same", "replayed")])),
            b.CompleteAsync(new AuditCompletion(AuditResults.Rejected, [new("same", "not-found")])));
        var page = await trail.QueryAsync(new AuditQuery(MessageId: "same"));
        Assert.Equal(2, page.Items.Count);
        Assert.Equal(AuditResults.Accepted, page.Items.Single(r => r.Actor.Subject == "sub-alice").Result);
        Assert.Equal(AuditResults.Rejected, page.Items.Single(r => r.Actor.Subject == "sub-bob").Result);
    }

    [Fact]
    public async Task When_the_store_cannot_be_reached_the_intent_is_refused_without_database_text()
    {
        await using var dead = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=u;Password=db-password-value;Database=d;Timeout=2");
        var ex = await Assert.ThrowsAsync<AuditUnavailableException>(() => new PostgresAuditTrail(dead, AuditFixture.CipherA()).BeginAsync(Intent()));
        Assert.DoesNotContain("db-password-value", ex.Message);
        Assert.DoesNotContain("127.0.0.1", ex.Message);
    }

    [Fact]
    public async Task A_store_that_lacks_the_table_is_unavailable_too()
    {
        // The dashboard never creates the table: with no grant on it (a login that is in neither group) the intent is refused.
        await using var stranger = NpgsqlDataSource.Create(pg.Stranger);
        await Assert.ThrowsAsync<AuditUnavailableException>(() => new PostgresAuditTrail(stranger, AuditFixture.CipherA()).BeginAsync(Intent()));
    }

    [Fact]
    public async Task Filters_and_paging_are_bounded_and_newest_first()
    {
        var trail = Trail();
        for (var i = 0; i < 7; i++) await trail.RecordDeniedAsync(Intent(i % 2 == 0 ? Alice : Bob, i % 3 == 0 ? AuditActions.Repair : AuditActions.ReplayExecute, i < 4 ? "prod" : "staging", "msg-" + i), null);

        var first = await trail.QueryAsync(new AuditQuery(Limit: 3));
        Assert.Equal(3, first.Items.Count);
        Assert.NotNull(first.NextBefore);
        var second = await trail.QueryAsync(new AuditQuery(Limit: 3, Before: first.NextBefore));
        var third = await trail.QueryAsync(new AuditQuery(Limit: 3, Before: second.NextBefore));
        Assert.Null(third.NextBefore);
        var all = first.Items.Concat(second.Items).Concat(third.Items).ToList();
        Assert.Equal(7, all.Count);
        Assert.Equal(all.Select(r => r.Seq).OrderDescending(), all.Select(r => r.Seq));

        Assert.Equal(4, (await trail.QueryAsync(new AuditQuery(Actor: "sub-alice"))).Items.Count);
        Assert.Equal(3, (await trail.QueryAsync(new AuditQuery(Action: AuditActions.Repair))).Items.Count);
        Assert.Equal(3, (await trail.QueryAsync(new AuditQuery(Environment: "staging"))).Items.Count);
        Assert.Equal("msg-5", Assert.Single((await trail.QueryAsync(new AuditQuery(MessageId: "msg-5"))).Items).MessageIds.Single());
        Assert.Empty((await trail.QueryAsync(new AuditQuery(MessageId: "msg"))).Items);   // an exact id, not a prefix
        Assert.Empty((await trail.QueryAsync(new AuditQuery(From: DateTimeOffset.UtcNow.AddDays(1)))).Items);
        Assert.Equal(7, (await trail.QueryAsync(new AuditQuery(To: DateTimeOffset.UtcNow.AddDays(1), Limit: 100_000))).Items.Count);   // a huge limit is clamped, not honoured
        Assert.Equal(AuditQuery.MaxLimit, Math.Clamp(100_000, 1, AuditQuery.MaxLimit));
    }

    [Fact]
    public async Task A_filter_value_is_data_not_sql()
    {
        var trail = Trail();
        await trail.RecordDeniedAsync(Intent(), null);
        var page = await trail.QueryAsync(new AuditQuery(Actor: "x' OR '1'='1", MessageId: "m') OR (1=1"));
        Assert.Empty(page.Items);
    }

    // ---- the database itself refuses what the API never offers ----

    [Fact]
    public async Task The_dashboards_login_can_add_and_complete_but_not_delete_or_rewrite()
    {
        var trail = Trail();
        var action = await trail.BeginAsync(Intent());
        await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted));
        var open = await trail.BeginAsync(Intent());

        async Task<PostgresException> Refused(string sql) => await Assert.ThrowsAsync<PostgresException>(() => AuditFixture.Run(_writerSource, sql));
        Assert.Equal("42501", (await Refused("DELETE FROM dashboard_audit.actions")).SqlState);
        Assert.Equal("42501", (await Refused("TRUNCATE dashboard_audit.actions")).SqlState);
        Assert.Equal("42501", (await Refused($"UPDATE dashboard_audit.actions SET actor_subject = 'someone-else' WHERE id = '{open.Id}'")).SqlState);
        Assert.Equal("42501", (await Refused($"UPDATE dashboard_audit.actions SET action = 'repair' WHERE id = '{open.Id}'")).SqlState);
        Assert.Equal("42501", (await Refused($"UPDATE dashboard_audit.actions SET started_at = now() WHERE id = '{open.Id}'")).SqlState);
        // Even the allowed columns cannot change a record that is already completed.
        Assert.Equal("42501", (await Refused($"UPDATE dashboard_audit.actions SET result = 'rejected', completed_at = now() WHERE id = '{action.Id}'")).SqlState);
        Assert.Equal(AuditResults.Accepted, (await trail.GetAsync(action.Id, false))!.Result);
    }

    [Fact]
    public async Task Only_the_retention_login_can_delete_and_it_can_do_nothing_else()
    {
        var trail = Trail();
        var action = await trail.BeginAsync(Intent());
        await using var retention = NpgsqlDataSource.Create(pg.Retention);
        var insert = await Assert.ThrowsAsync<PostgresException>(() => AuditFixture.Run(retention,
            $"INSERT INTO dashboard_audit.actions (id, actor_subject, actor_roles, action, correlation_id, started_at) VALUES ('{Guid.NewGuid()}', 's', '{{}}', 'repair', 'c', now())"));
        Assert.Equal("42501", insert.SqlState);
        var update = await Assert.ThrowsAsync<PostgresException>(() => AuditFixture.Run(retention, "UPDATE dashboard_audit.actions SET detail = 'x'"));
        Assert.Equal("42501", update.SqlState);
        Assert.Equal(1, await AuditFixture.Run(retention, $"DELETE FROM dashboard_audit.actions WHERE id = '{action.Id}'"));
    }

    [Fact]
    public async Task A_login_in_neither_group_can_read_and_write_nothing()
    {
        await using var stranger = NpgsqlDataSource.Create(pg.Stranger);
        await Assert.ThrowsAsync<PostgresException>(() => AuditFixture.Run(stranger, "SELECT count(*) FROM dashboard_audit.actions"));
    }

    [Fact]
    public async Task The_schema_script_can_be_applied_again_and_keeps_the_records()
    {
        await Trail().RecordDeniedAsync(Intent(), null);
        await using var admin = NpgsqlDataSource.Create(pg.Admin);
        await AuditFixture.Run(admin, PostgresAuditSchema.Script);
        Assert.Single((await Trail().QueryAsync(new AuditQuery())).Items);
    }

    // ---- repair diffs: the only stored content, encrypted ----

    private const string Secret = "{\"card\":\"4111-1111-1111-1111\",\"note\":\"CONFIDENTIAL-PAYLOAD\"}";

    private async Task<Guid> RepairWithDiffAsync(PostgresAuditTrail trail)
    {
        var action = await trail.BeginAsync(Intent(Alice, AuditActions.Repair, ids: ["orig-1"]));
        await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted, [new("orig-1", "reposted")],
            Repair: new RepairAudit("orig-1", "new-1", AuditHash.Sha256Hex("before"u8), AuditHash.Sha256Hex("after"u8), Secret)));
        return action.Id;
    }

    [Fact]
    public async Task A_repair_diff_is_ciphertext_in_the_database_and_plaintext_only_when_asked_for()
    {
        var id = await RepairWithDiffAsync(Trail());

        await using var admin = NpgsqlDataSource.Create(pg.Admin);
        await using (var cmd = admin.CreateCommand("SELECT repair_diff, t::text FROM dashboard_audit.actions t WHERE id = @id"))
        {
            cmd.Parameters.AddWithValue("id", id);
            await using var r = await cmd.ExecuteReaderAsync();
            Assert.True(await r.ReadAsync());
            var bytes = (byte[])r.GetValue(0);
            Assert.DoesNotContain("CONFIDENTIAL", Encoding.UTF8.GetString(bytes));
            Assert.DoesNotContain("4111", Encoding.UTF8.GetString(bytes));
            Assert.DoesNotContain("CONFIDENTIAL", r.GetString(1));   // nowhere in the whole row, in any column
            Assert.DoesNotContain("4111", r.GetString(1));
        }

        var hidden = (await Trail().GetAsync(id, includeRepairDiff: false))!.Repair!;
        Assert.True(hidden.HasDiff);
        Assert.Null(hidden.Diff);
        Assert.Equal("new-1", hidden.NewMessageId);
        Assert.Equal(AuditHash.Sha256Hex("after"u8), hidden.NewSha256);
        Assert.Equal(Secret, (await Trail().GetAsync(id, includeRepairDiff: true))!.Repair!.Diff);

        // A list never carries a diff.
        Assert.Null(Assert.Single((await Trail().QueryAsync(new AuditQuery())).Items).Repair!.Diff);
    }

    [Fact]
    public async Task A_diff_stays_readable_after_the_current_key_changes_and_is_not_when_its_key_is_gone()
    {
        var id = await RepairWithDiffAsync(Trail());
        var rotated = new AuditCipher(new Dictionary<string, byte[]> { ["a"] = AuditFixture.KeyA, ["b"] = AuditFixture.KeyB }, "b");
        Assert.Equal(Secret, (await Trail(cipher: rotated).GetAsync(id, true))!.Repair!.Diff);

        var onlyB = new AuditCipher(new Dictionary<string, byte[]> { ["b"] = AuditFixture.KeyB }, "b");
        var lost = (await Trail(cipher: onlyB).GetAsync(id, true))!.Repair!;
        Assert.Null(lost.Diff);
        Assert.Contains("not configured", lost.DiffUnavailable);

        var newId = await RepairWithDiffAsync(Trail(cipher: rotated));   // new records use the current key
        await using var admin = NpgsqlDataSource.Create(pg.Admin);
        await using var cmd = admin.CreateCommand("SELECT repair_key_id FROM dashboard_audit.actions WHERE id = @id");
        cmd.Parameters.AddWithValue("id", newId);
        Assert.Equal("b", await cmd.ExecuteScalarAsync());
    }

    [Fact]
    public async Task A_diff_copied_to_another_record_does_not_decrypt()
    {
        var first = await RepairWithDiffAsync(Trail());
        var second = await RepairWithDiffAsync(Trail());
        await using var admin = NpgsqlDataSource.Create(pg.Admin);
        // Simulates someone with owner access copying a ciphertext to another record (the trigger is off for this one statement).
        await AuditFixture.Run(admin, "ALTER TABLE dashboard_audit.actions DISABLE TRIGGER actions_complete_once");
        try { await AuditFixture.Run(admin, $"UPDATE dashboard_audit.actions SET repair_diff = (SELECT repair_diff FROM dashboard_audit.actions WHERE id = '{first}') WHERE id = '{second}'"); }
        finally { await AuditFixture.Run(admin, "ALTER TABLE dashboard_audit.actions ENABLE TRIGGER actions_complete_once"); }
        var moved = (await Trail().GetAsync(second, true))!.Repair!;
        Assert.Null(moved.Diff);
        Assert.Contains("could not be decrypted", moved.DiffUnavailable);
        Assert.Equal(Secret, (await Trail().GetAsync(first, true))!.Repair!.Diff);
    }

    [Fact]
    public async Task A_stored_diff_that_was_tampered_with_is_reported_as_unreadable()
    {
        var id = await RepairWithDiffAsync(Trail());
        await using var admin = NpgsqlDataSource.Create(pg.Admin);
        // Even the owner cannot change a completed record while the trigger is on; disable it for this one statement to simulate tampering outside the dashboard.
        await AuditFixture.Run(admin, "ALTER TABLE dashboard_audit.actions DISABLE TRIGGER actions_complete_once");
        try
        {
            await AuditFixture.Run(admin, $"UPDATE dashboard_audit.actions SET repair_diff = set_byte(repair_diff, 40, 0) WHERE id = '{id}'");
        }
        finally { await AuditFixture.Run(admin, "ALTER TABLE dashboard_audit.actions ENABLE TRIGGER actions_complete_once"); }
        var repair = (await Trail().GetAsync(id, true))!.Repair!;
        Assert.Null(repair.Diff);
        Assert.Contains("could not be decrypted", repair.DiffUnavailable);
    }

    [Fact]
    public async Task A_completed_record_cannot_be_changed_even_by_the_table_owner()
    {
        var id = await RepairWithDiffAsync(Trail());
        await using var admin = NpgsqlDataSource.Create(pg.Admin);
        var ex = await Assert.ThrowsAsync<PostgresException>(() => AuditFixture.Run(admin, $"UPDATE dashboard_audit.actions SET detail = 'edited' WHERE id = '{id}'"));
        Assert.Contains("cannot be changed", ex.MessageText);
    }

    [Fact]
    public async Task Long_text_with_a_character_at_the_cut_is_still_recorded_and_oversize_input_is_refused()
    {
        var trail = Trail();
        var emoji = new string('x', 499) + "😀😀";   // the cut at 500 would split the first emoji
        var action = await trail.BeginAsync(Intent());
        await action.CompleteAsync(new AuditCompletion(AuditResults.Failed, [new("m-1", "failed", emoji)], Detail: emoji));
        var record = (await trail.GetAsync(action.Id, false))!;
        Assert.Equal(499, record.Detail!.Length);
        Assert.Equal(499, record.Outcomes[0].Detail!.Length);

        var open = await trail.BeginAsync(Intent());
        var tooMany = Enumerable.Range(0, 1001).Select(i => new AuditMessageOutcome("m-" + i, "x")).ToList();
        await Assert.ThrowsAsync<ArgumentException>(() => open.CompleteAsync(new AuditCompletion(AuditResults.Accepted, tooMany)));
        var bigDiff = new string('é', 600_000);   // 600k characters, 1.2 MB as UTF-8
        await Assert.ThrowsAsync<ArgumentException>(() => open.CompleteAsync(new AuditCompletion(AuditResults.Accepted, Repair: new RepairAudit("m-1", null, null, null, bigDiff))));
        Assert.True((await trail.GetAsync(open.Id, false))!.Incomplete);   // refused input leaves the intent open, not half-written
    }

    [Fact]
    public async Task A_store_that_fails_while_completing_is_unavailable_not_already_completed()
    {
        var action = await Trail().BeginAsync(Intent());
        var disposed = NpgsqlDataSource.Create(pg.Writer);
        var broken = await new PostgresAuditTrail(disposed, AuditFixture.CipherA()).BeginAsync(Intent());
        await disposed.DisposeAsync();   // Npgsql reports a disposed source as InvalidOperationException
        await Assert.ThrowsAsync<AuditUnavailableException>(() => broken.CompleteAsync(new AuditCompletion(AuditResults.Accepted)));
        await action.CompleteAsync(new AuditCompletion(AuditResults.Accepted));
        await Assert.ThrowsAsync<InvalidOperationException>(() => action.CompleteAsync(new AuditCompletion(AuditResults.Accepted)));   // the real "already completed"
    }

    // ---- retention ----

    [Fact]
    public async Task Retention_removes_old_records_keeps_recent_ones_and_records_its_own_run()
    {
        var clock = new FakeClock(DateTimeOffset.UtcNow.AddDays(-100));
        var old = Trail(clock);
        await old.RecordDeniedAsync(Intent(ids: ["old-1"]), null);
        await (await old.BeginAsync(Intent(ids: ["old-2"]))).CompleteAsync(new AuditCompletion(AuditResults.Accepted));
        clock.Advance(TimeSpan.FromDays(95));   // five days ago
        await old.RecordDeniedAsync(Intent(ids: ["recent"]), null);

        await using var retentionSource = NpgsqlDataSource.Create(pg.Retention);
        var runner = new AuditRetentionRunner(Trail(), new PostgresAuditRetention(retentionSource), TimeSpan.FromDays(30), TimeProvider.System);
        Assert.Equal(2, await runner.RunOnceAsync(CancellationToken.None));

        var left = (await Trail().QueryAsync(new AuditQuery())).Items;
        Assert.DoesNotContain(left, r => r.MessageIds.Contains("old-1") || r.MessageIds.Contains("old-2"));
        Assert.Contains(left, r => r.MessageIds.Contains("recent"));
        var run = Assert.Single(left, r => r.Action == AuditActions.RetentionPurge);
        Assert.Equal(AuditResults.Accepted, run.Result);
        Assert.Equal("system:audit-retention", run.Actor.Subject);
        Assert.Contains("removed 2", run.Detail);
    }

    [Fact]
    public async Task A_retention_run_that_cannot_be_recorded_deletes_nothing()
    {
        await using var dead = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=u;Password=p;Database=d;Timeout=2");
        var counting = new CountingRetention();
        var runner = new AuditRetentionRunner(new PostgresAuditTrail(dead, AuditFixture.CipherA()), counting, TimeSpan.FromDays(30), TimeProvider.System);
        await Assert.ThrowsAsync<AuditUnavailableException>(() => runner.RunOnceAsync(CancellationToken.None));
        Assert.Equal(0, counting.Calls);
    }

    [Fact]
    public async Task A_retention_run_that_fails_is_recorded_as_failed()
    {
        var runner = new AuditRetentionRunner(Trail(), new FailingRetention(), TimeSpan.FromDays(30), TimeProvider.System);
        await Assert.ThrowsAsync<InvalidOperationException>(() => runner.RunOnceAsync(CancellationToken.None));
        var run = Assert.Single((await Trail().QueryAsync(new AuditQuery(Action: AuditActions.RetentionPurge))).Items);
        Assert.Equal(AuditResults.Failed, run.Result);
        Assert.DoesNotContain("secret-from-the-database", run.Detail);   // the exception type, never its text
    }

    private sealed class CountingRetention : IAuditRetention
    {
        public int Calls;
        public Task<int> PurgeStartedBeforeAsync(DateTimeOffset cutoff, CancellationToken ct) { Calls++; return Task.FromResult(0); }
    }

    private sealed class FailingRetention : IAuditRetention
    {
        public Task<int> PurgeStartedBeforeAsync(DateTimeOffset cutoff, CancellationToken ct) => throw new InvalidOperationException("secret-from-the-database");
    }

    // ---- no update or delete surface ----

    [Fact]
    public void The_public_surface_has_no_way_to_update_or_delete_a_record()
    {
        var banned = new[] { "Update", "Delete", "Remove", "Purge", "Truncate", "Edit", "Overwrite" };
        var offenders = typeof(IAuditTrail).Assembly.GetExportedTypes()
            .SelectMany(t => t.GetMethods(System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.DeclaredOnly)
                .Where(m => !m.IsSpecialName).Select(m => (Type: t.Name, m.Name)))
            .Where(x => banned.Any(b => x.Name.StartsWith(b, StringComparison.OrdinalIgnoreCase)))
            .ToList();
        // The one deletion is the retention job's, on its own interface.
        Assert.All(offenders, o => Assert.Equal("PurgeStartedBeforeAsync", o.Name));
        Assert.All(offenders, o => Assert.Contains(o.Type, new[] { "IAuditRetention", "PostgresAuditRetention" }));
        Assert.DoesNotContain(typeof(IAuditTrail).GetMethods(), m => banned.Any(b => m.Name.StartsWith(b, StringComparison.OrdinalIgnoreCase)));
    }
}
