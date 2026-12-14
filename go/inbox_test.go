package polytransit

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const lease = 5 * time.Minute

var testHeaders = map[string]string{hProtocol: "1"}

// inboxBody is the shared valid message with its messageId replaced.
func inboxBody(t testing.TB, messageID string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(repoRoot(t), "conformance/inbound/valid-message.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Body map[string]any `json:"body"`
	}
	if err := json.Unmarshal(b, &fixture); err != nil {
		t.Fatal(err)
	}
	fixture.Body["messageId"] = messageID
	out, _ := json.Marshal(fixture.Body)
	return out
}

type inboxPipe struct {
	p     *ConsumerPipeline
	calls *atomic.Int32
}

func newInboxPipe(t testing.TB, store InboxStore, consumer string, opts InboxOptions, now func() time.Time, handler func() error) inboxPipe {
	t.Helper()
	calls := &atomic.Int32{}
	p := NewConsumerPipeline(orderContract(t), func(context.Context, *Message) error {
		calls.Add(1)
		if handler != nil {
			return handler()
		}
		return nil
	}, 5, false)
	p.ConsumerKey, p.inbox = consumer, newInboxGuard(store, opts, now)
	return inboxPipe{p, calls}
}

func (ip inboxPipe) handle(t testing.TB, messageID string) Disposition {
	t.Helper()
	return ip.p.Handle(context.Background(), inboxBody(t, messageID), testHeaders).Disposition
}

func TestInboxAcknowledgesASuccessfulDuplicateWithoutRunningTheHandler(t *testing.T) {
	ip := newInboxPipe(t, NewInMemoryInboxStore(), "app.orders.order-submitted", InboxOptions{}, nil, nil)
	id := uuid.NewString()
	if ip.handle(t, id) != DispositionAck || ip.handle(t, id) != DispositionAck {
		t.Fatal("both deliveries must be acknowledged")
	}
	if ip.calls.Load() != 1 {
		t.Fatalf("handler ran %d times", ip.calls.Load())
	}
	// A different spelling of the same id is the same message.
	if ip.handle(t, strings.ToUpper(id)) != DispositionAck || ip.calls.Load() != 1 {
		t.Fatalf("upper-case duplicate ran the handler: %d", ip.calls.Load())
	}
}

func TestInboxFailedHandlerReleasesTheClaimSoTheRetryRunsAgain(t *testing.T) {
	fail := true
	ip := newInboxPipe(t, NewInMemoryInboxStore(), "c", InboxOptions{}, nil, func() error {
		if fail {
			return errors.New("boom")
		}
		return nil
	})
	id := uuid.NewString()
	if got := ip.handle(t, id); got != DispositionRetry {
		t.Fatalf("first = %s", got)
	}
	fail = false
	if got := ip.handle(t, id); got != DispositionAck {
		t.Fatalf("retry = %s", got)
	}
	if ip.calls.Load() != 2 {
		t.Fatalf("calls = %d", ip.calls.Load())
	}
}

func TestInboxScopesRecordsPerConsumer(t *testing.T) {
	store := NewInMemoryInboxStore()
	a := newInboxPipe(t, store, "app-a.q", InboxOptions{}, nil, nil)
	b := newInboxPipe(t, store, "app-b.q", InboxOptions{}, nil, nil)
	id := uuid.NewString()
	for _, ip := range []inboxPipe{a, b, a, b} {
		ip.handle(t, id)
	}
	if a.calls.Load() != 1 || b.calls.Load() != 1 {
		t.Fatalf("a=%d b=%d", a.calls.Load(), b.calls.Load())
	}
}

func TestInboxConcurrentDuplicatesRunTheHandlerOnce(t *testing.T) {
	release := make(chan struct{})
	ip := newInboxPipe(t, NewInMemoryInboxStore(), "c", InboxOptions{}, nil, func() error { <-release; return nil })
	id := uuid.NewString()
	var wg sync.WaitGroup
	results := make([]Disposition, 10)
	for i := range results {
		wg.Add(1)
		go func() { defer wg.Done(); results[i] = ip.handle(t, id) }()
	}
	time.Sleep(100 * time.Millisecond)
	close(release)
	wg.Wait()
	acks, defers := 0, 0
	for _, r := range results {
		switch r {
		case DispositionAck:
			acks++
		case DispositionDefer:
			defers++
		}
	}
	if ip.calls.Load() != 1 || acks != 1 || defers != 9 {
		t.Fatalf("calls %d, acks %d, defers %d", ip.calls.Load(), acks, defers)
	}
}

func TestInboxInProgressIsDeferredWithoutCountingAnAttempt(t *testing.T) {
	store := NewInMemoryInboxStore()
	id := uuid.NewString()
	if _, err := store.TryBegin(context.Background(), "c", id, lease); err != nil {
		t.Fatal(err)
	}
	ip := newInboxPipe(t, store, "c", InboxOptions{}, nil, nil)
	headers := map[string]string{hProtocol: "1", hRetryCount: "4"} // the last attempt: a failure would fault, a deferral must not
	r := ip.p.Handle(context.Background(), inboxBody(t, id), headers)
	if r.Disposition != DispositionDefer || ip.calls.Load() != 0 {
		t.Fatalf("result %+v, calls %d", r, ip.calls.Load())
	}
}

func TestInboxTakesOverAnExpiredLeaseAndALateAbandonCannotReleaseTheNewClaim(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	store := NewInMemoryInboxStoreWithClock(func() time.Time { return now })
	ctx := context.Background()
	first, _ := store.TryBegin(ctx, "c", "m", lease)
	if c, _ := store.TryBegin(ctx, "c", "m", lease); c.Result != BeginInProgress {
		t.Fatalf("live lease: %s", c.Result)
	}
	now = now.Add(lease + time.Second)
	second, _ := store.TryBegin(ctx, "c", "m", lease)
	if second.Result != BeginStarted {
		t.Fatalf("expired lease: %s", second.Result)
	}
	_ = store.Abandon(ctx, "c", "m", first.Token) // the first worker fails late
	if c, _ := store.TryBegin(ctx, "c", "m", lease); c.Result != BeginInProgress {
		t.Fatalf("the late abandon released the new worker's claim: %s", c.Result)
	}
	_ = store.Abandon(ctx, "c", "m", second.Token)
	if c, _ := store.TryBegin(ctx, "c", "m", lease); c.Result != BeginStarted {
		t.Fatalf("the owner's abandon must release: %s", c.Result)
	}
}

func TestInboxPurgesOldRecordsThenTheDuplicateRunsAgain(t *testing.T) {
	var nowNanos atomic.Int64
	nowNanos.Store(time.Unix(1_000_000, 0).UnixNano())
	clock := func() time.Time { return time.Unix(0, nowNanos.Load()) }
	advance := func(d time.Duration) { nowNanos.Add(int64(d)) }
	ip := newInboxPipe(t, NewInMemoryInboxStoreWithClock(clock), "c", InboxOptions{Retention: 24 * time.Hour, PurgeInterval: time.Minute}, clock, nil)
	id := uuid.NewString()
	ip.handle(t, id)
	advance(12 * time.Hour)
	ip.handle(t, id)
	time.Sleep(100 * time.Millisecond) // the purge runs off the message path
	if ip.calls.Load() != 1 {
		t.Fatalf("within retention: %d", ip.calls.Load())
	}
	advance(48 * time.Hour)
	ip.handle(t, id) // a duplicate: acknowledged, and it starts the purge that is now due
	time.Sleep(100 * time.Millisecond)
	ip.handle(t, id)
	if ip.calls.Load() != 2 {
		t.Fatalf("after retention: %d", ip.calls.Load())
	}
}

type brokenStore struct{ InboxStore }

func (brokenStore) TryBegin(context.Context, string, string, time.Duration) (Claim, error) {
	return Claim{}, errors.New("database down")
}

func TestInboxStoreFailureDefersAndNeverRunsTheHandlerUnprotected(t *testing.T) {
	ip := newInboxPipe(t, brokenStore{NewInMemoryInboxStore()}, "c", InboxOptions{}, nil, nil)
	if got := ip.handle(t, uuid.NewString()); got != DispositionDefer || ip.calls.Load() != 0 {
		t.Fatalf("disposition %s, calls %d", got, ip.calls.Load())
	}
}

func TestInboxIsOffByDefault(t *testing.T) {
	p := NewConsumerPipeline(orderContract(t), func(context.Context, *Message) error { return nil }, 5, false)
	id := uuid.NewString()
	for i := 0; i < 2; i++ {
		if p.Handle(context.Background(), inboxBody(t, id), testHeaders).Disposition != DispositionAck {
			t.Fatal("not acked")
		}
	}
}

func TestEmbeddedInboxSchemaMatchesTheSharedFile(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "docs/inbox-postgres.sql"))
	if err != nil {
		t.Fatal(err)
	}
	norm := func(s string) string {
		var out []string
		for _, l := range strings.Split(s, "\n") {
			if l = strings.TrimSpace(l); l != "" && !strings.HasPrefix(l, "--") {
				out = append(out, l)
			}
		}
		return strings.Join(out, "\n")
	}
	if norm(string(raw)) != norm(InboxSchema) {
		t.Fatal("InboxSchema differs from docs/inbox-postgres.sql")
	}
}

// -- PostgreSQL ---------------------------------------------------------------------------------------------------------------

func pgDB(t *testing.T) *sql.DB {
	t.Helper()
	url := os.Getenv("POLYTRANSIT_POSTGRES_URL")
	if url == "" {
		t.Skip("POLYTRANSIT_POSTGRES_URL is not set")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func uniqueConsumer() string { return "app-" + uuid.NewString()[:8] + ".orders.order-submitted" }

func TestPostgresInboxBeginCompleteDuplicateAndIndependentConsumers(t *testing.T) {
	s, ctx, c := NewPostgresInboxStore(pgDB(t), true), context.Background(), uniqueConsumer()
	if r, _ := s.TryBegin(ctx, c, "m", lease); r.Result != BeginStarted {
		t.Fatal(r.Result)
	}
	if r, _ := s.TryBegin(ctx, c, "m", lease); r.Result != BeginInProgress {
		t.Fatal(r.Result)
	}
	if err := s.Complete(ctx, c, "m"); err != nil {
		t.Fatal(err)
	}
	if r, _ := s.TryBegin(ctx, c, "m", lease); r.Result != BeginDuplicate {
		t.Fatal(r.Result)
	}
	if r, _ := s.TryBegin(ctx, uniqueConsumer(), "m", lease); r.Result != BeginStarted {
		t.Fatal(r.Result)
	}
}

func TestPostgresInboxFiftyConcurrentCallersProduceOneWinner(t *testing.T) {
	s, c := NewPostgresInboxStore(pgDB(t), true), uniqueConsumer()
	var wg sync.WaitGroup
	var started atomic.Int32
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r, err := s.TryBegin(context.Background(), c, "m", lease); err == nil && r.Result == BeginStarted {
				started.Add(1)
			}
		}()
	}
	wg.Wait()
	if started.Load() != 1 {
		t.Fatalf("winners = %d", started.Load())
	}
}

func TestPostgresInboxFailureRestartLeaseExpiryAndRetention(t *testing.T) {
	db, ctx, c := pgDB(t), context.Background(), uniqueConsumer()
	s1 := NewPostgresInboxStore(db, true)
	claim, _ := s1.TryBegin(ctx, c, "fail", lease)
	if err := s1.Abandon(ctx, c, "fail", claim.Token); err != nil {
		t.Fatal(err)
	}
	if r, _ := s1.TryBegin(ctx, c, "fail", lease); r.Result != BeginStarted {
		t.Fatalf("after abandon: %s", r.Result)
	}
	_, _ = s1.TryBegin(ctx, c, "done", lease)
	_ = s1.Complete(ctx, c, "done")

	s2 := NewPostgresInboxStore(db, false) // "restart": another process, the table exists
	if r, _ := s2.TryBegin(ctx, c, "done", lease); r.Result != BeginDuplicate {
		t.Fatalf("after restart: %s", r.Result)
	}
	if r, _ := s2.TryBegin(ctx, c, "lease", 200*time.Millisecond); r.Result != BeginStarted {
		t.Fatal(r.Result)
	}
	time.Sleep(500 * time.Millisecond)
	late, _ := s2.TryBegin(ctx, c, "lease", lease)
	if late.Result != BeginStarted {
		t.Fatalf("expired lease: %s", late.Result)
	}
	old := claim.Token
	_ = s2.Abandon(ctx, c, "lease", old) // a stale token must not release the new claim
	if r, _ := s2.TryBegin(ctx, c, "lease", lease); r.Result != BeginInProgress {
		t.Fatalf("stale abandon released it: %s", r.Result)
	}
	if n, err := s2.Purge(ctx, 100*time.Millisecond, []string{c}); err != nil || n < 1 {
		t.Fatalf("purge = %d %v", n, err)
	}
	if n, _ := s2.Purge(ctx, 0, nil); n != 0 {
		t.Fatal("a purge for no consumers must delete nothing")
	}
	if r, _ := s2.TryBegin(ctx, c, "done", lease); r.Result != BeginStarted {
		t.Fatalf("after purge: %s", r.Result)
	}
}

func TestPostgresInboxCompleteInTheBusinessTransactionCommitsOrRollsBackWithIt(t *testing.T) {
	db, ctx, c := pgDB(t), context.Background(), uniqueConsumer()
	s := NewPostgresInboxStore(db, true)
	_, _ = s.TryBegin(ctx, c, "rolled-back", 200*time.Millisecond)
	tx, _ := db.BeginTx(ctx, nil)
	if err := s.CompleteIn(ctx, tx, c, "rolled-back"); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()
	time.Sleep(500 * time.Millisecond)
	if r, _ := s.TryBegin(ctx, c, "rolled-back", lease); r.Result != BeginStarted {
		t.Fatalf("rolled back: %s", r.Result)
	}
	_, _ = s.TryBegin(ctx, c, "committed", lease)
	tx, _ = db.BeginTx(ctx, nil)
	if err := s.CompleteIn(ctx, tx, c, "committed"); err != nil {
		t.Fatal(err)
	}
	_ = tx.Commit()
	if r, _ := s.TryBegin(ctx, c, "committed", lease); r.Result != BeginDuplicate {
		t.Fatalf("committed: %s", r.Result)
	}
}

func TestPostgresInboxSurvivesTheDatabaseBeingUnavailableAtFirst(t *testing.T) {
	db, err := sql.Open("pgx", "postgresql://nobody:x@127.0.0.1:1/none?connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := NewPostgresInboxStore(db, true)
	for i := 0; i < 2; i++ { // a failed schema creation must not be remembered as done
		if _, err := s.TryBegin(context.Background(), "c", "m", lease); err == nil || !strings.Contains(err.Error(), "inbox table") {
			t.Fatalf("attempt %d: %v", i, err)
		}
	}
}
