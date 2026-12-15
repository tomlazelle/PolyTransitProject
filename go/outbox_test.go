package polytransit

// PT-922: the Go transactional PostgreSQL outbox (docs/outbox-go.md). The unit tests need nothing. The PostgreSQL tests need
// POLYTRANSIT_POSTGRES_URL; the end-to-end tests also need RabbitMQ and the registry (the outbox accepts only registry-validated contracts, so
// the others load their schema directly). The Compose stack provides all three.

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const outboxContract = "tests.outbox-order"

var outboxSchemaJSON = []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,"required":["id"],"properties":{"id":{"type":"string","format":"uuid"}}}`)

func outboxPayload() map[string]any { return map[string]any{"id": uuid.NewString()} }
func outboxScope() string           { return "go-" + uuid.NewString()[:8] }

var quiet = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError + 1}))

// captureTransport records what is published; fail entries are returned instead (one per publish) to script outcomes.
type captureTransport struct {
	caps Capabilities

	mu        sync.Mutex
	ready     bool
	published []OutboundMessage
	fail      []error
	block     chan struct{}
	entered   chan struct{}
	stopped   int
	routes    []ContractIdentity
}

func newCapture(caps Capabilities) *captureTransport {
	return &captureTransport{caps: caps, ready: true, entered: make(chan struct{}, 16)}
}
func (c *captureTransport) Provider() string                  { return "capture" }
func (c *captureTransport) Capabilities() Capabilities        { return c.caps }
func (c *captureTransport) DeclarePublisher(ContractIdentity) {}
func (c *captureTransport) IsReady() bool                     { c.mu.Lock(); defer c.mu.Unlock(); return c.ready }
func (c *captureTransport) Start(context.Context) error {
	c.mu.Lock()
	c.ready = true
	c.mu.Unlock()
	return nil
}
func (c *captureTransport) Stop(context.Context) error {
	c.mu.Lock()
	c.stopped++
	c.mu.Unlock()
	return nil
}
func (c *captureTransport) EnsureEventRoute(_ context.Context, id ContractIdentity) error {
	c.mu.Lock()
	c.routes = append(c.routes, id)
	c.mu.Unlock()
	return nil
}
func (c *captureTransport) Publish(ctx context.Context, m OutboundMessage) error {
	c.mu.Lock()
	block := c.block
	c.mu.Unlock()
	select {
	case c.entered <- struct{}{}:
	default:
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return fmt.Errorf("%w: %v", ErrPublishOutcomeUnknown, ctx.Err())
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.fail) > 0 {
		err := c.fail[0]
		c.fail = c.fail[1:]
		return err
	}
	c.published = append(c.published, m)
	return nil
}
func (c *captureTransport) ids() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.published))
	for i, m := range c.published {
		out[i] = m.MessageID()
	}
	return out
}

// outboxMessaging is a Messaging whose contracts are declared WITH validation; the schema is loaded directly, so no registry is needed.
func outboxMessaging(t testing.TB) *Messaging {
	t.Helper()
	m, err := New(Config{ApplicationName: "orders", RegistryURL: "http://unused", Transport: newCapture(CapEvents | CapCommands), Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{outboxContract, outboxContract + "-cmd"} {
		if name == outboxContract {
			err = m.Publishes(name + ":1.0")
		} else {
			err = m.Sends(name + ":1.0")
		}
		if err != nil {
			t.Fatal(err)
		}
		v, err := NewSchemaValidator(outboxSchemaJSON)
		if err != nil {
			t.Fatal(err)
		}
		m.contracts.add(&Contract{Identity: ContractIdentity{Name: name, Version: "1.0"}, Hash: "sha256:x", Validator: v})
	}
	return m
}

// -- unit --------------------------------------------------------------------------------------------------------------------------

func TestOutboxEmbeddedSQLIsTheDocsSQL(t *testing.T) {
	root := repoRoot(t)
	for name, c := range map[string]struct{ got, file string }{
		"schema": {OutboxSchema, "docs/outbox-postgres.sql"}, "functions": {OutboxFunctions, "docs/outbox-postgres-functions.sql"},
	} {
		want, err := os.ReadFile(filepath.Join(root, c.file))
		if err != nil {
			t.Fatal(err)
		}
		if c.got != string(want) {
			t.Errorf("%s: the embedded SQL differs from %s (regenerate go/outbox_sql.go)", name, c.file)
		}
	}
	py, err := os.ReadFile(filepath.Join(root, "python/src/polytransit/outbox.py"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?s)FUNCTIONS = r"""(.*?)"""`).FindSubmatch(py)
	if m == nil || string(m[1]) != OutboxFunctions {
		t.Error("the embedded functions differ from the Python copy")
	}
}

func TestOutboxScopeAndOptionsAreValidated(t *testing.T) {
	for _, bad := range []string{"", "   ", strings.Repeat("x", 201)} {
		if _, err := NewOutboxWriter(bad, nil); err == nil {
			t.Errorf("a writer accepted scope %q", bad)
		}
		if _, err := NewPostgresOutboxStore(bad, &sql.DB{}); err == nil {
			t.Errorf("a store accepted scope %q", bad)
		}
	}
	if o, err := (OutboxOptions{}).resolve(); err != nil || o.MaxAttempts != 10 || o.BatchSize != 50 {
		t.Fatalf("defaults: %+v %v", o, err)
	}
	if o, _ := (OutboxOptions{RetryInitialDelay: -1}).resolve(); o.RetryInitialDelay != 0 {
		t.Error("a negative initial delay means none")
	}
	for _, o := range []OutboxOptions{{BatchSize: -1}, {MaxAttempts: -1}, {Lease: -time.Second}, {RetryInitialDelay: time.Minute, RetryMaxDelay: time.Second}, {RetryBackoffFactor: 0.5}, {PollInterval: -time.Second}, {PurgeInterval: -time.Hour}} {
		if _, err := o.resolve(); err == nil {
			t.Errorf("accepted %+v", o)
		}
	}
}

func TestOutboxPreparesWhatPublishWouldSend(t *testing.T) {
	m := outboxMessaging(t)
	ctx := context.Background()
	e, err := m.PrepareEvent(ctx, outboxContract, outboxPayload(), WithCorrelationID("c1"))
	if err != nil {
		t.Fatal(err)
	}
	if e.Endpoint != "" || e.Headers[hMessageType] != outboxContract || e.Headers[hContractVersion] != "1.0" || e.Headers[hCorrelationID] != "c1" {
		t.Fatalf("event: %+v", e.Headers)
	}
	c, err := m.PrepareCommand(ctx, outboxContract+"-cmd", "billing", outboxPayload())
	if err != nil || c.Endpoint != "billing" || c.Headers[hMessageKind] != "command" {
		t.Fatalf("command: %+v %v", c, err)
	}
	var verr *ContractValidationError
	if _, err := m.PrepareEvent(ctx, outboxContract, map[string]any{"id": "not-a-uuid"}); !errors.As(err, &verr) {
		t.Errorf("an invalid payload must fail validation: %v", err)
	}
	if _, err := m.PrepareEvent(ctx, "nope", outboxPayload()); err == nil || !strings.Contains(err.Error(), "not declared") {
		t.Errorf("undeclared: %v", err)
	}
	if _, err := m.PrepareCommand(ctx, outboxContract+"-cmd", "bad endpoint", outboxPayload()); err == nil {
		t.Error("a bad endpoint must be refused")
	}
	if m.IsReady() {
		t.Error("preparing must not need a started runtime")
	}
}

func TestOutboxRefusesToPrepareBeforeContractsAreLoaded(t *testing.T) {
	m, _ := New(Config{ApplicationName: "orders", RegistryURL: "http://unused", Transport: newCapture(CapEvents), Logger: quiet})
	_ = m.Publishes(outboxContract + ":1.0")
	if _, err := m.PrepareEvent(context.Background(), outboxContract, outboxPayload()); err == nil || !strings.Contains(err.Error(), "LoadContracts") {
		t.Fatalf("got %v", err)
	}
}

type recordingTx struct{ queries []string }

func (r *recordingTx) Exec(_ context.Context, q string, _ ...any) error {
	r.queries = append(r.queries, q)
	return nil
}
func (r *recordingTx) QueryText(_ context.Context, q string, _ ...any) (string, error) {
	r.queries = append(r.queries, q)
	return "enqueued", nil
}

func TestOutboxRefusesUnvalidatedContractsAndUnstorableMessages(t *testing.T) {
	m, _ := New(Config{ApplicationName: "orders", RegistryURL: "http://unused", Transport: newCapture(CapEvents), Logger: quiet})
	_ = m.Publishes(outboxContract+":1.0", Unvalidated())
	rec := &recordingTx{}
	w, _ := NewOutboxWriter("s", m)
	ctx := context.Background()
	for _, name := range []string{outboxContract, "undeclared"} {
		if _, err := w.EnqueueEvent(ctx, rec, name, outboxPayload()); !errors.Is(err, ErrOutboxContractNotValidated) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := mustWriter(t, nil).EnqueueEvent(ctx, rec, outboxContract, outboxPayload()); err == nil || !strings.Contains(err.Error(), "NewOutboxWriter") {
		t.Errorf("without Messaging: %v", err)
	}

	vm := outboxMessaging(t)
	msg, _ := vm.PrepareEvent(ctx, outboxContract, outboxPayload())
	vw := mustWriter(t, vm)
	if _, err := vw.Enqueue(ctx, nil, msg); !errors.Is(err, ErrOutboxTransactionRequired) {
		t.Errorf("nil tx: %v", err)
	}
	if _, err := vw.Enqueue(ctx, SQLTx(nil), msg); !errors.Is(err, ErrOutboxTransactionRequired) {
		t.Errorf("a nil *sql.Tx: %v", err)
	}
	ttl, transient, badID, nul, urn, badUTF8 := msg, msg, msg, msg, msg, msg
	ttl.TTL = time.Second
	transient.Transient = true
	badID.Headers = map[string]string{hMessageID: "42"}
	nul.Headers = map[string]string{hMessageID: msg.MessageID(), "bad": "a\x00b"}
	urn.Headers = map[string]string{hMessageID: "urn:uuid:" + msg.MessageID()}
	badUTF8.Body = []byte{0xff, 0xfe}
	for name, bad := range map[string]OutboundMessage{"ttl": ttl, "transient": transient, "non-uuid": badID, "nul": nul, "urn": urn, "invalid utf-8": badUTF8} {
		if _, err := vw.Enqueue(ctx, rec, bad); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if len(rec.queries) != 0 {
		t.Errorf("nothing may be queried for a refused message: %v", rec.queries)
	}
}

func mustWriter(t testing.TB, m *Messaging) *OutboxWriter {
	t.Helper()
	w, err := NewOutboxWriter("s", m)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// -- PostgreSQL --------------------------------------------------------------------------------------------------------------------

func outboxDB(t *testing.T) *sql.DB {
	t.Helper()
	url := os.Getenv("POLYTRANSIT_POSTGRES_URL")
	if url == "" {
		t.Skip("POLYTRANSIT_POSTGRES_URL is not set")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(16)
	t.Cleanup(func() { db.Close() })
	setup, _ := NewPostgresOutboxStore("setup", db)
	if err := setup.CreateSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE IF NOT EXISTS go_orders (id uuid PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	return db
}

// inTx is the caller's unit of work: run work in a transaction on one connection, committing or rolling back.
func inTx[T any](t testing.TB, db *sql.DB, rollback bool, work func(tx *sql.Tx) (T, error)) (T, error) {
	t.Helper()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	v, err := work(tx)
	if err != nil || rollback {
		_ = tx.Rollback()
		return v, err
	}
	return v, tx.Commit()
}

func enqueueEvent(t testing.TB, db *sql.DB, w *OutboxWriter, opts ...PublishOption) string {
	t.Helper()
	id, err := inTx(t, db, false, func(tx *sql.Tx) (string, error) {
		return w.EnqueueEvent(context.Background(), SQLTx(tx), outboxContract, outboxPayload(), opts...)
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func newStore(t testing.TB, db *sql.DB, scope string) *PostgresOutboxStore {
	t.Helper()
	s, err := NewPostgresOutboxStore(scope, db)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func newDispatcher(t testing.TB, s *PostgresOutboxStore, tr Transport, o OutboxOptions) *OutboxDispatcher {
	t.Helper()
	if o.RetryInitialDelay == 0 {
		o.RetryInitialDelay = -1
	}
	if o.PollInterval == 0 {
		o.PollInterval = 20 * time.Millisecond
	}
	d, err := NewOutboxDispatcher(s, tr, o, quiet)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

type rowInfo struct {
	MessageID, Contract, State, Headers, Body string
	Attempts                                  int
	LastError                                 sql.NullString
	NextAttempt                               time.Time
	OrderingKey                               sql.NullString
}

func rowsOf(t testing.TB, db *sql.DB, scope string) []rowInfo {
	t.Helper()
	rs, err := db.Query("SELECT message_id::text, contract, state, headers::text, body, attempts, last_error, next_attempt_at, ordering_key FROM polytransit_outbox WHERE owner = $1 ORDER BY seq", scope)
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	var out []rowInfo
	for rs.Next() {
		var r rowInfo
		if err := rs.Scan(&r.MessageID, &r.Contract, &r.State, &r.Headers, &r.Body, &r.Attempts, &r.LastError, &r.NextAttempt, &r.OrderingKey); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func TestOutboxCreateSchemaIsIdempotentAndSafeToRace(t *testing.T) {
	db := outboxDB(t)
	ctx := context.Background()
	if _, err := db.Exec("DROP SCHEMA IF EXISTS go_race CASCADE; CREATE SCHEMA go_race"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = db.Exec("DROP SCHEMA go_race CASCADE") })
	url := os.Getenv("POLYTRANSIT_POSTGRES_URL")
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	iso, err := sql.Open("pgx", url+sep+"search_path=go_race")
	if err != nil {
		t.Fatal(err)
	}
	defer iso.Close()
	iso.SetMaxOpenConns(8)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, _ := NewPostgresOutboxStore("race", iso)
			errs <- s.CreateSchema(ctx)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent CreateSchema: %v", err)
		}
	}
	s, _ := NewPostgresOutboxStore("race", iso)
	if c, err := s.Counts(ctx); err != nil || c != (OutboxCounts{}) {
		t.Fatalf("%+v %v", c, err)
	}
}

func TestOutboxEnqueueCommitsWithTheBusinessRowAndRollsBackWithIt(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	ctx := context.Background()
	kept, dropped := uuid.NewString(), uuid.NewString()
	keptID, err := inTx(t, db, false, func(tx *sql.Tx) (string, error) {
		if _, err := tx.Exec("INSERT INTO go_orders VALUES ($1)", kept); err != nil {
			return "", err
		}
		return w.EnqueueEvent(ctx, SQLTx(tx), outboxContract, map[string]any{"id": kept})
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = inTx(t, db, true, func(tx *sql.Tx) (string, error) {
		if _, err := tx.Exec("INSERT INTO go_orders VALUES ($1)", dropped); err != nil {
			return "", err
		}
		if _, err := w.EnqueueEvent(ctx, SQLTx(tx), outboxContract, map[string]any{"id": dropped}); err != nil {
			return "", err
		}
		return w.EnqueueCommand(ctx, SQLTx(tx), outboxContract+"-cmd", "billing", map[string]any{"id": dropped})
	})
	if err != nil {
		t.Fatal(err)
	}
	rows := rowsOf(t, db, scope)
	if len(rows) != 1 || rows[0].MessageID != keptID {
		t.Fatalf("rows: %+v", rows)
	}
	var n int
	_ = db.QueryRow("SELECT count(*) FROM go_orders WHERE id = $1", dropped).Scan(&n)
	if n != 0 {
		t.Error("the rolled-back business row exists")
	}
	if rows[0].Contract != outboxContract || !strings.Contains(rows[0].Headers, `"x-contract-version": "1.0"`) || rows[0].OrderingKey.Valid {
		t.Errorf("stored shape: %+v", rows[0])
	}
}

func TestOutboxFailingBusinessStatementRollsTheRowBack(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	_, err := inTx(t, db, false, func(tx *sql.Tx) (string, error) {
		if _, err := w.EnqueueEvent(context.Background(), SQLTx(tx), outboxContract, outboxPayload()); err != nil {
			return "", err
		}
		_, err := tx.Exec("INSERT INTO go_orders VALUES ('not-a-uuid')")
		return "", err
	})
	if err == nil || len(rowsOf(t, db, scope)) != 0 {
		t.Fatalf("err %v, rows %d", err, len(rowsOf(t, db, scope)))
	}
}

func TestOutboxIdenticalRetryIsANoOpAndDifferentContentConflicts(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	ctx := context.Background()
	msg, _ := m.PrepareEvent(ctx, outboxContract, outboxPayload())
	enq := func(w *OutboxWriter, msg OutboundMessage) (bool, error) {
		return inTx(t, db, false, func(tx *sql.Tx) (bool, error) { return w.Enqueue(ctx, SQLTx(tx), msg) })
	}
	if ok, err := enq(w, msg); !ok || err != nil {
		t.Fatalf("first: %v %v", ok, err)
	}
	if ok, err := enq(w, msg); ok || err != nil {
		t.Fatalf("identical retry must be a no-op: %v %v", ok, err)
	}
	changed := msg
	changed.Body = bytes.Replace(msg.Body, []byte("orders"), []byte("ordexs"), 1)
	if _, err := enq(w, changed); !errors.Is(err, ErrOutboxMessageConflict) {
		t.Errorf("different content: %v", err)
	}
	other, _ := NewOutboxWriter(outboxScope(), m)
	if _, err := enq(other, msg); !errors.Is(err, ErrOutboxMessageConflict) {
		t.Errorf("another scope: %v", err)
	}
	if n := len(rowsOf(t, db, scope)); n != 1 {
		t.Errorf("rows: %d", n)
	}
}

func TestOutboxTransactionSurvivesAFailedEnqueueOnAMissingSchema(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	if _, err := db.Exec("CREATE SCHEMA IF NOT EXISTS go_empty"); err != nil {
		t.Fatal(err)
	}
	w, _ := NewOutboxWriter(outboxScope(), m)
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec("SET LOCAL search_path TO go_empty"); err != nil {
		t.Fatal(err)
	}
	_, err = w.EnqueueEvent(ctx, SQLTx(tx), outboxContract, outboxPayload())
	if !errors.Is(err, ErrOutboxSchema) || !strings.Contains(err.Error(), "CreateSchema") {
		t.Fatalf("got %v", err)
	}
	var one int
	if err := tx.QueryRow("SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("the caller's transaction must stay usable: %v", err)
	}
}

// pgxTx adapts a native pgx transaction: the few lines docs/outbox-go.md shows.
type pgxTx struct{ tx pgx.Tx }

func (p pgxTx) Exec(ctx context.Context, q string, args ...any) error {
	_, err := p.tx.Exec(ctx, q, args...)
	return err
}
func (p pgxTx) QueryText(ctx context.Context, q string, args ...any) (string, error) {
	var s *string
	if err := p.tx.QueryRow(ctx, q, args...).Scan(&s); err != nil || s == nil {
		return "", err
	}
	return *s, nil
}

func TestOutboxWorksOnANativePgxTransaction(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, os.Getenv("POLYTRANSIT_POSTGRES_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id, err := w.EnqueueEvent(ctx, pgxTx{tx}, outboxContract, outboxPayload())
	if err != nil {
		t.Fatal(err)
	}
	if n := len(rowsOf(t, db, scope)); n != 0 {
		t.Fatalf("uncommitted rows are invisible: %d", n)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if rows := rowsOf(t, db, scope); len(rows) != 1 || rows[0].MessageID != id {
		t.Fatalf("rows: %+v", rows)
	}
	// An adapter over a connection that is NOT in a transaction is detected by the savepoint probe.
	if _, err := w.EnqueueEvent(ctx, pgxAutocommit{conn}, outboxContract, outboxPayload()); !errors.Is(err, ErrOutboxTransactionRequired) {
		t.Fatalf("outside a transaction: %v", err)
	}
	if n := len(rowsOf(t, db, scope)); n != 1 {
		t.Fatalf("nothing may be written outside a transaction: %d", n)
	}
}

type pgxAutocommit struct{ c *pgx.Conn }

func (p pgxAutocommit) Exec(ctx context.Context, q string, args ...any) error {
	_, err := p.c.Exec(ctx, q, args...)
	return err
}
func (p pgxAutocommit) QueryText(ctx context.Context, q string, args ...any) (string, error) {
	var s *string
	if err := p.c.QueryRow(ctx, q, args...).Scan(&s); err != nil || s == nil {
		return "", err
	}
	return *s, nil
}

func TestOutboxDispatchesTheStoredBytesUnderTheStoredIDThenMarksSent(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	ctx := context.Background()
	event := enqueueEvent(t, db, w, WithCorrelationID("c9"))
	command, err := inTx(t, db, false, func(tx *sql.Tx) (string, error) {
		return w.EnqueueCommand(ctx, SQLTx(tx), outboxContract+"-cmd", "billing", outboxPayload())
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := newDispatcher(t, st, tr, OutboxOptions{}).RunOnce(ctx)
	if err != nil || res.Claimed != 2 || res.Sent != 2 {
		t.Fatalf("%+v %v", res, err)
	}
	if got := tr.ids(); len(got) != 2 || got[0] != event || got[1] != command {
		t.Fatalf("published %v", got)
	}
	if tr.published[0].Headers[hCorrelationID] != "c9" || tr.published[0].Endpoint != "" || tr.published[1].Endpoint != "billing" {
		t.Errorf("headers/endpoint lost: %+v", tr.published)
	}
	if string(tr.published[0].Body) != rowsOf(t, db, scope)[0].Body {
		t.Error("the published body is not the stored body")
	}
	if len(tr.routes) != 1 {
		t.Errorf("the event route is ensured once: %v", tr.routes)
	}
	if c, _ := st.Counts(ctx); c != (OutboxCounts{Sent: 2}) {
		t.Errorf("counts %+v", c)
	}
	if res, _ := newDispatcher(t, st, tr, OutboxOptions{}).RunOnce(ctx); res.Claimed != 0 {
		t.Error("a sent row is not claimed again")
	}
}

func TestOutboxRejectedPublishIsRetriedWithTheSameID(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	id := enqueueEvent(t, db, w)
	tr.fail = []error{fmt.Errorf("%w: nack", ErrPublishRejected), fmt.Errorf("%w: timeout", ErrPublishOutcomeUnknown)}
	d := newDispatcher(t, st, tr, OutboxOptions{})
	ctx := context.Background()
	for i, want := range []OutboxDispatchResult{{Claimed: 1, Retried: 1}, {Claimed: 1, Retried: 1}, {Claimed: 1, Sent: 1}} {
		if got, err := d.RunOnce(ctx); err != nil || got != want {
			t.Fatalf("round %d: %+v %v", i, got, err)
		}
	}
	if got := tr.ids(); len(got) != 1 || got[0] != id {
		t.Fatalf("published %v", got)
	}
	if r := rowsOf(t, db, scope)[0]; r.State != "sent" || r.Attempts != 3 || r.LastError.Valid {
		t.Errorf("row %+v", r)
	}
}

func TestOutboxPoisonAfterMaxAttemptsIsKeptReportedAndRequeueable(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	id := enqueueEvent(t, db, w)
	tr.fail = []error{fmt.Errorf("%w: 1", ErrPublishRejected), fmt.Errorf("%w: 2", ErrPublishRejected)}
	d := newDispatcher(t, st, tr, OutboxOptions{MaxAttempts: 2})
	ctx := context.Background()
	_, _ = d.RunOnce(ctx)
	if res, _ := d.RunOnce(ctx); res.Poisoned != 1 {
		t.Fatalf("%+v", res)
	}
	if d.Stats().Poisoned != 1 {
		t.Error("stats.Poisoned")
	}
	if res, _ := d.RunOnce(ctx); res.Claimed != 0 {
		t.Error("poison is never retried automatically")
	}
	failed, err := st.ListFailed(ctx, 10)
	if err != nil || len(failed) != 1 || failed[0].MessageID != id || failed[0].Attempts != 2 || !strings.Contains(failed[0].LastError, "rejected") {
		t.Fatalf("%+v %v", failed, err)
	}
	if ok, _ := st.RequeueFailed(ctx, id); !ok {
		t.Fatal("requeue")
	}
	if ok, _ := st.RequeueFailed(ctx, id); ok {
		t.Error("requeue twice")
	}
	if res, _ := d.RunOnce(ctx); res.Sent != 1 {
		t.Errorf("requeued row is published: %+v", res)
	}
	if ok, _ := st.DiscardFailed(ctx, id); ok {
		t.Error("a sent row cannot be discarded")
	}
}

func TestOutboxBrokerOutageIsNotChargedAgainstMaxAttempts(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	enqueueEvent(t, db, w)
	tr.fail = []error{fmt.Errorf("%w: down", ErrTransportUnavailable)}
	res, err := newDispatcher(t, st, tr, OutboxOptions{MaxAttempts: 1}).RunOnce(context.Background())
	if err != nil || res.Retried != 1 || res.Poisoned != 0 {
		t.Fatalf("%+v %v", res, err)
	}
	r := rowsOf(t, db, scope)[0]
	if r.State != "pending" || r.Attempts != 0 || !strings.HasPrefix(r.LastError.String, "not-sent:") {
		t.Errorf("row %+v", r)
	}
	if time.Until(r.NextAttempt) < 300*time.Millisecond {
		t.Errorf("a not-sent retry waits at least a second even with no retry delay: %s", time.Until(r.NextAttempt))
	}
}

func TestOutboxMissingBrokerResourceIsChargedAgainstMaxAttempts(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	enqueueEvent(t, db, w)
	tr.fail = []error{NewResourceMissingError("some.topic", "", nil)}
	res, err := newDispatcher(t, st, tr, OutboxOptions{MaxAttempts: 1}).RunOnce(context.Background())
	if err != nil || res.Poisoned != 1 {
		t.Fatalf("a missing resource is a configuration problem and counts: %+v %v", res, err)
	}
	if r := rowsOf(t, db, scope)[0]; r.State != "failed" || !strings.HasPrefix(r.LastError.String, "not-sent:") {
		t.Errorf("row %+v", r)
	}
}

func TestOutboxUnsupportedAndUnroutableCommands(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	ctx := context.Background()
	enqueueCmd := func(scope string) string {
		w, _ := NewOutboxWriter(scope, m)
		id, err := inTx(t, db, false, func(tx *sql.Tx) (string, error) {
			return w.EnqueueCommand(ctx, SQLTx(tx), outboxContract+"-cmd", "billing", outboxPayload())
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	t.Run("events-only transport poisons at once", func(t *testing.T) {
		scope := outboxScope()
		st, tr := newStore(t, db, scope), newCapture(CapEvents)
		id := enqueueCmd(scope)
		if res, _ := newDispatcher(t, st, tr, OutboxOptions{}).RunOnce(ctx); res.Poisoned != 1 || len(tr.ids()) != 0 {
			t.Fatalf("%+v", res)
		}
		f, _ := st.ListFailed(ctx, 10)
		if len(f) != 1 || f[0].MessageID != id || !strings.HasPrefix(f[0].LastError, "unsupported:") {
			t.Errorf("%+v", f)
		}
	})
	t.Run("a missing endpoint is unroutable", func(t *testing.T) {
		scope := outboxScope()
		st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
		enqueueCmd(scope)
		tr.fail = []error{&EndpointNotFoundError{Endpoint: "billing", Message: "no such endpoint"}}
		if res, _ := newDispatcher(t, st, tr, OutboxOptions{MaxAttempts: 1}).RunOnce(ctx); res.Poisoned != 1 {
			t.Fatalf("%+v", res)
		}
		f, _ := st.ListFailed(ctx, 10)
		if len(f) != 1 || !strings.HasPrefix(f[0].LastError, "unroutable:") {
			t.Errorf("%+v", f)
		}
	})
}

func TestOutboxCrashRecoveryReclaimsAfterTheLeaseAndFencesTheDeadHolder(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	ids := []string{enqueueEvent(t, db, w), enqueueEvent(t, db, w)}
	ctx := context.Background()
	dead, _, err := st.Claim(ctx, 10, 300*time.Millisecond, 10) // a dispatcher claims and then crashes: no result is ever recorded
	if err != nil || len(dead) != 2 {
		t.Fatalf("%v %v", dead, err)
	}
	if res, _ := newDispatcher(t, st, tr, OutboxOptions{}).RunOnce(ctx); res.Claimed != 0 {
		t.Error("still leased")
	}
	time.Sleep(450 * time.Millisecond)
	res, err := newDispatcher(t, st, tr, OutboxOptions{}).RunOnce(ctx)
	if err != nil || res.Claimed != 2 || res.Sent != 2 {
		t.Fatalf("%+v %v", res, err)
	}
	if got := tr.ids(); len(got) != 2 || got[0] != ids[0] || got[1] != ids[1] {
		t.Fatalf("published %v, want %v", got, ids)
	}
	if ok, _ := st.Complete(ctx, dead[0]); ok {
		t.Error("the dead holder's token must be fenced out")
	}
	if out, _ := st.Fail(ctx, dead[0], "late", OutboxOptions{}, false, false); out != OutboxLost {
		t.Errorf("late failure: %s", out)
	}
}

func TestOutboxCrashLoopEndsAsPoison(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	id := enqueueEvent(t, db, w)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if recs, _, err := st.Claim(ctx, 1, 150*time.Millisecond, 2); err != nil || len(recs) != 1 {
			t.Fatalf("claim %d: %v %v", i, recs, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
	res, err := newDispatcher(t, st, tr, OutboxOptions{MaxAttempts: 2}).RunOnce(ctx)
	if err != nil || res.Claimed != 0 || res.Poisoned != 1 || st.Abandoned() != 1 {
		t.Fatalf("%+v %v abandoned=%d", res, err, st.Abandoned())
	}
	if f, _ := st.ListFailed(ctx, 10); len(f) != 1 || f[0].MessageID != id || !strings.Contains(f[0].LastError, "Abandoned") {
		t.Errorf("%+v", f)
	}
	if len(tr.ids()) != 0 {
		t.Error("a poisoned row is never published")
	}
}

func TestOutboxResultRecordedAfterTheLeaseExpiredIsLostAndThePublishRepeats(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	enqueueEvent(t, db, w)
	block := make(chan struct{})
	tr.mu.Lock()
	tr.block = block
	tr.mu.Unlock()
	type outcome struct {
		res OutboxDispatchResult
		err error
	}
	slow := make(chan outcome, 1)
	go func() {
		res, err := newDispatcher(t, st, tr, OutboxOptions{Lease: 300 * time.Millisecond}).RunOnce(context.Background())
		slow <- outcome{res, err}
	}()
	<-tr.entered
	time.Sleep(400 * time.Millisecond) // the lease expires while the publish is in flight
	tr.mu.Lock()
	tr.block = nil
	tr.mu.Unlock()
	if res, _ := newDispatcher(t, st, tr, OutboxOptions{}).RunOnce(context.Background()); res.Sent != 1 {
		t.Fatalf("takeover: %+v", res)
	}
	close(block)
	o := <-slow
	if o.err != nil || o.res.Sent != 0 || o.res.Lost != 1 {
		t.Fatalf("%+v %v", o.res, o.err)
	}
	ids := tr.ids()
	if len(ids) != 2 || ids[0] != ids[1] {
		t.Fatalf("published twice under one id: %v", ids)
	}
}

func TestOutboxConcurrentDispatchersNeverHoldOneRowAtOnce(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	tr := newCapture(CapEvents | CapCommands)
	var want []string
	for i := 0; i < 30; i++ {
		want = append(want, enqueueEvent(t, db, w))
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		d := newDispatcher(t, newStore(t, db, scope), tr, OutboxOptions{BatchSize: 3})
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < 6; r++ {
				if _, err := d.RunOnce(context.Background()); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	got := tr.ids()
	seen := map[string]int{}
	for _, id := range got {
		seen[id]++
	}
	if len(got) != len(want) {
		t.Fatalf("published %d, want %d", len(got), len(want))
	}
	for _, id := range want {
		if seen[id] != 1 {
			t.Fatalf("%s published %d times", id, seen[id])
		}
	}
}

func TestOutboxOrderingKeyWaitsBehindAnEarlierRowAndPoisonBlocksIt(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	ctx := context.Background()
	make := func(key string) string { // as a .NET writer does: one ordering key per row
		msg, _ := m.PrepareEvent(ctx, outboxContract, outboxPayload())
		headers, _ := json.Marshal(msg.Headers)
		if _, err := db.Exec("SELECT polytransit_outbox_enqueue_v1($1, $2::uuid, $3, NULL, $4, $5::jsonb, $6)", scope, msg.MessageID(), outboxContract, key, string(headers), string(msg.Body)); err != nil {
			t.Fatal(err)
		}
		return msg.MessageID()
	}
	first, second, other := make("k1"), make("k1"), make("k2")
	tr.fail = []error{fmt.Errorf("%w: nack", ErrPublishRejected)}
	d := newDispatcher(t, st, tr, OutboxOptions{MaxAttempts: 1, BatchSize: 10})
	if res, _ := d.RunOnce(ctx); res.Claimed != 2 || res.Poisoned != 1 || res.Sent != 1 {
		t.Fatalf("%+v", res)
	}
	if got := tr.ids(); len(got) != 1 || got[0] != other {
		t.Fatalf("published %v", got)
	}
	if res, _ := d.RunOnce(ctx); res.Claimed != 0 {
		t.Error("a poison row blocks its key")
	}
	if ok, _ := st.DiscardFailed(ctx, first); !ok {
		t.Fatal("discard")
	}
	if res, _ := d.RunOnce(ctx); res.Sent != 1 {
		t.Fatalf("the key is unblocked: %+v", res)
	}
	if got := tr.ids(); len(got) != 2 || got[1] != second {
		t.Fatalf("published %v", got)
	}
}

func TestOutboxPurgeAndScopeIsolation(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	ctx := context.Background()
	enqueueEvent(t, db, w)
	_, _ = newDispatcher(t, st, tr, OutboxOptions{}).RunOnce(ctx)
	enqueueEvent(t, db, w) // pending: must survive
	if n, _ := st.PurgeSent(ctx, time.Minute); n != 0 {
		t.Errorf("purged %d young rows", n)
	}
	time.Sleep(30 * time.Millisecond)
	if n, _ := st.PurgeSent(ctx, 0); n != 1 {
		t.Errorf("purged %d", n)
	}
	if c, _ := st.Counts(ctx); c != (OutboxCounts{Pending: 1}) {
		t.Errorf("%+v", c)
	}
	if res, _ := newDispatcher(t, newStore(t, db, outboxScope()), tr, OutboxOptions{}).RunOnce(ctx); res.Claimed != 0 {
		t.Error("another scope's rows must be invisible")
	}
}

func TestOutboxStartRunsInTheBackgroundAndStopReleasesTheTransportItStarted(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	tr.ready = false
	d := newDispatcher(t, st, tr, OutboxOptions{})
	ctx := context.Background()
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Start(ctx); err != nil { // a second start is a no-op
		t.Fatal(err)
	}
	id := enqueueEvent(t, db, w)
	deadline := time.Now().Add(5 * time.Second)
	for len(tr.ids()) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if err := d.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Stop(ctx); err != nil { // idempotent
		t.Fatal(err)
	}
	if got := tr.ids(); len(got) != 1 || got[0] != id {
		t.Fatalf("published %v", got)
	}
	if tr.stopped != 1 {
		t.Errorf("the transport was stopped %d times", tr.stopped)
	}
	if d.Stats().Sent != 1 {
		t.Errorf("%+v", d.Stats())
	}
}

func TestOutboxStopDuringAPublishFinishesItAndReleasesTheRest(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	for i := 0; i < 3; i++ {
		enqueueEvent(t, db, w)
	}
	block := make(chan struct{})
	tr.mu.Lock()
	tr.block = block
	tr.mu.Unlock()
	d := newDispatcher(t, st, tr, OutboxOptions{BatchSize: 10})
	ctx := context.Background()
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	<-tr.entered
	stopped := make(chan error, 1)
	go func() { stopped <- d.Stop(ctx) }()
	time.Sleep(100 * time.Millisecond)
	tr.mu.Lock()
	tr.block = nil
	tr.mu.Unlock()
	close(block)
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	c, _ := st.Counts(ctx)
	if c.Sent != 1 || c.Pending != 2 {
		t.Fatalf("the in-flight row finishes, the rest is released: %+v", c)
	}
	for _, r := range rowsOf(t, db, scope) {
		if r.State == "pending" && r.Attempts != 0 {
			t.Errorf("a released row is not charged an attempt: %+v", r)
		}
	}
}

func TestOutboxDatabaseOutageInsideTheLoopIsCountedAndSurvived(t *testing.T) {
	db, _ := sql.Open("pgx", "postgres://nobody:nobody@127.0.0.1:1/none?connect_timeout=1")
	defer db.Close()
	st, _ := NewPostgresOutboxStore(outboxScope(), db)
	d := newDispatcher(t, st, newCapture(CapEvents), OutboxOptions{})
	if err := d.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for d.Stats().RoundErrors < 2 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	_ = d.Stop(context.Background())
	if s := d.Stats(); s.RoundErrors < 2 || s.LastError == "" {
		t.Fatalf("%+v", s)
	}
}

// -- end to end --------------------------------------------------------------------------------------------------------------------

func registerOutboxContract(t *testing.T) string {
	t.Helper()
	_, reg := env(t)
	name := "tests.outbox-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:10]
	var schema map[string]any
	_ = json.Unmarshal(outboxSchemaJSON, &schema)
	body, _ := json.Marshal(map[string]any{"name": name, "version": "1.0", "schemaType": "json-schema", "schemaVersion": "2020-12", "schema": schema})
	resp, err := http.Post(reg+"/contracts", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		t.Fatalf("registering %s: HTTP %d", name, resp.StatusCode)
	}
	return name
}

func TestOutboxEndToEndEventAndCommandReachRealConsumersAndRollbackNeverDoes(t *testing.T) {
	db := outboxDB(t)
	amqpURL, _ := env(t)
	name, scope, endpoint := registerOutboxContract(t), outboxScope(), app("billing")

	writerApp := newMessaging(t, app("orders"), nil)
	if err := writerApp.Publishes(name + ":1.0"); err != nil {
		t.Fatal(err)
	}
	if err := writerApp.Sends(name + ":1.0"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := writerApp.LoadContracts(ctx); err != nil { // validates against the registry; no broker connection
		t.Fatal(err)
	}
	if writerApp.IsReady() {
		t.Fatal("LoadContracts must not start the runtime")
	}

	var mu sync.Mutex
	var events, commands []string
	sub := newMessaging(t, app("sub"), nil)
	_ = sub.Consumes(name+":1.0", func(_ context.Context, msg *Message) error {
		mu.Lock()
		events = append(events, msg.MessageID)
		mu.Unlock()
		return nil
	})
	worker := newMessaging(t, endpoint, nil)
	_ = worker.Handles(name+":1.0", func(_ context.Context, msg *Message) error {
		mu.Lock()
		commands = append(commands, msg.MessageID)
		mu.Unlock()
		return nil
	})
	start(t, sub)
	start(t, worker)

	st := newStore(t, db, scope)
	w, _ := NewOutboxWriter(scope, writerApp)
	send := func(rollback bool) (string, string) {
		var e, c string
		_, err := inTx(t, db, rollback, func(tx *sql.Tx) (struct{}, error) {
			var err error
			if e, err = w.EnqueueEvent(ctx, SQLTx(tx), name, outboxPayload()); err != nil {
				return struct{}{}, err
			}
			c, err = w.EnqueueCommand(ctx, SQLTx(tx), name, endpoint, outboxPayload())
			return struct{}{}, err
		})
		if err != nil {
			t.Fatal(err)
		}
		return e, c
	}
	send(true)
	eventID, commandID := send(false)

	rt, err := NewRabbitMQTransport(RabbitMQConfig{ApplicationName: "outbox-worker", URL: amqpURL, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	d := newDispatcher(t, st, rt, OutboxOptions{})
	if err := d.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer d.Stop(ctx)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := len(events) >= 1 && len(commands) >= 1
		mu.Unlock()
		if done && d.Stats().Sent >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 1 || events[0] != eventID || len(commands) != 1 || commands[0] != commandID {
		t.Fatalf("events %v commands %v, want %s / %s", events, commands, eventID, commandID)
	}
	if c, _ := st.Counts(ctx); c != (OutboxCounts{Sent: 2}) {
		t.Errorf("%+v", c)
	}
}

func TestOutboxEndToEndMissingEndpointIsPoisonedAndAnUnreachableBrokerIsNotCharged(t *testing.T) {
	db := outboxDB(t)
	amqpURL, _ := env(t)
	name, scope := registerOutboxContract(t), outboxScope()
	writerApp := newMessaging(t, app("orders"), nil)
	_ = writerApp.Sends(name + ":1.0")
	ctx := context.Background()
	if err := writerApp.LoadContracts(ctx); err != nil {
		t.Fatal(err)
	}
	w, _ := NewOutboxWriter(scope, writerApp)
	st := newStore(t, db, scope)
	id, err := inTx(t, db, false, func(tx *sql.Tx) (string, error) {
		return w.EnqueueCommand(ctx, SQLTx(tx), name, app("nobody"), outboxPayload())
	})
	if err != nil {
		t.Fatal(err)
	}

	down, err := NewRabbitMQTransport(RabbitMQConfig{ApplicationName: "outbox-down", URL: "amqp://guest:guest@127.0.0.1:1/", Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	dd := newDispatcher(t, st, down, OutboxOptions{MaxAttempts: 1, StartupRetryTimeout: -1})
	if err := dd.Start(ctx); err == nil {
		t.Fatal("an unreachable broker must fail Start")
	}
	if c, _ := st.Counts(ctx); c.Pending != 1 {
		t.Fatalf("%+v", c)
	}

	live, err := NewRabbitMQTransport(RabbitMQConfig{ApplicationName: "outbox-live", URL: amqpURL, Logger: quiet})
	if err != nil {
		t.Fatal(err)
	}
	if err := live.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer live.Stop(ctx)
	d := newDispatcher(t, st, live, OutboxOptions{MaxAttempts: 1})
	if res, err := d.RunOnce(ctx); err != nil || res.Poisoned != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	if f, _ := st.ListFailed(ctx, 10); len(f) != 1 || f[0].MessageID != id || !strings.HasPrefix(f[0].LastError, "unroutable:") {
		t.Fatalf("%+v", f)
	}
}

func TestOutboxEventRouteIsCreatedOnDemand(t *testing.T) {
	db := outboxDB(t)
	amqpURL, _ := env(t)
	name, scope := registerOutboxContract(t), outboxScope()
	writerApp := newMessaging(t, app("orders"), nil)
	_ = writerApp.Publishes(name + ":1.0")
	ctx := context.Background()
	if err := writerApp.LoadContracts(ctx); err != nil {
		t.Fatal(err)
	}
	w, _ := NewOutboxWriter(scope, writerApp)
	_, err := inTx(t, db, false, func(tx *sql.Tx) (string, error) { return w.EnqueueEvent(ctx, SQLTx(tx), name, outboxPayload()) })
	if err != nil {
		t.Fatal(err)
	}
	// No subscriber and no declared publisher created the exchange: publishing without declaring it would close the channel (404).
	live, _ := NewRabbitMQTransport(RabbitMQConfig{ApplicationName: "outbox-lazy", URL: amqpURL, Logger: quiet})
	if err := live.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer live.Stop(ctx)
	res, err := newDispatcher(t, newStore(t, db, scope), live, OutboxOptions{}).RunOnce(ctx)
	if err != nil || res.Sent != 1 || res.Retried != 0 {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestOutboxUnreadableRowIsPoisonedAndDoesNotStallTheScope(t *testing.T) {
	db, m := outboxDB(t), outboxMessaging(t)
	scope := outboxScope()
	w, _ := NewOutboxWriter(scope, m)
	st, tr := newStore(t, db, scope), newCapture(CapEvents|CapCommands)
	ctx := context.Background()
	bad := uuid.NewString()
	// A foreign writer stored a header that is not a string.
	if _, err := db.Exec("SELECT polytransit_outbox_enqueue_v1($1, $2::uuid, $3, NULL, NULL, $4::jsonb, '{}')", scope, bad, outboxContract, `{"x-message-id":"`+bad+`","n":5}`); err != nil {
		t.Fatal(err)
	}
	good := enqueueEvent(t, db, w)
	res, err := newDispatcher(t, st, tr, OutboxOptions{}).RunOnce(ctx)
	if err != nil || res.Claimed != 2 || res.Poisoned != 1 || res.Sent != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	if got := tr.ids(); len(got) != 1 || got[0] != good {
		t.Fatalf("published %v", got)
	}
	if f, _ := st.ListFailed(ctx, 10); len(f) != 1 || f[0].MessageID != bad || !strings.HasPrefix(f[0].LastError, "unreadable:") {
		t.Errorf("%+v", f)
	}
}

func TestOutboxStopThenStartRunsOneLoopOnAReadyTransport(t *testing.T) {
	db := outboxDB(t)
	st, tr := newStore(t, db, outboxScope()), newCapture(CapEvents|CapCommands)
	d := newDispatcher(t, st, tr, OutboxOptions{})
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := d.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if err := d.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if tr.stopped != 0 {
		t.Errorf("a transport that was already ready is not stopped: %d", tr.stopped)
	}
}
