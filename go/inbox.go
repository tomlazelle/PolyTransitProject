package polytransit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Opt-in consumer idempotency (docs/idempotency.md): remember processed message ids per consumer.

// BeginResult is what InboxStore.TryBegin decided.
type BeginResult string

const (
	BeginStarted    BeginResult = "started"     // run the handler, then Complete or Abandon
	BeginDuplicate  BeginResult = "duplicate"   // already processed: acknowledge without running the handler
	BeginInProgress BeginResult = "in-progress" // another worker holds an unexpired lease: look again later
)

// Claim is the outcome of TryBegin. Token identifies the claim when Result is BeginStarted.
type Claim struct {
	Result BeginResult
	Token  string
}

// InboxStore is keyed by (consumer, messageID). TryBegin must be atomic: of many concurrent callers for one key exactly one gets
// BeginStarted. Started means run the handler, then Complete or Abandon; Duplicate means acknowledge without running it; InProgress
// means another worker holds an unexpired lease.
type InboxStore interface {
	TryBegin(ctx context.Context, consumer, messageID string, lease time.Duration) (Claim, error)
	// Complete marks the message processed. It is idempotent.
	Complete(ctx context.Context, consumer, messageID string) error
	// Abandon releases this claim only: if the lease expired and another worker took over, that worker's claim is left alone.
	Abandon(ctx context.Context, consumer, messageID, token string) error
	// Purge deletes processed records older than retention for these consumers only (a store may be shared across applications).
	Purge(ctx context.Context, retention time.Duration, consumers []string) (int, error)
}

// InboxOptions tunes the inbox. Zero values mean the defaults.
type InboxOptions struct {
	// Lease is how long one worker may hold a message before another may take it over. Longer than your slowest handler. Default 5 minutes.
	Lease time.Duration
	// Retention is how long processed records are kept; a later duplicate runs the handler again. Default 7 days.
	Retention time.Duration
	// PurgeInterval is how often expired records are purged. Default 1 hour.
	PurgeInterval time.Duration
}

// InMemoryInboxStore is the development and test store: it lives in this process only.
type InMemoryInboxStore struct {
	now func() time.Time

	mu      sync.Mutex
	entries map[[2]string]*memInboxEntry
}

type memInboxEntry struct {
	done  bool
	at    time.Time // lease expiry while processing, completion time when done
	token string
}

// NewInMemoryInboxStore uses the real clock.
func NewInMemoryInboxStore() *InMemoryInboxStore { return NewInMemoryInboxStoreWithClock(time.Now) }

// NewInMemoryInboxStoreWithClock lets tests move time.
func NewInMemoryInboxStoreWithClock(now func() time.Time) *InMemoryInboxStore {
	return &InMemoryInboxStore{now: now, entries: map[[2]string]*memInboxEntry{}}
}

func (s *InMemoryInboxStore) TryBegin(_ context.Context, consumer, messageID string, lease time.Duration) (Claim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, t := [2]string{consumer, messageID}, s.now()
	if e := s.entries[key]; e != nil {
		if e.done {
			return Claim{Result: BeginDuplicate}, nil
		}
		if e.at.After(t) {
			return Claim{Result: BeginInProgress}, nil
		}
	}
	token := uuid.NewString()
	s.entries[key] = &memInboxEntry{at: t.Add(lease), token: token}
	return Claim{Result: BeginStarted, Token: token}, nil
}

func (s *InMemoryInboxStore) Complete(_ context.Context, consumer, messageID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[[2]string{consumer, messageID}] = &memInboxEntry{done: true, at: s.now()}
	return nil
}

func (s *InMemoryInboxStore) Abandon(_ context.Context, consumer, messageID, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := [2]string{consumer, messageID}
	if e := s.entries[key]; e != nil && !e.done && e.token == token {
		delete(s.entries, key)
	}
	return nil
}

func (s *InMemoryInboxStore) Purge(_ context.Context, retention time.Duration, consumers []string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := s.now().Add(-retention)
	n := 0
	for key, e := range s.entries {
		if e.done && e.at.Before(cutoff) && slices.Contains(consumers, key[0]) {
			delete(s.entries, key)
			n++
		}
	}
	return n, nil
}

// InboxSchema is the PostgreSQL schema shared by every SDK (docs/inbox-postgres.sql).
const InboxSchema = `
CREATE TABLE IF NOT EXISTS polytransit_inbox (
    consumer     text        NOT NULL,
    message_id   text        NOT NULL,
    state        text        NOT NULL CHECK (state IN ('processing', 'done')),
    lease_until  timestamptz NOT NULL,
    completed_at timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    claim_token  text,
    PRIMARY KEY (consumer, message_id)
);
ALTER TABLE polytransit_inbox ADD COLUMN IF NOT EXISTS claim_token text;
CREATE INDEX IF NOT EXISTS polytransit_inbox_done_idx ON polytransit_inbox (completed_at) WHERE state = 'done';
`

const inboxComplete = `
INSERT INTO polytransit_inbox (consumer, message_id, state, lease_until, completed_at)
VALUES ($1, $2, 'done', now(), now())
ON CONFLICT (consumer, message_id) DO UPDATE SET state = 'done', completed_at = now()
`

// DBExecutor is the part of *sql.DB, *sql.Tx and *sql.Conn the PostgreSQL store uses.
type DBExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// PostgresInboxStore is the durable inbox in PostgreSQL (schema: docs/inbox-postgres.sql, shared with the .NET, Python and TypeScript
// SDKs). It works on a *sql.DB you open with the PostgreSQL driver of your choice (pgx's stdlib, lib/pq), so this package adds no
// driver dependency. The database clock decides lease expiry. To make your business write and the "processed" mark atomic, call
// CompleteIn with your own transaction.
type PostgresInboxStore struct {
	db           *sql.DB
	createSchema bool

	mu   sync.Mutex
	done bool
}

// NewPostgresInboxStore creates the table on first use when createSchema is true.
func NewPostgresInboxStore(db *sql.DB, createSchema bool) *PostgresInboxStore {
	return &PostgresInboxStore{db: db, createSchema: createSchema}
}

// init creates the schema once. A transient failure (the database is not up yet) does not poison the store: the next call tries again.
func (s *PostgresInboxStore) init(ctx context.Context) error {
	if !s.createSchema {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return nil
	}
	if _, err := s.db.ExecContext(ctx, InboxSchema); err != nil {
		return fmt.Errorf("creating the inbox table: %w", err)
	}
	s.done = true
	return nil
}

func (s *PostgresInboxStore) TryBegin(ctx context.Context, consumer, messageID string, lease time.Duration) (Claim, error) {
	if err := s.init(ctx); err != nil {
		return Claim{}, err
	}
	token := uuid.NewString()
	var one int
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO polytransit_inbox (consumer, message_id, state, lease_until, claim_token)
		 VALUES ($1, $2, 'processing', now() + ($3::bigint * interval '1 millisecond'), $4)
		 ON CONFLICT (consumer, message_id) DO UPDATE
		    SET state = 'processing', lease_until = EXCLUDED.lease_until, claim_token = EXCLUDED.claim_token
		  WHERE polytransit_inbox.state = 'processing' AND polytransit_inbox.lease_until < now()
		 RETURNING 1`, consumer, messageID, lease.Milliseconds(), token).Scan(&one)
	if err == nil {
		return Claim{Result: BeginStarted, Token: token}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Claim{}, err
	}
	var state string
	err = s.db.QueryRowContext(ctx, "SELECT state FROM polytransit_inbox WHERE consumer = $1 AND message_id = $2", consumer, messageID).Scan(&state)
	switch {
	case errors.Is(err, sql.ErrNoRows): // purged between the two statements: the next delivery starts it
		return Claim{Result: BeginInProgress}, nil
	case err != nil:
		return Claim{}, err
	case state == "done":
		return Claim{Result: BeginDuplicate}, nil
	}
	return Claim{Result: BeginInProgress}, nil
}

func (s *PostgresInboxStore) Complete(ctx context.Context, consumer, messageID string) error {
	return s.CompleteIn(ctx, s.db, consumer, messageID)
}

// CompleteIn marks the message processed using exec, typically your own *sql.Tx, so the mark commits with your business writes.
// The pipeline still calls Complete afterwards; it is idempotent.
func (s *PostgresInboxStore) CompleteIn(ctx context.Context, exec DBExecutor, consumer, messageID string) error {
	if err := s.init(ctx); err != nil {
		return err
	}
	_, err := exec.ExecContext(ctx, inboxComplete, consumer, messageID)
	return err
}

func (s *PostgresInboxStore) Abandon(ctx context.Context, consumer, messageID, token string) error {
	if err := s.init(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx,
		"DELETE FROM polytransit_inbox WHERE consumer = $1 AND message_id = $2 AND state = 'processing' AND claim_token = $3", consumer, messageID, token)
	return err
}

func (s *PostgresInboxStore) Purge(ctx context.Context, retention time.Duration, consumers []string) (int, error) {
	if len(consumers) == 0 {
		return 0, nil
	}
	if err := s.init(ctx); err != nil {
		return 0, err
	}
	// The consumer list is bound as individual parameters so no driver-specific array type is needed.
	holders := make([]string, len(consumers))
	args := []any{retention.Milliseconds()}
	for i, c := range consumers {
		holders[i] = fmt.Sprintf("$%d", i+2)
		args = append(args, c)
	}
	res, err := s.db.ExecContext(ctx,
		"DELETE FROM polytransit_inbox WHERE state = 'done' AND completed_at < now() - ($1::bigint * interval '1 millisecond') AND consumer IN ("+strings.Join(holders, ",")+")", args...)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// inboxGuard is shared by the consumers of one application: it owns the store, the settings and the purge schedule.
type inboxGuard struct {
	store InboxStore
	opts  InboxOptions
	now   func() time.Time

	mu        sync.Mutex
	nextPurge time.Time
	consumers map[string]bool
}

func newInboxGuard(store InboxStore, opts InboxOptions, now func() time.Time) *inboxGuard {
	if opts.Lease == 0 {
		opts.Lease = 5 * time.Minute
	}
	if opts.Retention == 0 {
		opts.Retention = 7 * 24 * time.Hour
	}
	if opts.PurgeInterval == 0 {
		opts.PurgeInterval = time.Hour
	}
	if now == nil {
		now = time.Now
	}
	return &inboxGuard{store: store, opts: opts, now: now, consumers: map[string]bool{}}
}

// register records a consumer whose records this application is responsible for purging.
func (g *inboxGuard) register(consumer string) {
	g.mu.Lock()
	g.consumers[consumer] = true
	g.mu.Unlock()
}

// purgeInBackground starts a purge if one is due, off the message path: housekeeping must neither delay nor fail a message, so it only logs.
func (g *inboxGuard) purgeInBackground(logf func(msg string, err error)) {
	g.mu.Lock()
	t := g.now()
	if t.Before(g.nextPurge) {
		g.mu.Unlock()
		return
	}
	g.nextPurge = t.Add(g.opts.PurgeInterval)
	consumers := make([]string, 0, len(g.consumers))
	for c := range g.consumers {
		consumers = append(consumers, c)
	}
	g.mu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := g.store.Purge(ctx, g.opts.Retention, consumers); err != nil {
			logf("inbox purge failed; trying again at the next interval", err)
		}
	}()
}
