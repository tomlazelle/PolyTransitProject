package polytransit

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Transactional PostgreSQL outbox for Go (docs/outbox-go.md, PT-922).
//
// The caller's business rows and the message to publish commit in ONE PostgreSQL transaction; a separate dispatcher publishes committed
// messages afterwards and retries until the broker confirms. The guarantee is at-least-once, never exactly-once: a crash after the broker
// confirmed but before the result was recorded publishes the same message (same message id) again, which the consumer inbox deduplicates.
//
// Three parts, deliberately separate:
//   - OutboxWriter joins the transaction YOU opened. It never opens, commits or rolls back one.
//   - PostgresOutboxStore is the dispatcher's side: claim, record a result, retry, poison, retain. Claims carry a token and a lease on the
//     database clock, so a holder whose lease was taken over cannot change the row.
//   - OutboxDispatcher publishes claimed rows through any Transport.
//
// Storage is the SAME table and the same versioned stored functions as the .NET, Python and TypeScript outboxes (polytransit_outbox,
// docs/outbox-postgres.sql and docs/outbox-postgres-functions.sql): rows are separated by the scope (owner), which must be non-empty, and
// a Go worker claims with the .NET rule, so it also honours the ordering keys a .NET writer sets. This file carries no SQL against the table
// itself, only calls to the functions. Nothing here creates tables implicitly; call CreateSchema or apply the two SQL files. Like the inbox it
// works on database/sql, so the package adds no driver dependency (pgx's stdlib adapter and lib/pq both work).

// OutboxTable is the table every SDK shares.
const OutboxTable = "polytransit_outbox"

const maxOutboxScopeLength = 200

var (
	// ErrOutboxTransactionRequired means an enqueue ran without an active transaction; nothing was written (the row would otherwise commit on
	// its own, which is exactly the dual write the outbox exists to prevent).
	ErrOutboxTransactionRequired = errors.New("polytransit: the outbox needs an active transaction")
	// ErrOutboxMessageConflict means a different message with the same message id is already in the outbox (or in another scope). Messages are
	// immutable once enqueued.
	ErrOutboxMessageConflict = errors.New("polytransit: outbox message id already used by a different message")
	// ErrOutboxContractNotValidated means the contract is declared Unvalidated() or not declared. The worker republishes the stored bytes
	// without re-validating them, and several publishers can share one scope, so the enqueue-time check is the only gate: it is mandatory.
	ErrOutboxContractNotValidated = errors.New("polytransit: the contract is not declared with registry validation")
	// ErrOutboxSchema means the outbox table or its functions do not exist (or are older than this SDK needs). Schema creation is explicit:
	// see PostgresOutboxStore.CreateSchema.
	ErrOutboxSchema = errors.New("polytransit: the outbox schema is not installed")
)

func validateOutboxScope(scope string) error {
	if strings.TrimSpace(scope) == "" {
		return errors.New("the outbox scope is required and cannot be empty: it isolates this application's messages from every other application sharing the database")
	}
	if len(scope) > maxOutboxScopeLength {
		return fmt.Errorf("the outbox scope is longer than %d characters", maxOutboxScopeLength)
	}
	return nil
}

// sqlState returns the SQLSTATE of a driver error that exposes one (pgx's *pgconn.PgError does) and "" otherwise.
func sqlState(err error) string {
	var s interface{ SQLState() string }
	if errors.As(err, &s) {
		return s.SQLState()
	}
	return ""
}

// asSchemaError turns "the functions or table are missing" into an actionable error; anything else is returned untouched.
func asSchemaError(err error) error {
	switch sqlState(err) {
	case "42883":
		return fmt.Errorf("%w: the outbox functions are not installed (or are an older version than this SDK needs); apply docs/outbox-postgres-functions.sql as a migration, or call PostgresOutboxStore.CreateSchema: %v", ErrOutboxSchema, err)
	case "42P01":
		return fmt.Errorf("%w: the outbox table '%s' does not exist; call PostgresOutboxStore.CreateSchema once, or apply docs/outbox-postgres.sql and docs/outbox-postgres-functions.sql as migrations: %v", ErrOutboxSchema, OutboxTable, err)
	}
	return err
}

// -- the caller's transaction ------------------------------------------------------------------------------------------------------

// OutboxTx is the caller's open transaction, as far as the outbox needs it: run a statement, and run one that returns a single text value.
// SQLTx adapts a *sql.Tx; adapting pgx.Tx directly takes a few lines (see docs/outbox-go.md). The outbox never begins, commits or rolls back.
type OutboxTx interface {
	// Exec runs a statement that returns no rows.
	Exec(ctx context.Context, query string, args ...any) error
	// QueryText runs a statement that returns one row with one text column ("" for NULL).
	QueryText(ctx context.Context, query string, args ...any) (string, error)
}

type sqlOutboxTx struct{ tx *sql.Tx }

// SQLTx adapts the caller's *sql.Tx. A nil transaction yields a nil OutboxTx, which Enqueue refuses with ErrOutboxTransactionRequired.
func SQLTx(tx *sql.Tx) OutboxTx {
	if tx == nil {
		return nil
	}
	return sqlOutboxTx{tx}
}

func (t sqlOutboxTx) Exec(ctx context.Context, query string, args ...any) error {
	_, err := t.tx.ExecContext(ctx, query, args...)
	return err
}

func (t sqlOutboxTx) QueryText(ctx context.Context, query string, args ...any) (string, error) {
	var s sql.NullString
	if err := t.tx.QueryRowContext(ctx, query, args...).Scan(&s); err != nil {
		return "", err
	}
	return s.String, nil
}

// -- writer ------------------------------------------------------------------------------------------------------------------------

const (
	outboxEnqueue         = "SELECT polytransit_outbox_enqueue_v1($1, $2::uuid, $3, $4, $5, $6::jsonb, $7)"
	outboxSavepoint       = "SAVEPOINT polytransit_outbox_probe"
	outboxSavepointBack   = "ROLLBACK TO SAVEPOINT polytransit_outbox_probe"
	outboxSavepointForget = "RELEASE SAVEPOINT polytransit_outbox_probe"
)

// OutboxWriter writes messages into the caller's own PostgreSQL transaction.
//
// Give it the Messaging to use EnqueueEvent and EnqueueCommand, which validate and build the message exactly like Publish and Send.
// Without one, Enqueue stores a message you prepared yourself. There is deliberately no HTTP enqueue: a remote write to another database
// would break atomicity.
type OutboxWriter struct {
	scope string
	m     *Messaging
}

// NewOutboxWriter returns a writer for the scope (mandatory: at most 200 characters). messaging may be nil.
func NewOutboxWriter(scope string, messaging *Messaging) (*OutboxWriter, error) {
	if err := validateOutboxScope(scope); err != nil {
		return nil, err
	}
	return &OutboxWriter{scope: scope, m: messaging}, nil
}

// Scope is the outbox scope this writer writes to.
func (w *OutboxWriter) Scope() string { return w.scope }

// Enqueue stores msg in the transaction tx. It reports true when a row was written and false when the identical message was already
// enqueued (a retry of the same unit of work). A different message with the same id returns ErrOutboxMessageConflict. Without an
// active transaction nothing is written and it returns ErrOutboxTransactionRequired.
//
// A failed enqueue rolls back to a savepoint, so your transaction stays usable; whether to roll it back is your decision.
func (w *OutboxWriter) Enqueue(ctx context.Context, tx OutboxTx, msg OutboundMessage) (bool, error) {
	if tx == nil {
		return false, fmt.Errorf("%w: pass the transaction that holds your business writes (SQLTx(tx))", ErrOutboxTransactionRequired)
	}
	if msg.TTL > 0 || msg.Transient {
		return false, errors.New("an outbox message is stored and published as a persistent message with no expiry; a TTL or Transient cannot be stored: use Publish for a message that expires")
	}
	id := msg.MessageID()
	if parsed, err := uuid.Parse(id); err != nil || len(id) != 36 || parsed.String() != strings.ToLower(id) {
		return false, fmt.Errorf("the message id %q is not a canonical UUID (36 characters), which the outbox table stores", id)
	}
	for k, v := range msg.Headers {
		if strings.ContainsRune(k, 0) || strings.ContainsRune(v, 0) {
			return false, errors.New("a header contains a NUL character, which PostgreSQL cannot store in jsonb; remove it from the header")
		}
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return false, errors.New("a header is not valid UTF-8, which PostgreSQL cannot store; remove it from the header")
		}
	}
	if bytes.IndexByte(msg.Body, 0) >= 0 {
		return false, errors.New("the body contains a NUL character, which PostgreSQL cannot store in text")
	}
	if !utf8.Valid(msg.Body) {
		return false, errors.New("the body is not valid UTF-8, which PostgreSQL cannot store in text")
	}
	headers, err := json.Marshal(msg.Headers)
	if err != nil {
		return false, err
	}
	var endpoint any
	if msg.Endpoint != "" {
		endpoint = msg.Endpoint
	}

	// SAVEPOINT is only legal inside a transaction block (SQLSTATE 25P01 otherwise): it also proves an adapted transaction is open.
	if err := tx.Exec(ctx, outboxSavepoint); err != nil {
		if sqlState(err) == "25P01" {
			return false, fmt.Errorf("%w: begin one and write your business rows in it; the message was not stored", ErrOutboxTransactionRequired)
		}
		return false, err
	}
	result, err := tx.QueryText(ctx, outboxEnqueue, w.scope, id, msg.Contract.Name, endpoint, nil, string(headers), string(msg.Body))
	if err != nil {
		_ = tx.Exec(ctx, outboxSavepointBack) // keep the caller's transaction usable (it decides whether to roll back)
		return false, asSchemaError(err)
	}
	if err := tx.Exec(ctx, outboxSavepointForget); err != nil {
		return false, err
	}
	switch result {
	case "enqueued":
		return true, nil
	case "duplicate":
		return false, nil
	}
	return false, fmt.Errorf("%w: message id %s is already in the outbox with different content or in another scope; ids are unique across the whole table and a message is immutable once enqueued, so use a new id for a new message", ErrOutboxMessageConflict, id)
}

// EnqueueEvent validates payload and stores the event Publish would send, returning its message id. The contract must be declared with
// Publishes (validated) and loaded (LoadContracts or Start).
func (w *OutboxWriter) EnqueueEvent(ctx context.Context, tx OutboxTx, contract string, payload any, opts ...PublishOption) (string, error) {
	m, err := w.validated(contract, false)
	if err != nil {
		return "", err
	}
	msg, err := m.PrepareEvent(ctx, contract, payload, opts...)
	if err != nil {
		return "", err
	}
	if _, err := w.Enqueue(ctx, tx, msg); err != nil {
		return "", err
	}
	return msg.MessageID(), nil
}

// EnqueueCommand is EnqueueEvent for a command (declared with Sends) addressed to endpoint.
func (w *OutboxWriter) EnqueueCommand(ctx context.Context, tx OutboxTx, contract, endpoint string, payload any, opts ...PublishOption) (string, error) {
	m, err := w.validated(contract, true)
	if err != nil {
		return "", err
	}
	msg, err := m.PrepareCommand(ctx, contract, endpoint, payload, opts...)
	if err != nil {
		return "", err
	}
	if _, err := w.Enqueue(ctx, tx, msg); err != nil {
		return "", err
	}
	return msg.MessageID(), nil
}

func (w *OutboxWriter) validated(contract string, command bool) (*Messaging, error) {
	if w.m == nil {
		return nil, errors.New("EnqueueEvent and EnqueueCommand need NewOutboxWriter(scope, messaging); or prepare the message yourself and call Enqueue")
	}
	if !w.m.IsValidated(contract, command) {
		declare := "Publishes"
		if command {
			declare = "Sends"
		}
		return nil, fmt.Errorf("%w: %s cannot be enqueued in the outbox. Declare it with %s(\"%s:<version>\") (validation is the default) and register the contract; a message that skipped validation could otherwise reach every consumer through the shared outbox. Nothing was written",
			ErrOutboxContractNotValidated, contract, declare, contract)
	}
	return w.m, nil
}

// -- records -----------------------------------------------------------------------------------------------------------------------

// OutboxRecord is a claimed row. ClaimToken fences it: only the holder of the current token can record a result.
type OutboxRecord struct {
	Seq        int64
	MessageID  string
	Contract   string // the contract name only (as .NET writes it); the version is in the x-contract-version header
	Endpoint   string // empty for an event
	Headers    map[string]string
	Body       []byte
	Attempts   int
	ClaimToken string
	// Unreadable is set when the stored row cannot be decoded (for example its headers are not a flat string map); the dispatcher poisons
	// such a row at once instead of retrying it, so later rows still flow.
	Unreadable string
}

// Message is the stored wire message, unchanged: bytes, headers and message id are exactly what was enqueued.
func (r OutboxRecord) Message() (OutboundMessage, error) {
	version, ok := r.Headers[hContractVersion]
	var id ContractIdentity
	if ok {
		id = ContractIdentity{Name: r.Contract, Version: version}
	} else {
		parsed, err := ParseContract(r.Contract)
		if err != nil {
			return OutboundMessage{}, err
		}
		id = parsed
	}
	headers := make(map[string]string, len(r.Headers))
	for k, v := range r.Headers {
		headers[k] = v
	}
	return OutboundMessage{Contract: id, Body: r.Body, Headers: headers, Endpoint: r.Endpoint}, nil
}

// FailedOutboxMessage is a poison row, for diagnostics (no automatic replay: fix the cause, then RequeueFailed it).
type FailedOutboxMessage struct {
	MessageID string
	Contract  string
	Endpoint  string
	Attempts  int
	LastError string
}

// OutboxCounts is the backlog and poison gauges: rows per state for one scope.
type OutboxCounts struct{ Pending, Sent, Failed int64 }

// OutboxFailOutcome is what recording a failure did.
type OutboxFailOutcome string

const (
	OutboxRetry  OutboxFailOutcome = "retry"  // scheduled for another attempt after a delay
	OutboxPoison OutboxFailOutcome = "poison" // attempts exhausted (or a permanent failure): kept as failed
	OutboxLost   OutboxFailOutcome = "lost"   // the claim expired or was replaced: the row was not touched
)

// OutboxOptions tunes the dispatcher. Zero values mean the defaults; a negative RetryInitialDelay means no delay and a negative
// StartupRetryTimeout means fail at once.
type OutboxOptions struct {
	BatchSize           int           // rows claimed per round (default 50)
	Lease               time.Duration // how long a claim lasts; well above the broker confirm timeout, or a slow publish can be published twice (default 1 minute)
	MaxAttempts         int           // claims per row, a crashed attempt included; then poison (default 10)
	RetryInitialDelay   time.Duration // delay before attempt 2; multiplied by the factor each attempt, capped (default 1s)
	RetryMaxDelay       time.Duration // default 5 minutes
	RetryBackoffFactor  float64       // default 2
	PollInterval        time.Duration // idle wait between rounds (default 1s)
	Retention           time.Duration // sent rows older than this are deleted (default 7 days)
	PurgeInterval       time.Duration // default 1 hour
	ShutdownTimeout     time.Duration // how long Stop lets the running round finish before cancelling it (default 30s)
	StartupRetryTimeout time.Duration // how long Start keeps retrying a transport that is not reachable yet (default 30s)
}

func (o OutboxOptions) resolve() (OutboxOptions, error) {
	def := func(v *time.Duration, d time.Duration) {
		if *v == 0 {
			*v = d
		}
	}
	if o.BatchSize == 0 {
		o.BatchSize = 50
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = 10
	}
	if o.RetryBackoffFactor == 0 {
		o.RetryBackoffFactor = 2
	}
	def(&o.Lease, time.Minute)
	def(&o.RetryInitialDelay, time.Second)
	def(&o.RetryMaxDelay, 5*time.Minute)
	def(&o.PollInterval, time.Second)
	def(&o.Retention, 7*24*time.Hour)
	def(&o.PurgeInterval, time.Hour)
	def(&o.ShutdownTimeout, 30*time.Second)
	def(&o.StartupRetryTimeout, 30*time.Second)
	if o.RetryInitialDelay < 0 {
		o.RetryInitialDelay = 0
	}
	if o.StartupRetryTimeout < 0 {
		o.StartupRetryTimeout = 0
	}
	switch {
	case o.BatchSize < 1:
		return o, errors.New("BatchSize must be at least 1")
	case o.MaxAttempts < 1:
		return o, errors.New("MaxAttempts must be at least 1")
	case o.Lease <= 0:
		return o, errors.New("Lease must be positive")
	case o.RetryMaxDelay < o.RetryInitialDelay:
		return o, errors.New("RetryMaxDelay must be at least RetryInitialDelay")
	case o.RetryBackoffFactor < 1:
		return o, errors.New("RetryBackoffFactor must be at least 1")
	case o.PollInterval < 0 || o.ShutdownTimeout < 0:
		return o, errors.New("PollInterval and ShutdownTimeout cannot be negative")
	case o.Retention < 0 || o.PurgeInterval <= 0:
		return o, errors.New("Retention cannot be negative and PurgeInterval must be positive")
	}
	return o, nil
}

// -- store -------------------------------------------------------------------------------------------------------------------------

const (
	outboxReap     = "SELECT polytransit_outbox_reap_v1($1, $2)"
	outboxClaim    = "SELECT seq, message_id::text, contract, endpoint, headers::text, body, attempts, claim_token FROM polytransit_outbox_claim_v1($1, $2, ($3::float8 * interval '1 millisecond'), $4, $5, false)"
	outboxComplete = "SELECT polytransit_outbox_complete_v1($1, $2::uuid, $3)"
	outboxFail     = "SELECT polytransit_outbox_fail_v1($1, $2::uuid, $3, $4, $5, $6, $7::float8, $8::float8, $9::float8, $10)"
	outboxRelease  = "SELECT polytransit_outbox_release_v1($1, $2::uuid, $3, $4)"
	outboxPurge    = "SELECT polytransit_outbox_purge_v1($1, ($2::float8 * interval '1 millisecond'))"
	outboxFailed   = "SELECT message_id::text, contract, endpoint, attempts, last_error FROM polytransit_outbox_failed_v1($1, $2)"
	outboxCounts   = "SELECT state, total FROM polytransit_outbox_counts_v1($1)"
	outboxRequeue  = "SELECT polytransit_outbox_requeue_failed_v1($1, $2::uuid)"
	outboxDiscard  = "SELECT polytransit_outbox_discard_failed_v1($1, $2::uuid)"
	outboxSchemaLk = "SELECT pg_advisory_xact_lock(hashtextextended('polytransit_outbox_schema', 0));"
	outboxComment  = "SELECT obj_description(to_regprocedure('polytransit_outbox_enqueue_v1(text, uuid, text, text, text, jsonb, text)'), 'pg_proc')"
)

var outboxFunctionsRevision = func() int {
	n, _ := strconv.Atoi(regexp.MustCompile(`(?m)^-- revision: (\d+)$`).FindStringSubmatch(OutboxFunctions)[1])
	return n
}()

// PostgresOutboxStore is the dispatcher's view of the outbox table for one scope. It works on a *sql.DB you open with the PostgreSQL
// driver of your choice and never creates the table on its own.
type PostgresOutboxStore struct {
	scope     string
	db        *sql.DB
	abandoned atomic.Int64
}

// NewPostgresOutboxStore returns a store for the scope (mandatory: at most 200 characters).
func NewPostgresOutboxStore(scope string, db *sql.DB) (*PostgresOutboxStore, error) {
	if err := validateOutboxScope(scope); err != nil {
		return nil, err
	}
	if db == nil {
		return nil, errors.New("a *sql.DB is required")
	}
	return &PostgresOutboxStore{scope: scope, db: db}, nil
}

// Scope is the outbox scope this store serves.
func (s *PostgresOutboxStore) Scope() string { return s.scope }

// Abandoned counts the rows this store poisoned at claim time for using every attempt without a recorded result: a crash loop's only signal.
func (s *PostgresOutboxStore) Abandoned() int64 { return s.abandoned.Load() }

// CreateSchema creates the outbox table and indexes if missing (idempotent, serialized by the .NET advisory lock, so replicas and other
// SDKs starting together cannot collide) and installs the functions when missing or older than this build's revision. In production prefer
// applying docs/outbox-postgres.sql and docs/outbox-postgres-functions.sql as migrations, so the application role needs no DDL rights.
func (s *PostgresOutboxStore) CreateSchema(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, outboxSchemaLk+"\n"+OutboxSchema); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("creating the outbox table: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	var comment sql.NullString
	if err := s.db.QueryRowContext(ctx, outboxComment).Scan(&comment); err != nil {
		return err
	}
	if m := regexp.MustCompile(`revision (\d+)`).FindStringSubmatch(comment.String); m != nil {
		if n, _ := strconv.Atoi(m[1]); n >= outboxFunctionsRevision {
			return nil // never overwrite functions a newer build installed
		}
	}
	// The script carries its own BEGIN/COMMIT: run it on a dedicated connection and clear a half-applied one before it returns to the pool.
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, OutboxFunctions); err != nil {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
		return fmt.Errorf("installing the outbox functions: %w", err)
	}
	return nil
}

// Claim claims up to batchSize due rows under lease; every claim counts as an attempt. Rows that already used maxAttempts without a recorded
// result (a dispatcher crashed holding them) become poison instead of being claimed again; abandoned says how many.
func (s *PostgresOutboxStore) Claim(ctx context.Context, batchSize int, lease time.Duration, maxAttempts int) (records []OutboxRecord, abandoned int, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, 0, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err = tx.QueryRowContext(ctx, outboxReap, s.scope, maxAttempts).Scan(&abandoned); err != nil {
		return nil, 0, asSchemaError(err)
	}
	rows, err := tx.QueryContext(ctx, outboxClaim, s.scope, batchSize, float64(lease.Milliseconds()), uuid.NewString(), maxAttempts)
	if err != nil {
		return nil, 0, asSchemaError(err)
	}
	for rows.Next() {
		var r OutboxRecord
		var endpoint sql.NullString
		var headers, body string
		if err = rows.Scan(&r.Seq, &r.MessageID, &r.Contract, &endpoint, &headers, &body, &r.Attempts, &r.ClaimToken); err != nil {
			rows.Close()
			return nil, 0, err
		}
		r.Endpoint, r.Body = endpoint.String, []byte(body)
		if jerr := json.Unmarshal([]byte(headers), &r.Headers); jerr != nil {
			r.Headers, r.Unreadable = nil, fmt.Sprintf("the stored headers are not a flat JSON object of strings: %v", jerr)
		}
		records = append(records, r)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return nil, 0, err
	}
	rows.Close()
	if err = tx.Commit(); err != nil {
		return nil, 0, err
	}
	if abandoned > 0 {
		s.abandoned.Add(int64(abandoned))
	}
	return records, abandoned, nil
}

// Complete marks the row sent. It reports false when the claim expired or was replaced (the row is untouched and will be published again).
func (s *PostgresOutboxStore) Complete(ctx context.Context, r OutboxRecord) (bool, error) {
	var ok sql.NullBool
	if err := s.db.QueryRowContext(ctx, outboxComplete, s.scope, r.MessageID, r.ClaimToken).Scan(&ok); err != nil {
		return false, asSchemaError(err)
	}
	return ok.Bool, nil
}

// Fail records a failed attempt: retry after the backoff delay, or poison when attempts are exhausted or permanent. notSent means nothing
// left this process (the broker was unreachable), so the attempt is not charged against MaxAttempts and the delay grows with the row's age.
func (s *PostgresOutboxStore) Fail(ctx context.Context, r OutboxRecord, reason string, o OutboxOptions, permanent, notSent bool) (OutboxFailOutcome, error) {
	o, err := o.resolve()
	if err != nil {
		return "", err
	}
	return s.fail(ctx, r, reason, o, permanent, notSent)
}

// fail records a failure with options that are already resolved (a zero RetryInitialDelay then means none, not the default).
func (s *PostgresOutboxStore) fail(ctx context.Context, r OutboxRecord, reason string, o OutboxOptions, permanent, notSent bool) (OutboxFailOutcome, error) {
	var state sql.NullString
	err := s.db.QueryRowContext(ctx, outboxFail, s.scope, r.MessageID, r.ClaimToken, permanent, notSent, o.MaxAttempts,
		o.RetryInitialDelay.Seconds(), o.RetryMaxDelay.Seconds(), o.RetryBackoffFactor, reason).Scan(&state)
	switch {
	case err != nil:
		return "", asSchemaError(err)
	case !state.Valid:
		return OutboxLost, nil
	case state.String == "failed":
		return OutboxPoison, nil
	}
	return OutboxRetry, nil
}

// Release gives claimed rows back at once. countAttempt is false for rows never handed to the transport; true for one whose publish was in
// flight (its outcome is unknown, so the attempt stands).
func (s *PostgresOutboxStore) Release(ctx context.Context, records []OutboxRecord, countAttempt bool) error {
	for _, r := range records {
		var ok sql.NullBool
		if err := s.db.QueryRowContext(ctx, outboxRelease, s.scope, r.MessageID, r.ClaimToken, countAttempt).Scan(&ok); err != nil {
			return asSchemaError(err)
		}
	}
	return nil
}

// PurgeSent deletes this scope's rows sent more than retention ago and returns how many.
func (s *PostgresOutboxStore) PurgeSent(ctx context.Context, retention time.Duration) (int, error) {
	var n sql.NullInt64
	if err := s.db.QueryRowContext(ctx, outboxPurge, s.scope, float64(retention.Milliseconds())).Scan(&n); err != nil {
		return 0, asSchemaError(err)
	}
	return int(n.Int64), nil
}

// ListFailed returns this scope's poison rows, oldest failure first.
func (s *PostgresOutboxStore) ListFailed(ctx context.Context, limit int) ([]FailedOutboxMessage, error) {
	rows, err := s.db.QueryContext(ctx, outboxFailed, s.scope, limit)
	if err != nil {
		return nil, asSchemaError(err)
	}
	defer rows.Close()
	var out []FailedOutboxMessage
	for rows.Next() {
		var f FailedOutboxMessage
		var endpoint, lastError sql.NullString
		if err := rows.Scan(&f.MessageID, &f.Contract, &endpoint, &f.Attempts, &lastError); err != nil {
			return nil, err
		}
		f.Endpoint, f.LastError = endpoint.String, lastError.String
		out = append(out, f)
	}
	return out, rows.Err()
}

// Counts returns the rows per state for this scope.
func (s *PostgresOutboxStore) Counts(ctx context.Context) (OutboxCounts, error) {
	rows, err := s.db.QueryContext(ctx, outboxCounts, s.scope)
	if err != nil {
		return OutboxCounts{}, asSchemaError(err)
	}
	defer rows.Close()
	var c OutboxCounts
	for rows.Next() {
		var state string
		var total int64
		if err := rows.Scan(&state, &total); err != nil {
			return OutboxCounts{}, err
		}
		switch state {
		case "pending":
			c.Pending = total
		case "sent":
			c.Sent = total
		case "failed":
			c.Failed = total
		}
	}
	return c, rows.Err()
}

// RequeueFailed returns one poison row to pending with its attempts reset (after fixing the cause). It reports false when there is no such failed row.
func (s *PostgresOutboxStore) RequeueFailed(ctx context.Context, messageID string) (bool, error) {
	return s.boolCall(ctx, outboxRequeue, messageID)
}

// DiscardFailed deletes one poison row, which also unblocks its ordering key. It reports false when there is no such failed row.
func (s *PostgresOutboxStore) DiscardFailed(ctx context.Context, messageID string) (bool, error) {
	return s.boolCall(ctx, outboxDiscard, messageID)
}

func (s *PostgresOutboxStore) boolCall(ctx context.Context, query, messageID string) (bool, error) {
	var ok sql.NullBool
	if err := s.db.QueryRowContext(ctx, query, s.scope, messageID).Scan(&ok); err != nil {
		return false, asSchemaError(err)
	}
	return ok.Bool, nil
}

// -- dispatcher --------------------------------------------------------------------------------------------------------------------

// OutboxDispatchResult is what one round did.
type OutboxDispatchResult struct {
	Claimed  int
	Sent     int
	Retried  int
	Poisoned int
	Lost     int // results that could not be recorded because the claim had expired or been replaced
	Released int // rows handed back unattempted (shutdown, or the batch outlasted half the lease)
}

// OutboxStats are the dispatcher's lifetime counters.
type OutboxStats struct {
	Sent, Retried, Poisoned, Lost, RoundErrors int64
	LastError                                  string
}

// OutboxDispatcher publishes committed outbox rows through a Transport and records the result.
//
// Run any number of dispatchers per scope: rows are claimed with FOR UPDATE SKIP LOCKED under a lease, so no row is dispatched by two at
// once. Start runs the loop in the background; RunOnce is one round (tests, or your own scheduler).
type OutboxDispatcher struct {
	store     *PostgresOutboxStore
	transport Transport
	o         OutboxOptions
	log       *slog.Logger

	sent, retried, poisoned, lost, roundErrors atomic.Int64
	lastErr                                    atomic.Pointer[string]

	routeMu sync.Mutex
	routes  map[ContractIdentity]bool

	// life serialises Start and Stop (Stop holds it until the loop has ended), so a Start cannot overlap a Stop in progress.
	life             sync.Mutex
	stop             chan struct{}
	cancel           context.CancelFunc
	done             chan struct{}
	startedTransport bool
	running          bool
}

// NewOutboxDispatcher validates the options (zero values mean the defaults). A nil logger uses slog.Default().
func NewOutboxDispatcher(store *PostgresOutboxStore, transport Transport, opts OutboxOptions, logger *slog.Logger) (*OutboxDispatcher, error) {
	if store == nil || transport == nil {
		return nil, errors.New("a store and a transport are required")
	}
	o, err := opts.resolve()
	if err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &OutboxDispatcher{store: store, transport: transport, o: o, log: logger, routes: map[ContractIdentity]bool{}}, nil
}

// Stats returns the lifetime counters.
func (d *OutboxDispatcher) Stats() OutboxStats {
	s := OutboxStats{Sent: d.sent.Load(), Retried: d.retried.Load(), Poisoned: d.poisoned.Load(), Lost: d.lost.Load(), RoundErrors: d.roundErrors.Load()}
	if e := d.lastErr.Load(); e != nil {
		s.LastError = *e
	}
	return s
}

// Start starts the transport if it is not ready (retrying a transient failure for StartupRetryTimeout, like Messaging.Start), then
// dispatches in the background until Stop. ctx bounds the start only. Calling Start again while running does nothing.
func (d *OutboxDispatcher) Start(ctx context.Context) error {
	d.life.Lock()
	defer d.life.Unlock()
	if d.running {
		return nil
	}
	started := false
	if !d.transport.IsReady() {
		if err := d.startTransport(ctx); err != nil {
			return err
		}
		started = true
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	d.stop, d.cancel, d.done, d.startedTransport, d.running = make(chan struct{}), cancel, make(chan struct{}), started, true
	go d.run(runCtx, d.stop, d.done)
	return nil
}

func (d *OutboxDispatcher) startTransport(ctx context.Context) error {
	deadline := time.Now().Add(d.o.StartupRetryTimeout)
	delay := 500 * time.Millisecond
	for {
		err := d.transport.Start(ctx)
		if err == nil {
			return nil
		}
		_ = d.transport.Stop(context.WithoutCancel(ctx)) // a half-started transport must not leak its connection
		var se *StartupError
		if !errors.As(err, &se) || !se.Transient || !time.Now().Before(deadline) {
			return err
		}
		wait := time.Duration(float64(min(delay, 10*time.Second)) * (0.5 + rand.Float64()))
		d.log.Warn("outbox: the transport is not available yet; retrying", "scope", d.store.scope, "error", err.Error(), "in", wait.String())
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ctx.Err()
		}
		delay *= 2
	}
}

// Stop lets the running round finish (bounded by ShutdownTimeout and ctx), releases what was not attempted, and stops the transport if
// Start started it. It is idempotent.
func (d *OutboxDispatcher) Stop(ctx context.Context) error {
	d.life.Lock()
	defer d.life.Unlock()
	if !d.running {
		return nil
	}
	stop, cancel, done, started := d.stop, d.cancel, d.done, d.startedTransport
	d.running = false

	close(stop)
	select {
	case <-done:
	case <-time.After(d.o.ShutdownTimeout):
		d.log.Warn("outbox: the running round did not finish in time; cancelling it, its claims expire with their lease", "scope", d.store.scope)
		cancel()
		<-done
	case <-ctx.Done():
		cancel()
		<-done
	}
	cancel()
	if started {
		tctx, tcancel := context.WithTimeout(context.WithoutCancel(ctx), d.o.ShutdownTimeout)
		defer tcancel()
		return d.transport.Stop(tctx)
	}
	return nil
}

func (d *OutboxDispatcher) run(ctx context.Context, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	nextPurge := time.Now()
	for {
		select {
		case <-stop:
			return
		default:
		}
		idle := true
		res, err := d.round(ctx, stop)
		if err != nil {
			d.noteRoundError(err)
		} else {
			idle = res.Claimed == 0
		}
		if !time.Now().Before(nextPurge) { // its own failure (a role without the function) is not a failed dispatch round
			nextPurge = time.Now().Add(d.o.PurgeInterval)
			dbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			purged, perr := d.store.PurgeSent(dbCtx, d.o.Retention)
			cancel()
			switch {
			case perr != nil:
				d.log.Error("outbox: purging sent rows failed; trying again at the next interval", "scope", d.store.scope, "error", perr.Error())
			case purged > 0:
				d.log.Info("outbox: purged sent rows", "scope", d.store.scope, "rows", purged)
			}
		}
		if idle {
			select {
			case <-stop:
				return
			case <-time.After(max(d.o.PollInterval, 50*time.Millisecond)):
			}
		}
	}
}

func (d *OutboxDispatcher) noteRoundError(err error) {
	d.roundErrors.Add(1)
	text := err.Error()
	d.lastErr.Store(&text)
	d.log.Error("outbox: dispatch round failed", "scope", d.store.scope, "error", text)
}

// RunOnce claims a batch, publishes each row with its stored message id and records every result. Cancelling ctx hands the rest back first.
func (d *OutboxDispatcher) RunOnce(ctx context.Context) (OutboxDispatchResult, error) {
	return d.round(ctx, nil)
}

func (d *OutboxDispatcher) round(ctx context.Context, stop <-chan struct{}) (OutboxDispatchResult, error) {
	var res OutboxDispatchResult
	records, abandoned, err := d.store.Claim(ctx, d.o.BatchSize, d.o.Lease, d.o.MaxAttempts)
	if err != nil {
		return res, err
	}
	if abandoned > 0 {
		res.Poisoned += abandoned
		d.poisoned.Add(int64(abandoned))
		d.log.Error("outbox: messages used all their attempts without a recorded result (a dispatcher crashed or was cancelled while holding them) and are now poison; see ListFailed",
			"scope", d.store.scope, "rows", abandoned, "maxAttempts", d.o.MaxAttempts)
	}
	res.Claimed = len(records)
	deadline := time.Now().Add(d.o.Lease / 2) // past this, rows still queued could expire before their turn
	for i, rec := range records {
		if stopped(stop) || ctx.Err() != nil || !time.Now().Before(deadline) {
			res.Released = len(records) - i
			if rerr := d.release(ctx, records[i:], false); rerr != nil {
				return res, rerr
			}
			if ctx.Err() != nil {
				return res, ctx.Err()
			}
			break
		}
		if err := d.dispatch(ctx, rec, &res); err != nil {
			// The database failed: hand the rest back at once instead of holding it for the lease. The row whose result was lost stays
			// leased and is published again after its lease (at-least-once).
			_ = d.release(ctx, records[i+1:], false)
			return res, err
		}
		if ctx.Err() != nil && i+1 < len(records) { // cancelled while publishing: the rest was never attempted
			res.Released = len(records) - i - 1
			_ = d.release(ctx, records[i+1:], false)
			return res, ctx.Err()
		}
	}
	return res, nil
}

func stopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// dbCtx outlives the caller's cancellation: a result that is already known must still be recorded.
func (d *OutboxDispatcher) dbCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
}

func (d *OutboxDispatcher) release(ctx context.Context, records []OutboxRecord, count bool) error {
	if len(records) == 0 {
		return nil
	}
	c, cancel := d.dbCtx(ctx)
	defer cancel()
	err := d.store.Release(c, records, count)
	if err != nil {
		d.log.Warn("outbox: could not release claimed rows; they are reclaimed when the lease expires", "scope", d.store.scope, "error", err.Error())
	}
	return err
}

// dispatch publishes one row and records the result. Only a database failure is returned; a failed publish is recorded, not returned.
func (d *OutboxDispatcher) dispatch(ctx context.Context, rec OutboxRecord, res *OutboxDispatchResult) error {
	if bad := rec.Unreadable; bad != "" {
		d.log.Error("outbox: message cannot be decoded", "scope", d.store.scope, "message", rec.MessageID, "contract", rec.Contract, "error", bad)
		return d.recordFailure(ctx, rec, "unreadable: "+bad, res, true, false)
	}
	perr := d.publish(ctx, rec)
	if perr == nil {
		c, cancel := d.dbCtx(ctx)
		defer cancel()
		ok, err := d.store.Complete(c, rec)
		if err != nil {
			return err
		}
		if !ok {
			d.markLost(rec, res)
			return nil
		}
		res.Sent++
		d.sent.Add(1)
		return nil
	}
	var unreadable *unreadableRecordError
	if errors.As(perr, &unreadable) { // no retry can ever succeed: poison it now
		d.log.Error("outbox: message cannot be decoded", "scope", d.store.scope, "message", rec.MessageID, "contract", rec.Contract, "error", perr.Error())
		return d.recordFailure(ctx, rec, "unreadable: "+perr.Error(), res, true, false)
	}
	var unsupported *UnsupportedCapabilityError
	if errors.As(perr, &unsupported) {
		// Never degraded and never worth retrying: a command is not published as an event. Poison it with an explicit reason.
		d.log.Error("outbox: message cannot be dispatched", "scope", d.store.scope, "message", rec.MessageID, "contract", rec.Contract, "error", perr.Error())
		return d.recordFailure(ctx, rec, "unsupported: "+perr.Error(), res, true, false)
	}
	if ctx.Err() != nil && errors.Is(perr, ctx.Err()) {
		// Cancelled mid-publish: the outcome is unknown, so the attempt stands, but the row is due again at once.
		return d.release(ctx, []OutboxRecord{rec}, true)
	}
	label := fmt.Sprintf("%T", perr)
	outcome, known := ClassifyPublishOutcome(perr)
	if known {
		label = string(outcome)
	}
	d.log.Warn("outbox: publishing failed", "scope", d.store.scope, "message", rec.MessageID, "contract", rec.Contract, "attempt", rec.Attempts, "outcome", label, "error", perr.Error())
	// A missing broker resource is not sent too, but it is a configuration problem a retry will not fix: it is charged against MaxAttempts,
	// unlike an unreachable broker (which heals by itself), so the row ends as poison instead of retrying for ever.
	return d.recordFailure(ctx, rec, label+": "+perr.Error(), res, false, known && outcome == OutcomeNotSent && !errors.Is(perr, ErrResourceMissing))
}

// unreadableRecordError marks a stored row that cannot be turned back into a message.
type unreadableRecordError struct{ error }

func (d *OutboxDispatcher) publish(ctx context.Context, rec OutboxRecord) error {
	msg, err := rec.Message()
	if err != nil {
		return &unreadableRecordError{err}
	}
	need := CapEvents
	if msg.Endpoint != "" {
		need = CapCommands
	}
	if err := requireCapability(d.transport, need, "The outbox row cannot be dispatched through this transport."); err != nil {
		return err
	}
	if msg.Endpoint == "" {
		if rt, ok := d.transport.(EventRouteTransport); ok {
			d.routeMu.Lock()
			known := d.routes[msg.Contract]
			d.routeMu.Unlock()
			if !known {
				if err := rt.EnsureEventRoute(ctx, msg.Contract); err != nil {
					return err
				}
				d.routeMu.Lock()
				d.routes[msg.Contract] = true
				d.routeMu.Unlock()
			}
		}
	}
	return d.transport.Publish(ctx, msg)
}

func (d *OutboxDispatcher) recordFailure(ctx context.Context, rec OutboxRecord, reason string, res *OutboxDispatchResult, permanent, notSent bool) error {
	c, cancel := d.dbCtx(ctx)
	defer cancel()
	outcome, err := d.store.fail(c, rec, reason, d.o, permanent, notSent)
	if err != nil {
		return err
	}
	switch outcome {
	case OutboxLost:
		d.markLost(rec, res)
	case OutboxPoison:
		res.Poisoned++
		d.poisoned.Add(1)
		d.log.Error("outbox: message is poison", "scope", d.store.scope, "message", rec.MessageID, "contract", rec.Contract, "attempts", rec.Attempts, "error", reason)
	default:
		res.Retried++
		d.retried.Add(1)
	}
	return nil
}

func (d *OutboxDispatcher) markLost(rec OutboxRecord, res *OutboxDispatchResult) {
	res.Lost++
	d.lost.Add(1)
	d.log.Warn("outbox: the claim expired or was replaced before its result was recorded; the message will be published again (at-least-once)", "scope", d.store.scope, "message", rec.MessageID)
}
