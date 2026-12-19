package polytransit

// Scheduling the future first delivery of an event or a command (ADR 008, wiki: Scheduling).
//
// This is the portable abstraction only: Scheduler (what application code calls), ScheduleProvider (what a scheduling backend implements), the value types and
// the error taxonomy, and an in-memory FakeScheduleProvider for tests. It stores and times nothing itself. Concrete providers (the HTTP scheduling gateway
// fronting the native, Hangfire or Quartz engines) plug in through the same interface, so application code does not change when the backend does.
//
// Guarantees (the same as the .NET, Python and TypeScript SDKs): the payload is validated against its contract before anything is accepted; due times are UTC
// instants; an accepted schedule is durable in the provider but NOT delivered ("dispatched" means the broker confirmed the publish); delivery is at-least-once
// with the same message id; an unsupported operation fails instead of being approximated; there is no fallback to an immediate publish.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// ---- identifiers, wire values, results -----------------------------------------------------------------------------------------------------------------

var (
	scheduleIDRE = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	instantRE    = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-]00:00)$`)
)

// ScheduleID is the portable, opaque identifier of a schedule: 1-128 characters of A-Za-z0-9._:- . Every provider and every language SDK means the same thing by it.
type ScheduleID string

// ParseScheduleID checks a string.
func ParseScheduleID(s string) (ScheduleID, error) {
	if !scheduleIDRE.MatchString(s) {
		return "", errors.New("a schedule id is 1-128 characters of A-Z a-z 0-9 . _ : -")
	}
	return ScheduleID(s), nil
}

// NewScheduleID returns "sch_" followed by 32 hex digits, like the .NET SDK mints.
func NewScheduleID() ScheduleID {
	return ScheduleID("sch_" + strings.ReplaceAll(uuid.NewString(), "-", ""))
}

func (id ScheduleID) String() string { return string(id) }

// ScheduleKind is what is scheduled.
type ScheduleKind string

const (
	KindEvent   ScheduleKind = "event"
	KindCommand ScheduleKind = "command"
)

// ScheduleStatus: scheduled -> dispatching -> dispatched; scheduled -> cancelled; a failed attempt returns to scheduled (retry) or ends failed.
// StatusDispatched means the broker confirmed the publish, not that anyone consumed the message.
type ScheduleStatus string

const (
	StatusScheduled   ScheduleStatus = "scheduled"
	StatusDispatching ScheduleStatus = "dispatching"
	StatusDispatched  ScheduleStatus = "dispatched"
	StatusCancelled   ScheduleStatus = "cancelled"
	StatusFailed      ScheduleStatus = "failed"
)

// CreateOutcome is the result of creating a schedule.
type CreateOutcome string

const (
	// CreateCreated: a new schedule was stored.
	CreateCreated CreateOutcome = "created"
	// CreateAlreadyExists: the idempotency key was already used with identical content; the existing schedule is returned.
	CreateAlreadyExists CreateOutcome = "alreadyExists"
)

// CancelOutcome is the result of cancelling a schedule.
type CancelOutcome string

const (
	CancelCancelled        CancelOutcome = "cancelled"
	CancelAlreadyCancelled CancelOutcome = "alreadyCancelled"
	// CancelTooLate: dispatch has begun or finished; nothing was changed and the message may be (or have been) delivered.
	CancelTooLate  CancelOutcome = "tooLate"
	CancelNotFound CancelOutcome = "notFound"
)

// RescheduleOutcome is the result of moving a schedule.
type RescheduleOutcome string

const (
	RescheduleRescheduled RescheduleOutcome = "rescheduled"
	RescheduleTooLate     RescheduleOutcome = "tooLate"
	RescheduleCancelled   RescheduleOutcome = "cancelled"
	RescheduleNotFound    RescheduleOutcome = "notFound"
)

// Wire value lists, in the gateway's order (checked against its OpenAPI file in tests).
var (
	ScheduleKinds      = []ScheduleKind{KindEvent, KindCommand}
	ScheduleStatuses   = []ScheduleStatus{StatusScheduled, StatusDispatching, StatusDispatched, StatusCancelled, StatusFailed}
	CreateOutcomes     = []CreateOutcome{CreateCreated, CreateAlreadyExists}
	CancelOutcomes     = []CancelOutcome{CancelCancelled, CancelAlreadyCancelled, CancelTooLate, CancelNotFound}
	RescheduleOutcomes = []RescheduleOutcome{RescheduleRescheduled, RescheduleTooLate, RescheduleCancelled, RescheduleNotFound}
)

// FormatInstant is the one wire format for an instant: UTC, millisecond precision, trailing Z ("2030-01-01T00:00:00.000Z"). The time is rounded UP to the
// millisecond so a schedule is never dispatched before the time that was asked for.
func FormatInstant(t time.Time) string {
	return roundUpMillis(t).UTC().Format("2006-01-02T15:04:05.000Z")
}

// ParseInstant reads an RFC 3339 instant in UTC (Z or +00:00). A local offset or no offset is rejected; sub-millisecond digits round up.
func ParseInstant(s string) (time.Time, error) {
	if !instantRE.MatchString(s) {
		return time.Time{}, fmt.Errorf("'%s' is not an RFC 3339 instant in UTC (ending in Z or +00:00)", s)
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("'%s' is not a valid instant: %w", s, err)
	}
	return roundUpMillis(t.UTC()), nil
}

func roundUpMillis(t time.Time) time.Time {
	if t.Nanosecond()%int(time.Millisecond) != 0 {
		t = t.Truncate(time.Millisecond).Add(time.Millisecond)
	}
	return t
}

// requireInstant accepts any non-zero time.Time (a Go time is an absolute instant, so there is no "local time" to get wrong) and returns it in UTC.
func requireInstant(t time.Time) (time.Time, error) {
	if t.IsZero() {
		return time.Time{}, errors.New("a due time is required (the zero time.Time is refused so a schedule never fires at year 1)")
	}
	return roundUpMillis(t.UTC()), nil
}

// SchedulerCapabilities is what a provider can do. An operation it cannot do fails with *SchedulerCapabilityError; it is never approximated or replaced by an
// immediate publish.
type SchedulerCapabilities struct {
	Provider         string
	Events           bool
	Commands         bool
	Cancel           bool
	Reschedule       bool
	IdempotentCreate bool
	Durable          bool
	OwnerChecks      bool
}

// ScheduleRequest is handed to a provider after the payload was validated against its contract. Payload is the exact JSON that will be sent.
type ScheduleRequest struct {
	Kind            ScheduleKind
	Contract        string
	ContractVersion string
	DueAtUTC        time.Time
	Payload         json.RawMessage
	Endpoint        string // commands only
	IdempotencyKey  string
	CorrelationID   string
	CausationID     string
}

// ScheduleResult is the answer to creating a schedule.
type ScheduleResult struct {
	ID        ScheduleID
	Outcome   CreateOutcome
	Status    ScheduleStatus
	DueAtUTC  time.Time
	MessageID string
}

// RescheduleResult is the answer to moving a schedule. DueAtUTC is set only for RescheduleRescheduled.
type RescheduleResult struct {
	Outcome  RescheduleOutcome
	DueAtUTC time.Time
}

// ScheduleInfo is a schedule as a provider reports it. It never contains the payload (it may be sensitive and the caller already has it).
type ScheduleInfo struct {
	ID              ScheduleID
	Status          ScheduleStatus
	Kind            ScheduleKind
	Contract        string
	ContractVersion string
	Endpoint        string
	DueAtUTC        time.Time
	MessageID       string
	CreatedAtUTC    time.Time
	DispatchedAtUTC *time.Time
	Attempts        int
	LastError       string
}

// ---- errors ------------------------------------------------------------------------------------------------------------------------------------------

// ErrScheduling matches every scheduling failure with errors.Is. Nothing was scheduled, changed or approximated unless the specific error says otherwise.
var ErrScheduling = errors.New("polytransit: scheduling failed")

// Sentinels for the lifecycle and credential failures; all match ErrScheduling.
var (
	ErrSchedulerNotStarted = fmt.Errorf("%w: the scheduler is not started: call Start first", ErrScheduling)
	ErrSchedulerClosed     = fmt.Errorf("%w: the scheduler is closed", ErrScheduling)
	// ErrSchedulerAuth: the backend refused the credentials (not authenticated, or the token lacks the scope, namespace or owner for this operation).
	ErrSchedulerAuth = fmt.Errorf("%w: the scheduling backend refused the credentials", ErrScheduling)
)

// ScheduleConflictError: the idempotency key was already used with different content (contract, payload, endpoint, kind or due time).
type ScheduleConflictError struct{ IdempotencyKey string }

func (e *ScheduleConflictError) Error() string {
	return "polytransit: this idempotency key was already used with different content"
}
func (e *ScheduleConflictError) Is(target error) bool { return target == ErrScheduling }

// SchedulerCapabilityError: the provider does not support the requested operation; nothing was scheduled or changed.
type SchedulerCapabilityError struct{ Provider, Capability string }

func (e *SchedulerCapabilityError) Error() string {
	return fmt.Sprintf("polytransit: scheduler provider '%s' does not support %s", e.Provider, e.Capability)
}
func (e *SchedulerCapabilityError) Is(target error) bool { return target == ErrScheduling }

// ErrSchedulerTransportMismatch matches (errors.Is) a *SchedulerTransportMismatchError.
var ErrSchedulerTransportMismatch = errors.New("polytransit: the scheduling gateway dispatches to another transport")

// SchedulerTransportMismatchError: the gateway dispatches to another broker than the one this application uses (GatewayConfig.ExpectedTransport), so scheduled
// messages would never arrive. Nothing was scheduled.
type SchedulerTransportMismatchError struct{ Expected, Gateway string }

func (e *SchedulerTransportMismatchError) Error() string {
	return fmt.Sprintf("polytransit: this application uses the '%s' transport but the scheduling gateway dispatches to '%s'; point the scheduler at a gateway for '%s'", e.Expected, e.Gateway, e.Expected)
}
func (e *SchedulerTransportMismatchError) Is(target error) bool {
	return target == ErrScheduling || target == ErrSchedulerTransportMismatch
}

// SchedulerUnavailableError: the scheduling backend could not be reached or failed. Publishing and consuming are unaffected. MaybeApplied is false when the
// request provably never took effect (not sent, or the backend said it failed before changing anything): the call is safe to repeat. It is true when the outcome
// is unknown (a timeout or a lost response after the request was sent): the schedule may exist, so repeat a create only with an idempotency key, and check the
// status before repeating a cancel or reschedule.
type SchedulerUnavailableError struct {
	Message      string
	MaybeApplied bool
	Cause        error
}

func (e *SchedulerUnavailableError) Error() string        { return "polytransit: " + e.Message }
func (e *SchedulerUnavailableError) Unwrap() error        { return e.Cause }
func (e *SchedulerUnavailableError) Is(target error) bool { return target == ErrScheduling }

// ScheduleRejectedError: the backend refused the request as not acceptable (for example the contract is not served by it). Code is the backend's stable error
// code; nothing was scheduled.
type ScheduleRejectedError struct{ Code, Message string }

func (e *ScheduleRejectedError) Error() string        { return "polytransit: " + e.Code + ": " + e.Message }
func (e *ScheduleRejectedError) Is(target error) bool { return target == ErrScheduling }

// ---- provider interface and registry -----------------------------------------------------------------------------------------------------------------

// ScheduleProvider is what a scheduling backend implements. Providers store and time schedules; validation, instant checks and capability checks happen in
// Scheduler before a provider is called. Implementations return the errors above and report races as outcomes (tooLate), never as errors. Every method takes a
// context: cancelling it before the request is sent changes nothing; cancelling a write already sent leaves the outcome unknown.
type ScheduleProvider interface {
	Capabilities() SchedulerCapabilities
	Create(ctx context.Context, req ScheduleRequest) (ScheduleResult, error)
	// Get returns (nil, nil) when the schedule does not exist (or is not visible to the caller).
	Get(ctx context.Context, id ScheduleID) (*ScheduleInfo, error)
	Cancel(ctx context.Context, id ScheduleID) (CancelOutcome, error)
	Reschedule(ctx context.Context, id ScheduleID, dueAtUTC time.Time) (RescheduleResult, error)
	// Close releases connections. Called once by Scheduler.Close, after in-flight calls finished.
	Close(ctx context.Context) error
}

// ProviderOpener is implemented by providers that need to connect or discover capabilities before use. Scheduler.Start calls Open once.
type ProviderOpener interface {
	Open(ctx context.Context) error
}

// ProviderFactory builds a provider from settings.
type ProviderFactory func(settings map[string]any) (ScheduleProvider, error)

var (
	providersMu sync.Mutex
	providers   = map[string]ProviderFactory{}
)

// RegisterProvider makes CreateProvider(name, settings) build a provider, so an application can choose its backend by configuration. Registering a name twice
// panics (a programming error, like database/sql.Register).
func RegisterProvider(name string, factory ProviderFactory) {
	if name == "" || factory == nil {
		panic("polytransit: RegisterProvider needs a name and a factory")
	}
	providersMu.Lock()
	defer providersMu.Unlock()
	if _, dup := providers[name]; dup {
		panic("polytransit: a scheduling provider named '" + name + "' is already registered")
	}
	providers[name] = factory
}

// CreateProvider builds the provider registered under name.
func CreateProvider(name string, settings map[string]any) (ScheduleProvider, error) {
	providersMu.Lock()
	factory, ok := providers[name]
	known := make([]string, 0, len(providers))
	for k := range providers {
		known = append(known, k)
	}
	providersMu.Unlock()
	if !ok {
		sort.Strings(known)
		return nil, fmt.Errorf("no scheduling provider named '%s' is registered (known: %s)", name, strings.Join(known, ", "))
	}
	return factory(settings)
}

func init() {
	RegisterProvider("fake", func(map[string]any) (ScheduleProvider, error) { return NewFakeScheduleProvider(), nil })
}

// ---- the scheduler -----------------------------------------------------------------------------------------------------------------------------------

// SchedulerConfig configures a Scheduler.
type SchedulerConfig struct {
	Provider ScheduleProvider
	// RegistryURL is where payload schemas come from. Not needed when every contract is declared Unvalidated() (the backend validates) or Schemas has them.
	RegistryURL       string
	RegistryToken     string
	RegistryTokenFunc TokenFunc
	// Schemas are JSON Schema documents by "name:version", for tests and offline use.
	Schemas map[string][]byte
}

// ScheduleOption adjusts one create call.
type ScheduleOption func(*scheduleSettings)

type scheduleSettings struct{ key, correlation, causation string }

// WithIdempotencyKey: 1-200 characters, no control characters. Same key and content: the existing schedule; same key, different content: *ScheduleConflictError.
func WithIdempotencyKey(key string) ScheduleOption { return func(s *scheduleSettings) { s.key = key } }

// WithScheduleCorrelationID sets the correlation id of the message that will be published.
func WithScheduleCorrelationID(id string) ScheduleOption {
	return func(s *scheduleSettings) { s.correlation = id }
}

// WithScheduleCausationID sets the causation id of the message that will be published.
func WithScheduleCausationID(id string) ScheduleOption {
	return func(s *scheduleSettings) { s.causation = id }
}

const (
	schedNew = iota
	schedStarted
	schedClosed
)

// Scheduler schedules events and commands through a ScheduleProvider.
//
//	s, _ := polytransit.NewScheduler(polytransit.SchedulerConfig{Provider: provider, RegistryURL: "http://localhost:5050"})
//	_ = s.Events("orders.order-cancelled:1.0")
//	_ = s.Start(ctx)
//	defer s.Close(ctx)
//	r, err := s.ScheduleEvent(ctx, "orders.order-cancelled", payload, time.Now().Add(time.Hour), polytransit.WithIdempotencyKey("cancel:42"))
//
// Contracts are declared before Start; Start loads them from the registry (or Schemas) so every payload is validated before anything is accepted, exactly as
// Publish does. Scheduling is separate from consuming: a scheduled message is delivered once, later, by the backend; consumer retry and backoff are unrelated.
type Scheduler struct {
	cfg SchedulerConfig

	mu         sync.Mutex
	state      int
	events     map[string]ContractIdentity
	commands   map[string]ContractIdentity
	validated  map[ContractIdentity]bool
	contracts  map[ContractIdentity]*SchemaValidator
	inflight   sync.WaitGroup
	startMu    sync.Mutex // serializes Start, and lets Close wait for a start in progress
	closing    chan struct{}
	closeError error
}

// NewScheduler checks the configuration.
func NewScheduler(cfg SchedulerConfig) (*Scheduler, error) {
	if cfg.Provider == nil {
		return nil, errors.New("polytransit: SchedulerConfig.Provider is required")
	}
	return &Scheduler{
		cfg: cfg, events: map[string]ContractIdentity{}, commands: map[string]ContractIdentity{}, validated: map[ContractIdentity]bool{},
		contracts: map[ContractIdentity]*SchemaValidator{},
	}, nil
}

// Capabilities reports what the provider can do (for the gateway provider, after Start).
func (s *Scheduler) Capabilities() SchedulerCapabilities { return s.cfg.Provider.Capabilities() }

// Events declares an event contract ("name:version") this application schedules. Unvalidated() skips the local schema check and needs no registry: use it
// only when the backend validates (the scheduling gateway always does).
func (s *Scheduler) Events(contract string, opts ...DeclOption) error {
	return s.declare(s.events, contract, opts)
}

// Commands declares a command contract ("name:version") this application schedules to a named endpoint.
func (s *Scheduler) Commands(contract string, opts ...DeclOption) error {
	return s.declare(s.commands, contract, opts)
}

func (s *Scheduler) declare(target map[string]ContractIdentity, contract string, opts []DeclOption) error {
	id, err := ParseContract(contract)
	if err != nil {
		return err
	}
	var d declOptions
	for _, o := range opts {
		o(&d)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != schedNew {
		return fmt.Errorf("%w: contracts are declared before Start", ErrScheduling)
	}
	if existing, ok := target[id.Name]; ok && existing != id {
		return fmt.Errorf("%w: %s is already declared as version %s", ErrScheduling, id.Name, existing.Version)
	}
	if prev, ok := s.validated[id]; ok && prev == d.unvalidated {
		return fmt.Errorf("%w: %s is declared both with and without local validation; declare it the same way everywhere", ErrScheduling, id)
	}
	s.validated[id] = !d.unvalidated
	target[id.Name] = id
	return nil
}

// Start loads and compiles the declared contracts and opens the provider. It fails with *StartupError naming each contract that is missing or invalid. A failed
// Start is final: the provider is closed and a new Scheduler is needed.
func (s *Scheduler) Start(ctx context.Context) error {
	s.startMu.Lock()
	err := s.doStart(ctx)
	s.startMu.Unlock()
	if err != nil && !errors.Is(err, ErrSchedulerClosed) {
		_ = s.Close(context.WithoutCancel(ctx)) // release the provider's connections; the startup error is the one the caller needs
	}
	return err
}

func (s *Scheduler) doStart(ctx context.Context) error {
	s.mu.Lock()
	switch s.state {
	case schedClosed:
		s.mu.Unlock()
		return fmt.Errorf("%w: this scheduler was closed; create a new one", ErrSchedulerClosed)
	case schedStarted:
		s.mu.Unlock()
		return nil
	}
	wanted := make([]ContractIdentity, 0, len(s.events)+len(s.commands))
	for _, id := range s.events {
		wanted = append(wanted, id)
	}
	for _, id := range s.commands {
		wanted = append(wanted, id)
	}
	validated := map[ContractIdentity]bool{}
	for k, v := range s.validated {
		validated[k] = v
	}
	s.mu.Unlock()

	loaded, err := s.load(ctx, wanted, validated)
	if err != nil {
		return err
	}
	if opener, ok := s.cfg.Provider.(ProviderOpener); ok {
		if err := opener.Open(ctx); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == schedClosed {
		return fmt.Errorf("%w: the scheduler was closed while it was starting", ErrSchedulerClosed)
	}
	s.contracts = loaded
	s.state = schedStarted
	return nil
}

func (s *Scheduler) load(ctx context.Context, wanted []ContractIdentity, validated map[ContractIdentity]bool) (map[ContractIdentity]*SchemaValidator, error) {
	loaded := map[ContractIdentity]*SchemaValidator{}
	var registry *registryClient
	var problems []string
	sort.Slice(wanted, func(i, j int) bool { return wanted[i].String() < wanted[j].String() })
	for _, id := range wanted {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !validated[id] {
			loaded[id] = NewAcceptAnyValidator() // the backend validates
			continue
		}
		var schema []byte
		if local, ok := s.cfg.Schemas[id.String()]; ok {
			schema = local
		} else if s.cfg.RegistryURL != "" {
			if registry == nil {
				registry = newRegistryClient(s.cfg.RegistryURL, s.tokenFunc())
			}
			body, err := registry.get(ctx, id)
			if err != nil {
				problems = append(problems, err.Error())
				continue
			}
			schema = body.Schema
		} else {
			problems = append(problems, fmt.Sprintf("contract %s needs a registry to validate against: set RegistryURL (or Schemas), or declare it Unvalidated()", id))
			continue
		}
		v, err := NewSchemaValidator(schema)
		if err != nil {
			problems = append(problems, fmt.Sprintf("contract %s has an invalid schema: %v", id, err))
			continue
		}
		loaded[id] = v
	}
	if len(problems) > 0 {
		return nil, &StartupError{Message: "scheduler startup failed:\n  - " + strings.Join(problems, "\n  - ")}
	}
	return loaded, nil
}

func (s *Scheduler) tokenFunc() TokenFunc {
	if s.cfg.RegistryTokenFunc != nil {
		return s.cfg.RegistryTokenFunc
	}
	if s.cfg.RegistryToken != "" {
		token := s.cfg.RegistryToken
		return func(context.Context) (string, error) { return token, nil }
	}
	return nil
}

// Close stops accepting calls, waits for the ones in flight (or for ctx), then closes the provider. Safe to call more than once, concurrently too.
func (s *Scheduler) Close(ctx context.Context) error {
	s.mu.Lock()
	first := s.closing == nil
	if first {
		s.state = schedClosed
		s.closing = make(chan struct{})
	}
	done := s.closing
	s.mu.Unlock()
	if first {
		go func() {
			s.startMu.Lock() // a Start in progress finishes first and then sees the scheduler is closed
			s.startMu.Unlock()
			s.inflight.Wait()
			s.closeError = s.cfg.Provider.Close(context.WithoutCancel(ctx))
			close(done)
		}()
	}
	select {
	case <-done:
		return s.closeError
	case <-ctx.Done():
		return ctx.Err()
	}
}

// begin admits one call, or says why not. The caller must call s.inflight.Done().
func (s *Scheduler) begin(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case schedNew:
		return ErrSchedulerNotStarted
	case schedClosed:
		return ErrSchedulerClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.inflight.Add(1)
	return nil
}

func (s *Scheduler) require(supported bool, capability string) error {
	if !supported {
		return &SchedulerCapabilityError{Provider: s.cfg.Provider.Capabilities().Provider, Capability: capability}
	}
	return nil
}

// ScheduleEvent publishes payload as an event no earlier than due. A past instant is accepted and dispatched as soon as possible.
func (s *Scheduler) ScheduleEvent(ctx context.Context, contract string, payload any, due time.Time, opts ...ScheduleOption) (ScheduleResult, error) {
	return s.create(ctx, KindEvent, contract, "", payload, due, opts)
}

// ScheduleCommand sends payload as a command to endpoint no earlier than due.
func (s *Scheduler) ScheduleCommand(ctx context.Context, contract, endpoint string, payload any, due time.Time, opts ...ScheduleOption) (ScheduleResult, error) {
	if !ValidEndpoint(endpoint) {
		return ScheduleResult{}, fmt.Errorf("'%s' is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit", endpoint)
	}
	return s.create(ctx, KindCommand, contract, endpoint, payload, due, opts)
}

func (s *Scheduler) create(ctx context.Context, kind ScheduleKind, contract, endpoint string, payload any, due time.Time, opts []ScheduleOption) (ScheduleResult, error) {
	if err := s.begin(ctx); err != nil {
		return ScheduleResult{}, err
	}
	defer s.inflight.Done()
	caps := s.cfg.Provider.Capabilities()
	if kind == KindEvent {
		if err := s.require(caps.Events, "scheduling events"); err != nil {
			return ScheduleResult{}, err
		}
	} else if err := s.require(caps.Commands, "scheduling commands"); err != nil {
		return ScheduleResult{}, err
	}
	var o scheduleSettings
	for _, f := range opts {
		f(&o)
	}
	at, err := requireInstant(due)
	if err != nil {
		return ScheduleResult{}, err
	}
	if o.key != "" {
		if err := s.require(caps.IdempotentCreate, "idempotent creation"); err != nil {
			return ScheduleResult{}, err
		}
	}
	if o.key != "" && (utf8.RuneCountInString(o.key) > 200 || hasControl(o.key)) {
		return ScheduleResult{}, errors.New("an idempotency key is 1-200 characters with no control characters")
	}
	if utf8.RuneCountInString(o.correlation) > 200 {
		return ScheduleResult{}, errors.New("the correlation id is at most 200 characters")
	}
	if utf8.RuneCountInString(o.causation) > 200 {
		return ScheduleResult{}, errors.New("the causation id is at most 200 characters")
	}
	s.mu.Lock()
	var declared ContractIdentity
	var ok bool
	if kind == KindEvent {
		declared, ok = s.events[contract]
	} else {
		declared, ok = s.commands[contract]
	}
	validator := s.contracts[declared]
	s.mu.Unlock()
	if !ok {
		return ScheduleResult{}, fmt.Errorf("%s is not declared for scheduling as a %s: declare it with the matching method first", contract, kind)
	}
	raw, err := marshalJSON(payload) // validate exactly the JSON that will be sent, before anything is accepted
	if err != nil {
		return ScheduleResult{}, fmt.Errorf("the payload is not JSON-serializable: %w", err)
	}
	problems, err := validator.ValidateJSON(raw)
	if err != nil {
		return ScheduleResult{}, fmt.Errorf("the payload is not JSON: %w", err)
	}
	if len(problems) > 0 {
		return ScheduleResult{}, &ContractValidationError{Contract: declared.String(), Errors: problems}
	}
	return s.cfg.Provider.Create(ctx, ScheduleRequest{
		Kind: kind, Contract: declared.Name, ContractVersion: declared.Version, DueAtUTC: at, Payload: raw, Endpoint: endpoint,
		IdempotencyKey: o.key, CorrelationID: o.correlation, CausationID: o.causation,
	})
}

func hasControl(s string) bool {
	for _, r := range s {
		if r < 32 || r == 127 {
			return true
		}
	}
	return false
}

// GetStatus returns the schedule, or (nil, nil) when it does not exist (or is not visible to the caller). It never contains the payload.
func (s *Scheduler) GetStatus(ctx context.Context, id string) (*ScheduleInfo, error) {
	if err := s.begin(ctx); err != nil {
		return nil, err
	}
	defer s.inflight.Done()
	sid, err := ParseScheduleID(id)
	if err != nil {
		return nil, err
	}
	return s.cfg.Provider.Get(ctx, sid)
}

// Cancel cancels a schedule that has not begun dispatching. It returns CancelTooLate otherwise; a race is never an error.
func (s *Scheduler) Cancel(ctx context.Context, id string) (CancelOutcome, error) {
	if err := s.begin(ctx); err != nil {
		return "", err
	}
	defer s.inflight.Done()
	sid, err := ParseScheduleID(id)
	if err != nil {
		return "", err
	}
	if err := s.require(s.cfg.Provider.Capabilities().Cancel, "cancel"); err != nil {
		return "", err
	}
	return s.cfg.Provider.Cancel(ctx, sid)
}

// Reschedule moves a schedule that has not begun dispatching to a new instant. The message content is unchanged.
func (s *Scheduler) Reschedule(ctx context.Context, id string, due time.Time) (RescheduleResult, error) {
	if err := s.begin(ctx); err != nil {
		return RescheduleResult{}, err
	}
	defer s.inflight.Done()
	sid, err := ParseScheduleID(id)
	if err != nil {
		return RescheduleResult{}, err
	}
	at, err := requireInstant(due)
	if err != nil {
		return RescheduleResult{}, err
	}
	if err := s.require(s.cfg.Provider.Capabilities().Reschedule, "reschedule"); err != nil {
		return RescheduleResult{}, err
	}
	return s.cfg.Provider.Reschedule(ctx, sid, at)
}

// ---- an in-memory provider for tests ------------------------------------------------------------------------------------------------------------------

// FakeScheduleProvider is an in-memory provider with the real outcomes and races, driven by hand: nothing is dispatched until a test calls BeginDispatch,
// CompleteDispatch or FailDispatch. Not durable (Capabilities().Durable is false).
type FakeScheduleProvider struct {
	mu      sync.Mutex
	caps    SchedulerCapabilities
	clock   func() time.Time
	records map[ScheduleID]*fakeRecord
	keys    map[string]ScheduleID
	// Requests are the creates that were accepted, in order.
	requests []ScheduleRequest
	closed   bool
	failNext error
}

type fakeRecord struct {
	info        ScheduleInfo
	fingerprint string
}

// NewFakeScheduleProvider returns a fake that supports everything. Use SetCapabilities to take things away.
func NewFakeScheduleProvider() *FakeScheduleProvider {
	return &FakeScheduleProvider{
		caps:  SchedulerCapabilities{Provider: "fake", Events: true, Commands: true, Cancel: true, Reschedule: true, IdempotentCreate: true},
		clock: time.Now, records: map[ScheduleID]*fakeRecord{}, keys: map[string]ScheduleID{},
	}
}

// SetCapabilities replaces what the fake reports (to test unsupported operations).
func (f *FakeScheduleProvider) SetCapabilities(c SchedulerCapabilities) {
	f.mu.Lock()
	f.caps = c
	f.mu.Unlock()
}

// SetClock replaces the time source used for CreatedAtUTC and DispatchedAtUTC.
func (f *FakeScheduleProvider) SetClock(clock func() time.Time) {
	f.mu.Lock()
	f.clock = clock
	f.mu.Unlock()
}

// FailNext makes the next call return err, once.
func (f *FakeScheduleProvider) FailNext(err error) { f.mu.Lock(); f.failNext = err; f.mu.Unlock() }

// Requests returns a copy of the accepted creates.
func (f *FakeScheduleProvider) Requests() []ScheduleRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]ScheduleRequest, len(f.requests))
	for i, r := range f.requests {
		out[i] = r
		out[i].Payload = append(json.RawMessage(nil), r.Payload...)
	}
	return out
}

// Closed reports whether Close was called.
func (f *FakeScheduleProvider) Closed() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.closed }

func (f *FakeScheduleProvider) Capabilities() SchedulerCapabilities {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.caps
}

// check must be called with f.mu held.
func (f *FakeScheduleProvider) check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.closed {
		return &SchedulerUnavailableError{Message: "the fake provider is closed"}
	}
	if f.failNext != nil {
		err := f.failNext
		f.failNext = nil
		return err
	}
	return nil
}

// stable re-marshals decoded JSON (map keys are sorted) so key order does not change a fingerprint.
func stableJSON(raw []byte) string {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return string(raw)
	}
	out, _ := json.Marshal(v)
	return string(out)
}

func (f *FakeScheduleProvider) Create(ctx context.Context, req ScheduleRequest) (ScheduleResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.check(ctx); err != nil {
		return ScheduleResult{}, err
	}
	sum := sha256.Sum256([]byte(strings.Join([]string{string(req.Kind), req.Contract, req.ContractVersion, req.Endpoint, FormatInstant(req.DueAtUTC), stableJSON(req.Payload)}, "\x00")))
	fingerprint := hex.EncodeToString(sum[:])
	if req.IdempotencyKey != "" {
		if id, ok := f.keys[req.IdempotencyKey]; ok {
			r := f.records[id]
			if r.fingerprint != fingerprint {
				return ScheduleResult{}, &ScheduleConflictError{IdempotencyKey: req.IdempotencyKey}
			}
			return ScheduleResult{ID: id, Outcome: CreateAlreadyExists, Status: r.info.Status, DueAtUTC: r.info.DueAtUTC, MessageID: r.info.MessageID}, nil
		}
	}
	// The key binds the ORIGINAL request: retrying the original create after a reschedule still finds the schedule (alreadyExists), as a lost response requires.
	id := NewScheduleID()
	r := &fakeRecord{fingerprint: fingerprint, info: ScheduleInfo{
		ID: id, Status: StatusScheduled, Kind: req.Kind, Contract: req.Contract, ContractVersion: req.ContractVersion, Endpoint: req.Endpoint,
		DueAtUTC: req.DueAtUTC, MessageID: uuid.NewString(), CreatedAtUTC: f.clock().UTC(),
	}}
	f.records[id] = r
	if req.IdempotencyKey != "" {
		f.keys[req.IdempotencyKey] = id
	}
	req.Payload = append(json.RawMessage(nil), req.Payload...)
	f.requests = append(f.requests, req)
	return ScheduleResult{ID: id, Outcome: CreateCreated, Status: r.info.Status, DueAtUTC: r.info.DueAtUTC, MessageID: r.info.MessageID}, nil
}

func (f *FakeScheduleProvider) Get(ctx context.Context, id ScheduleID) (*ScheduleInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	r, ok := f.records[id]
	if !ok {
		return nil, nil
	}
	info := r.info
	if info.DispatchedAtUTC != nil {
		t := *info.DispatchedAtUTC
		info.DispatchedAtUTC = &t
	}
	return &info, nil
}

func (f *FakeScheduleProvider) Cancel(ctx context.Context, id ScheduleID) (CancelOutcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.check(ctx); err != nil {
		return "", err
	}
	r, ok := f.records[id]
	switch {
	case !ok:
		return CancelNotFound, nil
	case r.info.Status == StatusCancelled:
		return CancelAlreadyCancelled, nil
	case r.info.Status != StatusScheduled:
		return CancelTooLate, nil
	}
	r.info.Status = StatusCancelled
	return CancelCancelled, nil
}

func (f *FakeScheduleProvider) Reschedule(ctx context.Context, id ScheduleID, due time.Time) (RescheduleResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.check(ctx); err != nil {
		return RescheduleResult{}, err
	}
	r, ok := f.records[id]
	switch {
	case !ok:
		return RescheduleResult{Outcome: RescheduleNotFound}, nil
	case r.info.Status == StatusCancelled:
		return RescheduleResult{Outcome: RescheduleCancelled}, nil
	case r.info.Status != StatusScheduled:
		return RescheduleResult{Outcome: RescheduleTooLate}, nil
	}
	r.info.DueAtUTC = due
	return RescheduleResult{Outcome: RescheduleRescheduled, DueAtUTC: due}, nil
}

func (f *FakeScheduleProvider) Close(context.Context) error {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	return nil
}

// BeginDispatch plays a backend worker claiming the schedule: from now on cancel and reschedule answer tooLate.
func (f *FakeScheduleProvider) BeginDispatch(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.records[ScheduleID(id)]
	if !ok {
		return fmt.Errorf("no schedule %s", id)
	}
	if r.info.Status != StatusScheduled {
		return fmt.Errorf("%s is %s, not scheduled", id, r.info.Status)
	}
	r.info.Status = StatusDispatching
	r.info.Attempts++
	return nil
}

// CompleteDispatch plays the broker confirming the publish.
func (f *FakeScheduleProvider) CompleteDispatch(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.records[ScheduleID(id)]
	if !ok {
		return fmt.Errorf("no schedule %s", id)
	}
	if r.info.Status != StatusDispatching {
		return fmt.Errorf("%s is %s, not dispatching", id, r.info.Status)
	}
	now := f.clock().UTC()
	r.info.Status, r.info.DispatchedAtUTC = StatusDispatched, &now
	return nil
}

// FailDispatch plays a failed attempt: the schedule returns to scheduled for a retry, or ends failed when final.
func (f *FakeScheduleProvider) FailDispatch(id, message string, final bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.records[ScheduleID(id)]
	if !ok {
		return fmt.Errorf("no schedule %s", id)
	}
	if r.info.Status != StatusDispatching {
		return fmt.Errorf("%s is %s, not dispatching", id, r.info.Status)
	}
	r.info.Status, r.info.LastError = StatusScheduled, message
	if final {
		r.info.Status = StatusFailed
	}
	return nil
}
