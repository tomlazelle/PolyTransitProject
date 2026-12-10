package polytransit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// maxWaitDelay is the longest retry delay: x-message-ttl is a signed 32-bit number of milliseconds.
const maxWaitDelay = 24 * 24 * time.Hour

// Config is the application's connection to the framework. ApplicationName and AMQPURL are required. RegistryURL is required
// unless every declaration is Unvalidated().
type Config struct {
	ApplicationName string
	RegistryURL     string
	AMQPURL         string

	// RegistryToken is a static bearer token; RegistryTokenFunc, when set, is asked before every request and wins.
	RegistryToken     string
	RegistryTokenFunc TokenFunc

	Prefetch           int               // consumer prefetch, 1-65535 (default 16)
	QueueType          string            // "classic" (default) or "quorum": the consumer, invalid and error queues (docs/topology.md)
	ContractQueueTypes map[string]string // per-contract override, keyed by the lower-case contract name

	MaxConsumerAttempts int          // total attempts before the error queue (default 5)
	DiscardOnFailure    bool         // NACK without requeue instead of retrying
	Retry               *RetryConfig // nil: the defaults

	StartupRetryTimeout time.Duration // retry unreachable dependencies for this long at start (default: fail fast)
	ShutdownTimeout     time.Duration // how long Stop waits for running handlers (default 30s)
	ConfirmTimeout      time.Duration // how long a publish waits for the broker's confirm before the outcome is unknown (default 30s)
	FailOnUnroutable    bool          // fail a publish that no queue received (off by default: no subscriber yet is normal)

	DisableTracing bool                 // no spans, no traceparent written, an incoming one ignored; correlation ids still work
	TracerProvider trace.TracerProvider // default: the global OpenTelemetry provider
	Logger         *slog.Logger         // default: slog.Default()
}

type consumerDecl struct {
	id      ContractIdentity
	handler Handler
	command bool
}

type declaredConsumer struct {
	decl  consumerDecl
	queue string
	pipe  *ConsumerPipeline
}

// Messaging is one application's connection to the framework.
type Messaging struct {
	cfg      Config
	log      *slog.Logger
	tel      telemetry
	schedule *RetrySchedule

	publishes  map[string]ContractIdentity
	sends      map[string]ContractIdentity
	consumers  []consumerDecl
	requests   map[string][2]ContractIdentity
	responders map[string]ContractIdentity

	store    map[ContractIdentity]*Contract
	declared []*declaredConsumer
	// strict holds every contract declared WITHOUT Unvalidated(): these are loaded from the registry and enforced.
	strict map[ContractIdentity]bool

	mu      sync.RWMutex
	sess    *session
	ready   bool
	started bool

	runCtx      context.Context
	runCancel   context.CancelFunc
	cancelStart context.CancelFunc
	stopping    chan struct{}
	superDone   chan struct{}
	track       *inflightTracker

	replyQueue string
	pendingMu  sync.Mutex
	pending    map[string]*pendingRequest
}

// New validates the configuration.
func New(cfg Config) (*Messaging, error) {
	if strings.TrimSpace(cfg.ApplicationName) == "" {
		return nil, errors.New("ApplicationName is required")
	}
	if cfg.AMQPURL == "" {
		return nil, errors.New("AMQPURL is required")
	}
	if cfg.Prefetch == 0 {
		cfg.Prefetch = 16
	}
	if !validPrefetch(cfg.Prefetch) {
		return nil, fmt.Errorf("prefetch must be an integer from 1 to 65535, not %d", cfg.Prefetch)
	}
	if cfg.QueueType == "" {
		cfg.QueueType = "classic"
	}
	if !validQueueType(cfg.QueueType) {
		return nil, fmt.Errorf("QueueType %q is not supported; use 'classic' or 'quorum'", cfg.QueueType)
	}
	for contract, t := range cfg.ContractQueueTypes {
		if !validQueueType(t) {
			return nil, fmt.Errorf("ContractQueueTypes[%q] %q is not supported; use 'classic' or 'quorum'", contract, t)
		}
		if contract != strings.ToLower(contract) {
			return nil, fmt.Errorf("ContractQueueTypes key %q must be the lower-case contract name", contract)
		}
	}
	if cfg.MaxConsumerAttempts == 0 {
		cfg.MaxConsumerAttempts = 5
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.ConfirmTimeout == 0 {
		cfg.ConfirmTimeout = 30 * time.Second
	}
	cfg.ContractQueueTypes = maps.Clone(cfg.ContractQueueTypes)
	retry := DefaultRetry()
	if cfg.Retry != nil {
		retry = *cfg.Retry
	}
	if retry.BackoffFactor == 0 {
		retry.BackoffFactor = 2
	}
	if retry.MaxDelay == 0 && retry.InitialDelay > 0 {
		retry.MaxDelay = 60 * time.Second
	}
	if retry.MaxDelay > maxWaitDelay || retry.InitialDelay > maxWaitDelay {
		return nil, fmt.Errorf("retry delays must not exceed %s (the broker's message TTL limit)", maxWaitDelay)
	}
	schedule, err := NewRetrySchedule(cfg.MaxConsumerAttempts, retry.InitialDelay.Seconds(), retry.MaxDelay.Seconds(), retry.BackoffFactor, !retry.NoJitter)
	if err != nil {
		return nil, err
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Messaging{
		cfg: cfg, log: logger, schedule: schedule,
		tel:       telemetry{enabled: !cfg.DisableTracing, provider: cfg.TracerProvider},
		publishes: map[string]ContractIdentity{}, sends: map[string]ContractIdentity{},
		requests: map[string][2]ContractIdentity{}, responders: map[string]ContractIdentity{},
		store: map[ContractIdentity]*Contract{}, strict: map[ContractIdentity]bool{}, pending: map[string]*pendingRequest{},
	}, nil
}

// -- declaration (before Start) ---------------------------------------------------------------------------------------------

// DeclOption changes how a contract is declared.
type DeclOption func(*declOptions)

type declOptions struct{ unvalidated bool }

// Unvalidated declares a contract used WITHOUT a registered schema: nothing is fetched from the registry and nothing is validated, on
// publish or on receipt (the payload must still be valid JSON). Use it for prototypes or when no contract has been registered yet.
// Without this option a contract must be registered first, and Start fails if it is not. A contract declared both ways in one
// application is validated.
func Unvalidated() DeclOption { return func(o *declOptions) { o.unvalidated = true } }

func applyDecl(opts []DeclOption) declOptions {
	var o declOptions
	for _, f := range opts {
		f(&o)
	}
	return o
}

// note records how a contract was declared. Call with m.mu held.
func (m *Messaging) note(opts []DeclOption, ids ...ContractIdentity) {
	if applyDecl(opts).unvalidated {
		return
	}
	for _, id := range ids {
		m.strict[id] = true
	}
}

// checkNotStarted must be called with m.mu held.
func (m *Messaging) checkNotStarted() error {
	if m.started {
		return errors.New("contracts must be declared before Start")
	}
	return nil
}

func (m *Messaging) consumes(name string) bool {
	for _, c := range m.consumers {
		if c.id.Name == name {
			return true
		}
	}
	return false
}

// Publishes declares an event contract ("name:version") this application publishes with Publish.
func (m *Messaging) Publishes(contract string, opts ...DeclOption) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, err := ParseContract(contract)
	if err != nil {
		return err
	}
	if err := m.checkNotStarted(); err != nil {
		return err
	}
	if existing, ok := m.publishes[id.Name]; ok && existing != id {
		return fmt.Errorf("%s is already registered for publishing as version %s", id.Name, existing.Version)
	}
	m.publishes[id.Name] = id
	m.note(opts, id)
	return nil
}

// Consumes declares an event contract this application consumes. A contract is an event consumer or a command handler in one
// application, not both.
func (m *Messaging) Consumes(contract string, handler Handler, opts ...DeclOption) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, err := ParseContract(contract)
	if err != nil {
		return err
	}
	if err := m.checkNotStarted(); err != nil {
		return err
	}
	if m.consumes(id.Name) {
		return fmt.Errorf("%s already has a consumer or command handler in this application", id.Name)
	}
	m.consumers = append(m.consumers, consumerDecl{id, handler, false})
	m.note(opts, id)
	return nil
}

// Sends declares a contract this application sends as a command to a named endpoint with Send (docs/commands.md).
func (m *Messaging) Sends(contract string, opts ...DeclOption) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, err := ParseContract(contract)
	if err != nil {
		return err
	}
	if err := m.checkNotStarted(); err != nil {
		return err
	}
	if existing, ok := m.sends[id.Name]; ok && existing != id {
		return fmt.Errorf("%s is already registered for sending as version %s", id.Name, existing.Version)
	}
	m.sends[id.Name] = id
	m.note(opts, id)
	return nil
}

// Handles handles commands addressed to this application. Workers sharing ApplicationName compete: each command is processed
// by one of them.
func (m *Messaging) Handles(contract string, handler Handler, opts ...DeclOption) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.handles(contract, handler, opts)
}

func (m *Messaging) handles(contract string, handler Handler, opts []DeclOption) error {
	id, err := ParseContract(contract)
	if err != nil {
		return err
	}
	if err := m.checkNotStarted(); err != nil {
		return err
	}
	if !ValidEndpoint(m.cfg.ApplicationName) {
		return fmt.Errorf("ApplicationName %q is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit", m.cfg.ApplicationName)
	}
	if m.consumes(id.Name) {
		return fmt.Errorf("%s already has a consumer or command handler in this application", id.Name)
	}
	m.consumers = append(m.consumers, consumerDecl{id, handler, true})
	m.note(opts, id)
	return nil
}

// Requests declares a request this application asks with Request, and the response contract it expects back.
func (m *Messaging) Requests(requestContract, responseContract string, opts ...DeclOption) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	req, err := ParseContract(requestContract)
	if err != nil {
		return err
	}
	resp, err := ParseContract(responseContract)
	if err != nil {
		return err
	}
	if err := m.checkNotStarted(); err != nil {
		return err
	}
	if !validReplyAddress(replyQueueName(m.cfg.ApplicationName, strings.Repeat("0", 32))) {
		return fmt.Errorf("ApplicationName %q cannot own a reply queue: it must be a valid endpoint name", m.cfg.ApplicationName)
	}
	if req.Name == resp.Name {
		return errors.New("a request and its response must be different contracts")
	}
	if existing, ok := m.requests[req.Name]; ok && existing != [2]ContractIdentity{req, resp} {
		return fmt.Errorf("%s is already registered as a request with different contracts", req.Name)
	}
	m.requests[req.Name] = [2]ContractIdentity{req, resp}
	m.note(opts, req, resp)
	return nil
}

// ResponseHandler answers a request: it returns the response payload (validated against the response contract before it is
// sent). Return a *RequestFailure (see NewRequestFailure) to reject on purpose.
type ResponseHandler func(ctx context.Context, m *Message) (any, error)

// Responds answers requestContract requests addressed to this application. Workers sharing ApplicationName compete.
func (m *Messaging) Responds(requestContract, responseContract string, handler ResponseHandler, opts ...DeclOption) error {
	req, err := ParseContract(requestContract)
	if err != nil {
		return err
	}
	resp, err := ParseContract(responseContract)
	if err != nil {
		return err
	}
	if req.Name == resp.Name {
		return errors.New("a request and its response must be different contracts")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.handles(requestContract, m.responder(resp, handler), opts); err != nil {
		return err
	}
	m.responders[req.Name] = resp
	m.note(opts, resp)
	return nil
}

func (m *Messaging) wanted() []ContractIdentity {
	set := map[ContractIdentity]bool{}
	for _, id := range m.publishes {
		set[id] = true
	}
	for _, id := range m.sends {
		set[id] = true
	}
	for _, c := range m.consumers {
		set[c.id] = true
	}
	for _, pair := range m.requests {
		set[pair[0]], set[pair[1]] = true, true
	}
	for _, id := range m.responders {
		set[id] = true
	}
	out := make([]ContractIdentity, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// IsReady reports whether Start completed and the broker connection is up.
func (m *Messaging) IsReady() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.ready && m.sess != nil && !m.sess.conn.IsClosed() && !m.sess.isBroken()
}

// -- lifecycle ---------------------------------------------------------------------------------------------------------------

// Start loads the declared contracts from the registry, connects, declares the topology and starts the consumers. With
// StartupRetryTimeout set, an unreachable registry or broker is retried with backoff; a missing contract or an invalid schema
// fails immediately.
func (m *Messaging) Start(ctx context.Context) error {
	m.mu.Lock()
	if m.started {
		m.mu.Unlock()
		return errors.New("already started")
	}
	m.started = true
	m.runCtx, m.runCancel = context.WithCancel(context.Background())
	m.stopping = make(chan struct{})
	m.superDone = nil
	m.track = newTracker()
	startCtx, cancelStart := context.WithCancel(ctx)
	m.cancelStart = cancelStart
	stopping := m.stopping
	m.mu.Unlock()
	defer cancelStart()

	abort := func(err error) error {
		m.closeTransport()
		m.mu.Lock()
		stopped := !m.started // Stop got there first and already cleaned up
		m.started = false
		m.mu.Unlock()
		if !stopped {
			m.runCancel()
		}
		return err
	}

	deadline := time.Now().Add(m.cfg.StartupRetryTimeout)
	delay := 500 * time.Millisecond
	for {
		err := m.startOnce(startCtx)
		if err == nil {
			break
		}
		var se *StartupError
		if !errors.As(err, &se) || !se.Transient || time.Now().After(deadline) || startCtx.Err() != nil {
			return abort(err)
		}
		wait := time.Duration(float64(min(delay, 10*time.Second)) * (0.5 + rand.Float64()))
		m.log.Warn("startup dependency unavailable; retrying", "error", err.Error(), "in", wait.String())
		m.closeTransport()
		select {
		case <-time.After(wait):
		case <-startCtx.Done():
			return abort(startCtx.Err())
		case <-stopping:
			return abort(errors.New("stopped while starting"))
		}
		delay *= 2
	}

	m.mu.Lock()
	if !m.started { // Stop ran while the last attempt was connecting
		m.mu.Unlock()
		m.closeTransport()
		return errors.New("stopped while starting")
	}
	m.superDone = make(chan struct{})
	m.mu.Unlock()
	go m.supervise()
	m.warnUnusedQueueOverrides()
	m.log.Info("messaging runtime ready", "contracts", len(m.store))
	return nil
}

func (m *Messaging) warnUnusedQueueOverrides() {
	used := map[string]bool{}
	for _, c := range m.consumers {
		used[c.id.Name] = true
	}
	for contract := range m.cfg.ContractQueueTypes {
		if !used[contract] {
			m.log.Warn("ContractQueueTypes has an entry for a contract this application does not consume; the default queue type applies to its queues", "contract", contract)
		}
	}
}

func (m *Messaging) startOnce(ctx context.Context) error {
	if err := m.loadContracts(ctx); err != nil {
		return err
	}
	m.buildConsumers()
	return m.connectAndServe(ctx)
}

func (m *Messaging) loadContracts(ctx context.Context) error {
	registry := newRegistryClient(m.cfg.RegistryURL, m.tokenFunc())
	var problems []string
	var transient bool
	for _, id := range m.wanted() {
		if _, ok := m.store[id]; ok {
			continue
		}
		if !m.strict[id] {
			// Explicitly declared Unvalidated(): no registry request and no schema. The pipeline still checks the protocol and the envelope.
			m.log.Warn("contract used without validation: it has no registered schema, so its messages are not checked", "contract", id.String())
			m.store[id] = &Contract{Identity: id, Validator: NewAcceptAnyValidator()}
			continue
		}
		if m.cfg.RegistryURL == "" {
			problems = append(problems, fmt.Sprintf("contract %s needs a registry to validate against: set RegistryURL, or declare it Unvalidated()", id))
			continue
		}
		body, err := registry.get(ctx, id)
		if err != nil {
			problems = append(problems, err.Error())
			var se *StartupError
			if errors.As(err, &se) && se.Transient {
				transient = true
			}
			continue
		}
		v, err := NewSchemaValidator(body.Schema)
		if err != nil {
			problems = append(problems, fmt.Sprintf("contract %s has an invalid schema: %v", id, err))
			continue
		}
		m.store[id] = &Contract{Identity: id, Hash: body.Hash, Validator: v}
	}
	if len(problems) > 0 {
		return &StartupError{Message: "messaging startup failed:\n  - " + strings.Join(problems, "\n  - "), Transient: transient}
	}
	return nil
}

func (m *Messaging) tokenFunc() TokenFunc {
	if m.cfg.RegistryTokenFunc != nil {
		return m.cfg.RegistryTokenFunc
	}
	if m.cfg.RegistryToken != "" {
		token := m.cfg.RegistryToken
		return func(context.Context) (string, error) { return token, nil }
	}
	return nil
}

func (m *Messaging) buildConsumers() {
	m.declared = m.declared[:0]
	for _, c := range m.consumers {
		queue := queueName(m.cfg.ApplicationName, c.id.Name)
		if c.command {
			queue = CommandQueueName(m.cfg.ApplicationName, c.id.Name)
		}
		pipe := NewConsumerPipeline(m.store[c.id], c.handler, m.cfg.MaxConsumerAttempts, m.cfg.DiscardOnFailure)
		pipe.Queue, pipe.telemetry, pipe.log = queue, m.tel, m.log
		m.declared = append(m.declared, &declaredConsumer{decl: c, queue: queue, pipe: pipe})
	}
}

// Stop stops taking deliveries, lets running handlers finish (bounded by ShutdownTimeout), then closes.
func (m *Messaging) Stop(ctx context.Context) error {
	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		return nil
	}
	m.ready = false
	m.started = false
	sess, superDone := m.sess, m.superDone
	m.cancelStart() // a Start still retrying gives up
	close(m.stopping)
	m.mu.Unlock()

	if superDone != nil {
		<-superDone
	}
	m.mu.RLock()
	sess = m.sess // the supervisor may have rebuilt the session since
	m.mu.RUnlock()
	if sess != nil {
		sess.cancelConsumers()
	}
	if !m.track.closeAndWait(m.cfg.ShutdownTimeout, ctx) {
		m.log.Warn("shutdown timeout: cancelling in-flight handlers")
	}
	m.runCancel() // handlers still running are cancelled; their messages stay unacknowledged and are redelivered
	m.closeTransport()
	m.log.Info("messaging runtime stopped")
	return nil
}

func (m *Messaging) closeTransport() {
	m.mu.Lock()
	sess := m.sess
	m.sess, m.ready = nil, false
	m.mu.Unlock()
	m.failPending(fmt.Errorf("%w: messaging stopped, or the broker connection was closed, while waiting for a response", ErrTransportUnavailable))
	if sess != nil {
		sess.close()
	}
}

func (m *Messaging) current() (*session, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.ready || m.sess == nil || m.sess.conn.IsClosed() || m.sess.isBroken() {
		return nil, fmt.Errorf("%w: messaging is not ready (not started, or the broker connection is down): %w", ErrNotReady, ErrTransportUnavailable)
	}
	return m.sess, nil
}
