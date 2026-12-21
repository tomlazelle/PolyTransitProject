package polytransit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	// AMQPURL builds the RabbitMQ transport; set it or Transport, not both.
	AMQPURL string
	// Transport is any other transport adapter (docs/transports.md). The RabbitMQ options below (Prefetch, QueueType,
	// ContractQueueTypes, ConfirmTimeout, FailOnUnroutable) belong to the RabbitMQ adapter and cannot be combined with it.
	Transport Transport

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
	// Inbox turns on consumer idempotency (docs/idempotency.md): a message id a consumer already processed is acknowledged without
	// running its handler. Off by default. InboxOptions tunes it.
	Inbox            InboxStore
	InboxOptions     InboxOptions
	FailOnUnroutable bool // fail a publish that no queue received (off by default: no subscriber yet is normal)
	// RefreshOnNotification refreshes a contract this application validates when the registry announces it (it needs a transport with
	// the Notifications capability and RegistryURL). The notification is only a hint: the registry's answer is checked against the hash it announced.
	RefreshOnNotification bool
	// ContractRefreshInterval reconciles every contract this application validates with the registry on this interval (0: off). It
	// loads a missing accepted version (see AcceptVersions) and logs a loaded version whose registry content changed. It needs RegistryURL.
	ContractRefreshInterval time.Duration

	DisableTracing bool                 // no spans, no traceparent written, an incoming one ignored; correlation ids still work
	TracerProvider trace.TracerProvider // default: the global OpenTelemetry provider
	Logger         *slog.Logger         // default: slog.Default()
}

type consumerDecl struct {
	id      ContractIdentity
	handler Handler
	command bool
	// accepted are other versions of the same contract the handler also takes (AcceptVersions).
	accepted []ContractIdentity
}

// Messaging is one application's connection to the framework.
type Messaging struct {
	cfg       Config
	transport Transport
	log       *slog.Logger
	tel       telemetry
	schedule  *RetrySchedule

	publishes  map[string]ContractIdentity
	sends      map[string]ContractIdentity
	consumers  []consumerDecl
	requests   map[string][2]ContractIdentity
	responders map[string]ContractIdentity

	contracts    *contractStore
	registry     *registryClient
	registryOnce sync.Once
	// strict holds every contract declared WITHOUT Unvalidated(): these are loaded from the registry and enforced.
	strict map[ContractIdentity]bool
	// acceptedSet holds the extra versions of AcceptVersions: refreshed like the declared ones, but a missing one never fails Start.
	acceptedSet map[ContractIdentity]bool
	nudgeMu     sync.Mutex
	nudged      map[ContractIdentity]time.Time

	inbox *inboxGuard

	mu          sync.RWMutex
	started     bool
	cancelStart context.CancelFunc
	stopping    chan struct{}

	notifyHandler ContractPublishedHandler
	notifyResync  func(ctx context.Context)
	deduper       *notificationDeduper

	pendingMu sync.Mutex
	pending   map[string]*pendingRequest
}

// New validates the configuration.
func New(cfg Config) (*Messaging, error) {
	if strings.TrimSpace(cfg.ApplicationName) == "" {
		return nil, errors.New("ApplicationName is required")
	}
	var transport Transport
	if cfg.Transport != nil {
		if cfg.AMQPURL != "" {
			return nil, errors.New("set AMQPURL or Transport, not both")
		}
		if cfg.Prefetch != 0 || cfg.QueueType != "" || len(cfg.ContractQueueTypes) > 0 || cfg.ConfirmTimeout != 0 || cfg.FailOnUnroutable {
			return nil, errors.New("Prefetch, QueueType, ContractQueueTypes, ConfirmTimeout and FailOnUnroutable configure the RabbitMQ adapter; set them on the transport you pass, not on Config")
		}
		if n, ok := cfg.Transport.(interface{ ApplicationName() string }); ok && n.ApplicationName() != "" && n.ApplicationName() != cfg.ApplicationName {
			return nil, fmt.Errorf("the transport serves application %q but Config.ApplicationName is %q", n.ApplicationName(), cfg.ApplicationName)
		}
		transport = cfg.Transport
	} else {
		if cfg.AMQPURL == "" {
			return nil, errors.New("a transport is required: set AMQPURL (RabbitMQ) or Transport")
		}
		// The RabbitMQ options (queue policy, confirms, unroutable detection) are the adapter's; it validates them (docs/topology.md).
		logger := cfg.Logger
		rt, err := NewRabbitMQTransport(RabbitMQConfig{
			ApplicationName: cfg.ApplicationName, URL: cfg.AMQPURL, Prefetch: cfg.Prefetch, QueueType: cfg.QueueType, ContractQueueTypes: cfg.ContractQueueTypes,
			ConfirmTimeout: cfg.ConfirmTimeout, ShutdownTimeout: cfg.ShutdownTimeout, FailOnUnroutable: cfg.FailOnUnroutable, Logger: logger,
		})
		if err != nil {
			return nil, err
		}
		transport = rt
	}
	if cfg.MaxConsumerAttempts == 0 {
		cfg.MaxConsumerAttempts = 5
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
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
	if cfg.ContractRefreshInterval < 0 {
		return nil, errors.New("ContractRefreshInterval cannot be negative")
	}
	if cfg.ContractRefreshInterval > 0 && cfg.RegistryURL == "" {
		return nil, errors.New("ContractRefreshInterval needs RegistryURL")
	}
	if cfg.RefreshOnNotification {
		if err := requireCapability(transport, CapNotifications, "Registry notifications are delivered over the broker."); err != nil {
			return nil, err
		}
		if cfg.RegistryURL == "" {
			return nil, errors.New("RefreshOnNotification needs RegistryURL")
		}
	}
	var inbox *inboxGuard
	if cfg.Inbox != nil {
		inbox = newInboxGuard(cfg.Inbox, cfg.InboxOptions, nil)
	}
	return &Messaging{
		inbox: inbox,
		cfg:   cfg, transport: transport, log: logger, schedule: schedule,
		tel:       telemetry{enabled: !cfg.DisableTracing, provider: cfg.TracerProvider, system: messagingSystem(transport.Provider())},
		publishes: map[string]ContractIdentity{}, sends: map[string]ContractIdentity{},
		requests: map[string][2]ContractIdentity{}, responders: map[string]ContractIdentity{},
		contracts: newContractStore(logger), strict: map[ContractIdentity]bool{}, acceptedSet: map[ContractIdentity]bool{}, nudged: map[ContractIdentity]time.Time{}, pending: map[string]*pendingRequest{}, deduper: newNotificationDeduper(1024),
	}, nil
}

// -- declaration (before Start) ---------------------------------------------------------------------------------------------

// DeclOption changes how a contract is declared.
type DeclOption func(*declOptions)

type declOptions struct {
	unvalidated bool
	accept      []string
}

// AcceptVersions (for Consumes) lists other versions of the same contract the handler also accepts, for a consumer that is rolled
// out before its senders move to a new version. Each accepted version is loaded from the registry when it is registered, so the
// consumer can start before it exists: a message of a configured version that is not loaded yet is retried (never dropped as
// invalid) while a refresh is started, and ends in the error queue if the version never arrives. It cannot be combined with Unvalidated().
func AcceptVersions(versions ...string) DeclOption {
	return func(o *declOptions) { o.accept = append(o.accept, versions...) }
}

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
	if err := requireCapability(m.transport, CapEvents, "Publishing events needs publish/subscribe delivery."); err != nil {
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
	if err := m.requireConsumer(CapEvents | CapConsuming); err != nil {
		return err
	}
	if m.consumes(id.Name) {
		return fmt.Errorf("%s already has a consumer or command handler in this application", id.Name)
	}
	o := applyDecl(opts)
	var accepted []ContractIdentity
	if len(o.accept) > 0 {
		if o.unvalidated {
			return errors.New("AcceptVersions cannot be combined with Unvalidated(): an unvalidated contract has no registry versions")
		}
		for _, v := range o.accept {
			a, err := ParseContract(id.Name + ":" + v)
			if err != nil {
				return err
			}
			if a == id {
				return fmt.Errorf("%s is already the consumed version; AcceptVersions lists the other versions", id)
			}
			accepted = append(accepted, a)
		}
		for _, a := range accepted {
			m.acceptedSet[a] = true
		}
	}
	m.consumers = append(m.consumers, consumerDecl{id, handler, false, accepted})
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
	if err := requireCapability(m.transport, CapCommands, "Commands need point-to-point delivery to a named endpoint."); err != nil {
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
	if err := m.requireConsumer(CapCommands | CapConsuming); err != nil {
		return err
	}
	if !ValidEndpoint(m.cfg.ApplicationName) {
		return fmt.Errorf("ApplicationName %q is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit", m.cfg.ApplicationName)
	}
	if m.consumes(id.Name) {
		return fmt.Errorf("%s already has a consumer or command handler in this application", id.Name)
	}
	m.consumers = append(m.consumers, consumerDecl{id, handler, true, nil})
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
	rt, err := m.requestTransport()
	if err != nil {
		return err
	}
	if err := rt.ValidateReplyOwner(m.cfg.ApplicationName); err != nil {
		return err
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
	if _, err := m.requestTransport(); err != nil {
		return err
	}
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
	return m.started && m.transport.IsReady()
}

// requireConsumer checks the capability flags and that the transport implements ConsumerTransport.
func (m *Messaging) requireConsumer(c Capabilities) error {
	for bit := Capabilities(1); bit != 0 && bit <= CapDelayedDelivery; bit <<= 1 {
		if c&bit != 0 {
			if err := requireCapability(m.transport, bit, "Consuming needs a consumer-capable transport."); err != nil {
				return err
			}
		}
	}
	if _, ok := m.transport.(ConsumerTransport); !ok {
		return &UnsupportedCapabilityError{Provider: m.transport.Provider(), Capability: CapConsuming, Detail: "The transport does not implement ConsumerTransport."}
	}
	return nil
}

// Transport is the transport in use (the RabbitMQ adapter when AMQPURL was given).
func (m *Messaging) Transport() Transport { return m.transport }

func (m *Messaging) requestTransport() (RequestTransport, error) {
	if err := requireCapability(m.transport, CapRequestReply, "Request/response needs a reply address on the broker."); err != nil {
		return nil, err
	}
	rt, ok := m.transport.(RequestTransport)
	if !ok {
		return nil, fmt.Errorf("the '%s' transport declares request/reply but does not implement RequestTransport", m.transport.Provider())
	}
	return rt, nil
}

// readyCheck returns an error unless started and the transport is up.
func (m *Messaging) readyCheck() error {
	m.mu.RLock()
	started := m.started
	m.mu.RUnlock()
	if !started || !m.transport.IsReady() {
		return fmt.Errorf("%w: messaging is not ready (not started, or the broker connection is down): %w", ErrNotReady, ErrTransportUnavailable)
	}
	return nil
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
	m.stopping = make(chan struct{})
	startCtx, cancelStart := context.WithCancel(ctx)
	m.cancelStart = cancelStart
	stopping := m.stopping
	m.mu.Unlock()
	defer cancelStart()

	abort := func(err error) error {
		m.failPending(fmt.Errorf("%w: messaging stopped, or the broker connection was closed, while waiting for a response", ErrTransportUnavailable))
		m.mu.Lock()
		m.started = false
		m.mu.Unlock()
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
		_ = m.transport.Stop(ctx)
		return errors.New("stopped while starting")
	}
	m.mu.Unlock()
	m.loadAccepted(ctx)
	m.startRefreshLoop(stopping)
	m.log.Info("messaging runtime ready", "contracts", m.contracts.count())
	return nil
}

func (m *Messaging) startOnce(ctx context.Context) error {
	if err := m.loadContracts(ctx); err != nil {
		return err
	}
	if err := m.configureTransport(); err != nil {
		return err
	}
	return m.transport.Start(ctx)
}

func (m *Messaging) loadContracts(ctx context.Context) error {
	registry := m.registryClient()
	var problems []string
	var transient bool
	for _, id := range m.wanted() {
		if m.contracts.get(id) != nil {
			continue
		}
		if !m.strict[id] {
			// Explicitly declared Unvalidated(): no registry request and no schema. The pipeline still checks the protocol and the envelope.
			m.log.Warn("contract used without validation: it has no registered schema, so its messages are not checked", "contract", id.String())
			m.contracts.add(&Contract{Identity: id, Validator: NewAcceptAnyValidator()})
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
		// The same decision a runtime refresh makes: nothing is loaded unless the contract passes every check.
		d := Decide(id, "", body, "")
		if d.Outcome != RefreshLoaded {
			problems = append(problems, d.Reason)
			continue
		}
		m.contracts.add(&Contract{Identity: id, Hash: body.Hash, Validator: d.Validator})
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

// pipelineHandler adapts a consumer pipeline to the transport's handler interface and tells a failed request's caller.
type pipelineHandler struct {
	pipe *ConsumerPipeline
	m    *Messaging
}

func (h pipelineHandler) Handle(ctx context.Context, msg InboundMessage) InboundResult {
	return h.pipe.Handle(ctx, msg.Body, msg.Headers)
}

func (h pipelineHandler) NotifyFailure(ctx context.Context, msg InboundMessage, result InboundResult) {
	if msg.Headers[hMessageKind] != "request" {
		return
	}
	code := "handler-failed"
	if result.Disposition == DispositionInvalid {
		code = "invalid-request"
	}
	h.m.replyFailure(ctx, msg.Headers, code)
}

// configureTransport builds the consumer pipelines and hands the transport everything it needs before Start.
func (m *Messaging) configureTransport() error {
	if err := m.configureNotifications(); err != nil {
		return err
	}
	for _, id := range m.publishes {
		m.transport.DeclarePublisher(id)
	}
	if len(m.consumers) > 0 {
		ct, ok := m.transport.(ConsumerTransport)
		if !ok {
			return &StartupError{Message: fmt.Sprintf("the '%s' transport cannot consume", m.transport.Provider())}
		}
		endpoints := make([]ConsumerEndpoint, 0, len(m.consumers))
		for _, c := range m.consumers {
			pipe := NewConsumerPipeline(m.contracts.get(c.id), c.handler, m.cfg.MaxConsumerAttempts, m.cfg.DiscardOnFailure)
			pipe.Queue, pipe.telemetry, pipe.log = ct.ConsumerName(c.id, c.command), m.tel, m.log
			pipe.ConsumerKey, pipe.inbox = pipe.Queue, m.inbox
			if len(c.accepted) > 0 {
				pipe.accepted = m.acceptedLookup(c.accepted)
			}
			endpoints = append(endpoints, ConsumerEndpoint{Contract: c.id, Command: c.command, Handler: pipelineHandler{pipe, m}})
		}
		ct.Consume(endpoints, ConsumeSettings{Retry: m.schedule, ShutdownTimeout: m.cfg.ShutdownTimeout})
	}
	if len(m.requests) > 0 {
		rt, err := m.requestTransport()
		if err != nil {
			return &StartupError{Message: err.Error()}
		}
		rt.ConfigureReplies(m.onReply, func(what string) {
			m.failPending(fmt.Errorf("%w: %s while waiting for a response", ErrTransportUnavailable, what))
		})
	}
	return nil
}

// Stop stops taking deliveries, lets running handlers finish (bounded by ShutdownTimeout), then closes.
func (m *Messaging) Stop(ctx context.Context) error {
	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		return nil
	}
	m.started = false
	m.cancelStart() // a Start still retrying gives up
	close(m.stopping)
	m.mu.Unlock()

	err := m.transport.Stop(ctx) // stops taking deliveries, lets running handlers finish (bounded by ShutdownTimeout), then closes
	m.failPending(fmt.Errorf("%w: messaging stopped, or the broker connection was closed, while waiting for a response", ErrTransportUnavailable))
	m.log.Info("messaging runtime stopped")
	return err
}
