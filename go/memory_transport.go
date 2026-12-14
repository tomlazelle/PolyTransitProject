package polytransit

import (
	"context"
	"fmt"
	"sync"
)

// InMemoryTransport is an in-process transport: no broker, no dependencies. For unit tests and as a small reference for adapter
// authors. Events go to every consumer of the contract, commands to the endpoint's handler. It settles nothing (the disposition is
// only recorded), so it is a test double, not a messaging system.
type InMemoryTransport struct {
	app string

	mu        sync.Mutex
	started   bool
	endpoints []ConsumerEndpoint
	published []OutboundMessage
	outcomes  []Disposition

	onNotify    func(ctx context.Context, body []byte)
	onReconnect func(ctx context.Context)
}

// NewInMemoryTransport serves the named application; an empty name serves any.
func NewInMemoryTransport(applicationName string) *InMemoryTransport {
	return &InMemoryTransport{app: applicationName}
}

func (t *InMemoryTransport) Provider() string { return "memory" }
func (t *InMemoryTransport) Capabilities() Capabilities {
	return CapEvents | CapConsuming | CapCommands | CapUnroutableDetection | CapNotifications
}

// ApplicationName is the application this transport serves ("" for any).
func (t *InMemoryTransport) ApplicationName() string { return t.app }

func (t *InMemoryTransport) IsReady() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.started
}

func (t *InMemoryTransport) DeclarePublisher(ContractIdentity) {}

func (t *InMemoryTransport) Start(context.Context) error {
	t.mu.Lock()
	t.started = true
	t.mu.Unlock()
	return nil
}

func (t *InMemoryTransport) Stop(context.Context) error {
	t.mu.Lock()
	t.started = false
	t.mu.Unlock()
	return nil
}

func (t *InMemoryTransport) ConsumerName(contract ContractIdentity, command bool) string {
	name := t.app
	if name == "" {
		name = "app"
	}
	if command {
		return name + "." + contract.Name + ".cmd"
	}
	return name + "." + contract.Name
}

func (t *InMemoryTransport) Consume(endpoints []ConsumerEndpoint, _ ConsumeSettings) {
	t.mu.Lock()
	t.endpoints = append([]ConsumerEndpoint(nil), endpoints...)
	t.mu.Unlock()
}

// Published returns the messages accepted so far.
func (t *InMemoryTransport) Published() []OutboundMessage {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]OutboundMessage(nil), t.published...)
}

// Dispositions returns what the consumers decided for each delivery.
func (t *InMemoryTransport) Dispositions() []Disposition {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]Disposition(nil), t.outcomes...)
}

func (t *InMemoryTransport) Publish(ctx context.Context, msg OutboundMessage) error {
	t.mu.Lock()
	if !t.started {
		t.mu.Unlock()
		return fmt.Errorf("%w: the in-memory transport is not started", ErrTransportUnavailable)
	}
	command := msg.Endpoint != ""
	if command && t.app != "" && msg.Endpoint != t.app {
		t.mu.Unlock()
		return &EndpointNotFoundError{Endpoint: msg.Endpoint, Message: fmt.Sprintf("no endpoint '%s' on the in-memory transport", msg.Endpoint)}
	}
	t.published = append(t.published, msg) // recorded even when nobody receives it, so tests can inspect what was sent
	var targets []ConsumerEndpoint
	for _, e := range t.endpoints {
		if e.Contract == msg.Contract && e.Command == command {
			targets = append(targets, e)
		}
	}
	if len(targets) == 0 {
		t.mu.Unlock()
		if command {
			return &EndpointNotFoundError{Endpoint: msg.Endpoint, Message: fmt.Sprintf("endpoint '%s' has no handler for %s", msg.Endpoint, msg.Contract)}
		}
		return fmt.Errorf("%w: no consumer for %s", ErrUnroutable, msg.Contract)
	}
	t.mu.Unlock()
	inbound := InboundMessage{Body: msg.Body, Headers: msg.Headers, MessageID: msg.MessageID()}
	for _, e := range targets {
		r := e.Handler.Handle(ctx, inbound)
		t.mu.Lock()
		t.outcomes = append(t.outcomes, r.Disposition)
		t.mu.Unlock()
	}
	return nil
}

// ConsumeNotifications registers the listener (NotificationTransport).
func (t *InMemoryTransport) ConsumeNotifications(onNotification func(ctx context.Context, body []byte), onReconnect func(ctx context.Context)) {
	t.mu.Lock()
	t.onNotify, t.onReconnect = onNotification, onReconnect
	t.mu.Unlock()
}

// Notify delivers a notification body to the listener, as the broker would. It does nothing before Start or without a listener.
func (t *InMemoryTransport) Notify(ctx context.Context, body []byte) {
	t.mu.Lock()
	fn, started := t.onNotify, t.started
	t.mu.Unlock()
	if fn != nil && started {
		fn(ctx, body)
	}
}

// SimulateReconnect runs the listener's reconnect callback, as after a broker reconnect.
func (t *InMemoryTransport) SimulateReconnect(ctx context.Context) {
	t.mu.Lock()
	fn := t.onReconnect
	t.mu.Unlock()
	if fn != nil {
		fn(ctx)
	}
}
