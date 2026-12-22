package polytransit

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
)

type publishSettings struct{ correlationID, causationID string }

// PublishOption adjusts one Publish, Send or Request.
type PublishOption func(*publishSettings)

// WithCorrelationID sets the business correlation id. Inside a handler it defaults to the inbound message's.
func WithCorrelationID(id string) PublishOption {
	return func(s *publishSettings) { s.correlationID = id }
}

// WithCausationID sets the id of the message that caused this one. Inside a handler it defaults to the inbound message's id.
func WithCausationID(id string) PublishOption { return func(s *publishSettings) { s.causationID = id } }

func settingsFrom(opts []PublishOption) publishSettings {
	var s publishSettings
	for _, o := range opts {
		o(&s)
	}
	return s
}

// Publish validates payload locally against the contract, wraps it in the envelope and publishes it to the contract's exchange
// with a broker confirm. A nil error means the broker confirmed it; see errors.go for every other outcome. It returns the message id.
func (m *Messaging) Publish(ctx context.Context, contract string, payload any, opts ...PublishOption) (string, error) {
	id, ok := m.publishes[contract]
	if !ok {
		return "", fmt.Errorf("%s is not declared for publishing. Call Publishes(\"%s:<version>\")", contract, contract)
	}
	if err := m.readyCheck(); err != nil {
		return "", fmt.Errorf("cannot publish: %w", err)
	}
	ctx, span := m.tel.startPublish(ctx, id, destinationFor(m.transport, id.Name, ""), false)
	defer span.End()
	messageID, err := m.publish(ctx, span, id, payload, "", uuid.NewString(), nil, 0, settingsFrom(opts))
	if err != nil {
		failSpan(span, fmt.Sprintf("%T", err))
	}
	return messageID, err
}

// Send sends payload as a command to the logical endpoint (the receiving application's name): exactly one of its workers
// processes it. Validated locally like Publish; it fails with an error matching ErrEndpointNotFound when the endpoint does not
// exist (docs/commands.md).
func (m *Messaging) Send(ctx context.Context, contract, endpoint string, payload any, opts ...PublishOption) (string, error) {
	if !ValidEndpoint(endpoint) {
		return "", fmt.Errorf("%q is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit", endpoint)
	}
	id, ok := m.sends[contract]
	if !ok {
		return "", fmt.Errorf("%s is not declared for sending. Call Sends(\"%s:<version>\")", contract, contract)
	}
	if err := m.readyCheck(); err != nil {
		return "", fmt.Errorf("cannot send: %w", err)
	}
	ctx, span := m.tel.startPublish(ctx, id, destinationFor(m.transport, id.Name, endpoint), true)
	defer span.End()
	messageID, err := m.publish(ctx, span, id, payload, endpoint, uuid.NewString(), nil, 0, settingsFrom(opts))
	if err != nil {
		failSpan(span, fmt.Sprintf("%T", err))
	}
	return messageID, err
}

func (m *Messaging) publish(ctx context.Context, span trace.Span, id ContractIdentity, payload any, endpoint, messageID string,
	extraHeaders map[string]string, ttl time.Duration, st publishSettings) (string, error) {
	msg, err := m.buildMessage(ctx, span, id, payload, endpoint, messageID, extraHeaders, ttl, st)
	if err != nil {
		return "", err
	}
	if err := m.transport.Publish(ctx, msg); err != nil {
		return "", err
	}
	m.log.Info("published message", "message", messageID, "contract", id.String())
	return messageID, nil
}

// buildMessage validates payload and builds the wire message (canonical envelope and headers) exactly as Publish and Send send it. A nil span
// skips the span attributes.
func (m *Messaging) buildMessage(ctx context.Context, span trace.Span, id ContractIdentity, payload any, endpoint, messageID string,
	extraHeaders map[string]string, ttl time.Duration, st publishSettings) (OutboundMessage, error) {
	contract := m.contracts.get(id)
	body, err := marshalJSON(payload)
	if err != nil {
		return OutboundMessage{}, fmt.Errorf("the payload cannot be written as JSON: %w", err)
	}
	// Validate exactly the JSON that will be sent.
	errs, err := contract.Validator.ValidateJSON(body)
	if err != nil {
		return OutboundMessage{}, fmt.Errorf("the payload cannot be written as JSON: %w", err)
	}
	if len(errs) > 0 {
		m.log.Warn("contract validation failed; message not published", "contract", id.String(), "errors", len(errs))
		return OutboundMessage{}, &ContractValidationError{Contract: id.String(), Errors: errs}
	}

	var inbound *currentMessage
	if v, ok := ctx.Value(messageKey{}).(*currentMessage); ok {
		inbound = v
	}
	correlation, causation := resolveCorrelation(inbound, st.correlationID, st.causationID)
	if span != nil {
		describePublish(span, messageID, correlation, causation)
	}

	env := map[string]any{}
	env["messageId"], env["messageType"], env["contractVersion"] = messageID, id.Name, id.Version
	env["timestamp"], env["source"] = utcNow(), m.cfg.ApplicationName
	env["correlationId"], env["causationId"] = nilIfEmpty(correlation), nilIfEmpty(causation)
	env["payload"] = json.RawMessage(body)
	envBytes, err := marshalJSON(env)
	if err != nil {
		return OutboundMessage{}, err
	}

	headers := map[string]string{hMessageID: messageID, hMessageType: id.Name, hContractVersion: id.Version, hProtocol: ProtocolVersion, hSource: m.cfg.ApplicationName}
	if correlation != "" {
		headers[hCorrelationID] = correlation
	}
	if causation != "" {
		headers[hCausationID] = causation
	}
	if endpoint != "" {
		headers[hMessageKind], headers[hEndpoint] = "command", endpoint
	}
	for k, v := range extraHeaders {
		headers[k] = v
	}
	th := map[string]any{}
	m.tel.inject(ctx, th)
	for k, v := range th {
		headers[k] = fmt.Sprint(v)
	}
	return OutboundMessage{Contract: id, Body: envBytes, Headers: headers, Endpoint: endpoint, TTL: ttl}, nil
}

// LoadContracts fetches every declared contract from the registry (and builds the Unvalidated ones) without connecting to the broker, so a
// service that only writes to the transactional outbox (docs/outbox-go.md) can validate and prepare messages. Start does this itself. Declare
// every contract first (Publishes, Sends, ...); declarations made concurrently with LoadContracts are not supported. It returns a *StartupError
// when a contract cannot be loaded.
func (m *Messaging) LoadContracts(ctx context.Context) error { return m.loadContracts(ctx) }

// IsValidated reports whether the contract is declared for publishing (command false) or sending (command true) WITH registry validation.
func (m *Messaging) IsValidated(contract string, command bool) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	declared := m.publishes
	if command {
		declared = m.sends
	}
	id, ok := declared[contract]
	return ok && m.strict[id]
}

// PrepareEvent builds the event Publish would send, without sending it: validated, with its envelope, correlation and trace headers. For
// the outbox writer. LoadContracts (or Start) must have run; the broker is not needed.
func (m *Messaging) PrepareEvent(ctx context.Context, contract string, payload any, opts ...PublishOption) (OutboundMessage, error) {
	m.mu.RLock()
	id, ok := m.publishes[contract]
	m.mu.RUnlock()
	if !ok {
		return OutboundMessage{}, fmt.Errorf("%s is not declared for publishing. Call Publishes(\"%s:<version>\")", contract, contract)
	}
	if m.contracts.get(id) == nil {
		return OutboundMessage{}, fmt.Errorf("contract %s is not loaded yet: call LoadContracts (or Start) before preparing messages", id)
	}
	return m.buildMessage(ctx, nil, id, payload, "", uuid.NewString(), nil, 0, settingsFrom(opts))
}

// PrepareCommand is PrepareEvent for a command (declared with Sends) addressed to endpoint.
func (m *Messaging) PrepareCommand(ctx context.Context, contract, endpoint string, payload any, opts ...PublishOption) (OutboundMessage, error) {
	if !ValidEndpoint(endpoint) {
		return OutboundMessage{}, fmt.Errorf("%q is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit", endpoint)
	}
	m.mu.RLock()
	id, ok := m.sends[contract]
	m.mu.RUnlock()
	if !ok {
		return OutboundMessage{}, fmt.Errorf("%s is not declared for sending. Call Sends(\"%s:<version>\")", contract, contract)
	}
	if m.contracts.get(id) == nil {
		return OutboundMessage{}, fmt.Errorf("contract %s is not loaded yet: call LoadContracts (or Start) before preparing messages", id)
	}
	return m.buildMessage(ctx, nil, id, payload, endpoint, uuid.NewString(), nil, 0, settingsFrom(opts))
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
