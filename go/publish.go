package polytransit

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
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
	s, err := m.current()
	if err != nil {
		return "", fmt.Errorf("cannot publish: %w", err)
	}
	ctx, span := m.tel.startPublish(ctx, id, exchangeName(id.Name), false)
	defer span.End()
	messageID, err := m.publish(ctx, s, span, id, payload, "", uuid.NewString(), nil, 0, settingsFrom(opts))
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
	s, err := m.current()
	if err != nil {
		return "", fmt.Errorf("cannot send: %w", err)
	}
	ctx, span := m.tel.startPublish(ctx, id, CommandQueueName(endpoint, id.Name), true)
	defer span.End()
	messageID, err := m.publish(ctx, s, span, id, payload, endpoint, uuid.NewString(), nil, 0, settingsFrom(opts))
	if err != nil {
		failSpan(span, fmt.Sprintf("%T", err))
	}
	return messageID, err
}

func (m *Messaging) publish(ctx context.Context, s *session, span trace.Span, id ContractIdentity, payload any, endpoint, messageID string,
	extraHeaders map[string]string, ttl time.Duration, st publishSettings) (string, error) {
	contract := m.store[id]
	body, err := marshalJSON(payload)
	if err != nil {
		return "", fmt.Errorf("the payload cannot be written as JSON: %w", err)
	}
	// Validate exactly the JSON that will be sent.
	errs, err := contract.Validator.ValidateJSON(body)
	if err != nil {
		return "", fmt.Errorf("the payload cannot be written as JSON: %w", err)
	}
	if len(errs) > 0 {
		m.log.Warn("contract validation failed; message not published", "contract", id.String(), "errors", len(errs))
		return "", &ContractValidationError{Contract: id.String(), Errors: errs}
	}

	var inbound *currentMessage
	if v, ok := ctx.Value(messageKey{}).(*currentMessage); ok {
		inbound = v
	}
	correlation, causation := resolveCorrelation(inbound, st.correlationID, st.causationID)
	describePublish(span, messageID, correlation, causation)

	env := map[string]any{}
	env["messageId"], env["messageType"], env["contractVersion"] = messageID, id.Name, id.Version
	env["timestamp"], env["source"] = utcNow(), m.cfg.ApplicationName
	env["correlationId"], env["causationId"] = nilIfEmpty(correlation), nilIfEmpty(causation)
	env["payload"] = json.RawMessage(body)
	envBytes, err := marshalJSON(env)
	if err != nil {
		return "", err
	}

	headers := amqp.Table{hMessageID: messageID, hMessageType: id.Name, hContractVersion: id.Version, hProtocol: ProtocolVersion, hSource: m.cfg.ApplicationName}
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
		headers[k] = v
	}

	pub := amqp.Publishing{ContentType: "application/json", ContentEncoding: "utf-8", MessageId: messageID, DeliveryMode: amqp.Persistent, Headers: headers, Body: envBytes}
	if ttl > 0 {
		pub.Expiration = strconv.FormatInt(max(1, (ttl+time.Millisecond-1).Milliseconds()), 10) // rounded up: 0 would expire it at once
	}
	exchange, key, mandatory := exchangeName(id.Name), "", m.cfg.FailOnUnroutable
	if endpoint != "" { // a command goes to the default exchange, which routes by queue name; mandatory makes a missing queue come back
		exchange, key, mandatory = "", CommandQueueName(endpoint, id.Name), true
	}
	returned, err := s.publish(ctx, exchange, key, mandatory, pub, m.cfg.ConfirmTimeout)
	if err != nil {
		return "", fmt.Errorf("publishing %s: %w", id, err)
	}
	if returned {
		if endpoint != "" {
			return "", &EndpointNotFoundError{Endpoint: endpoint, Message: fmt.Sprintf("RabbitMQ returned the command for %s: endpoint '%s' does not exist (no worker of it has ever started), so it was not delivered", id, endpoint)}
		}
		return "", fmt.Errorf("%w: RabbitMQ accepted the message for %s but no queue is bound to its exchange (nobody is subscribed), so it was dropped", ErrUnroutable, id)
	}
	m.log.Info("published message", "message", messageID, "contract", id.String())
	return messageID, nil
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
