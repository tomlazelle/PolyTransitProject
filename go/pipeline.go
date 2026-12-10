package polytransit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.opentelemetry.io/otel/trace"
)

// Disposition says what the client must do with a delivery.
type Disposition string

const (
	DispositionAck     Disposition = "ack"
	DispositionInvalid Disposition = "invalid"
	DispositionRetry   Disposition = "retry"
	DispositionDiscard Disposition = "discard"
	DispositionFault   Disposition = "fault"
)

// InboundResult is the outcome of ConsumerPipeline.Handle.
type InboundResult struct {
	Disposition Disposition
	Reason      string
	Errors      []ValidationError
}

// Message is what a handler receives. Payload is the validated JSON payload.
type Message struct {
	Payload       json.RawMessage
	MessageID     string // canonical lower-case UUID
	Contract      ContractIdentity
	Timestamp     time.Time
	Source        string
	CorrelationID string            // empty when not set
	CausationID   string            // empty when not set
	Headers       map[string]string // the transport headers of the inbound message
}

// Decode unmarshals the payload into v.
func (m *Message) Decode(v any) error { return json.Unmarshal(m.Payload, v) }

// Handler processes one message. Return nil to acknowledge it, an error to fail the attempt (it is retried, then moved to the
// error queue), or an error wrapping ErrInvalidMessage to send it straight to the invalid queue. A panic counts as an error.
type Handler func(ctx context.Context, m *Message) error

func readRetryCount(headers map[string]string) int {
	n, err := strconv.Atoi(headers[hRetryCount])
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// ConsumerPipeline is protocol -> envelope -> contract identity -> payload validation -> handler (protocol section 6).
type ConsumerPipeline struct {
	Contract         *Contract
	Handler          Handler
	MaxAttempts      int
	DiscardOnFailure bool
	Queue            string // for diagnostics
	telemetry        telemetry
	log              *slog.Logger
}

// NewConsumerPipeline builds the pipeline for one contract. Tracing is off here; Messaging turns it on.
func NewConsumerPipeline(contract *Contract, handler Handler, maxAttempts int, discardOnFailure bool) *ConsumerPipeline {
	return &ConsumerPipeline{Contract: contract, Handler: handler, MaxAttempts: maxAttempts, DiscardOnFailure: discardOnFailure, log: slog.Default()}
}

// Handle runs one delivery through the pipeline and says what to do with it.
func (p *ConsumerPipeline) Handle(ctx context.Context, body []byte, headers map[string]string) InboundResult {
	ctx, span := p.telemetry.startProcess(ctx, headers)
	defer span.End()
	result := p.handle(ctx, body, headers, span)
	setOutcome(span, string(result.Disposition))
	return result
}

func (p *ConsumerPipeline) invalid(reason string, errs []ValidationError, messageID string) InboundResult {
	if messageID == "" {
		messageID = "unknown"
	}
	p.log.Warn("invalid message received", "contract", p.Contract.Identity.String(), "message", messageID, "reason", reason)
	if len(errs) == 0 {
		errs = []ValidationError{{"$", reason}}
	}
	return InboundResult{DispositionInvalid, reason, errs}
}

func (p *ConsumerPipeline) handle(ctx context.Context, body []byte, headers map[string]string, span trace.Span) InboundResult {
	read := readEnvelope(body, headers)
	if read.Envelope == nil {
		reason := read.Reason
		if reason == "" {
			reason = "invalid envelope"
		}
		return p.invalid(reason, read.Errors, "")
	}
	env := read.Envelope
	attempt := readRetryCount(headers) + 1
	describeProcess(span, env.Contract, p.Queue, env.MessageID, env.CorrelationID, env.CausationID, attempt)

	if env.Contract != p.Contract.Identity {
		return p.invalid(fmt.Sprintf("Unknown contract %s; this consumer handles %s.", env.Contract, p.Contract.Identity), nil, env.MessageID)
	}
	instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(env.Payload))
	if err != nil {
		return p.invalid("Payload is not valid JSON.", []ValidationError{{"$.payload", err.Error()}}, env.MessageID)
	}
	if errs := p.Contract.Validator.Validate(instance); len(errs) > 0 {
		return p.invalid(fmt.Sprintf("Payload failed validation against %s.", p.Contract.Identity), errs, env.MessageID)
	}

	msg := &Message{Payload: env.Payload, MessageID: env.MessageID, Contract: env.Contract, Timestamp: env.Timestamp, Source: env.Source,
		CorrelationID: env.CorrelationID, CausationID: env.CausationID, Headers: headers}
	hctx := withMessage(ctx, currentMessage{env.MessageID, env.CorrelationID, env.CausationID})
	hctx, hspan := p.telemetry.startHandler(hctx, env.Contract)
	defer hspan.End()

	herr := p.runHandler(hctx, msg)
	if herr == nil {
		return InboundResult{Disposition: DispositionAck}
	}
	failSpan(hspan, errorType(herr))
	if errors.Is(herr, ErrInvalidMessage) { // the message is unusable and always will be: no retries
		return p.invalid(herr.Error(), nil, env.MessageID)
	}
	disposition := DispositionRetry
	if p.DiscardOnFailure {
		disposition = DispositionDiscard
	} else if attempt >= p.MaxAttempts {
		disposition = DispositionFault
	}
	p.log.Error("consumer failed", "message", env.MessageID, "contract", env.Contract.String(), "attempt", attempt, "of", p.MaxAttempts,
		"disposition", string(disposition), "error", herr)
	return InboundResult{Disposition: disposition, Reason: fmt.Sprintf("Consumer failed on attempt %d (%s).", attempt, errorType(herr))}
}

func (p *ConsumerPipeline) runHandler(ctx context.Context, msg *Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()
	return p.Handler(ctx, msg)
}

func errorType(err error) string { return fmt.Sprintf("%T", err) }
