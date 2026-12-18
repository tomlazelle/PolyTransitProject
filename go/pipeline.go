package polytransit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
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
	// DispositionDefer: another worker holds the message, or the inbox is unavailable; wait and redeliver without counting an attempt.
	// (The in-memory transport only records it.)
	DispositionDefer Disposition = "defer"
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

	inboxConsumer, inboxID string
}

// InboxKey returns the (consumer, message id) the inbox uses for this delivery, for CompleteIn inside your own transaction. Both are
// empty when the inbox is off. The id is lower-cased: pass these values exactly, not the MessageID spelled as received.
func (m *Message) InboxKey() (consumer, messageID string) { return m.inboxConsumer, m.inboxID }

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
	// ConsumerKey is the inbox key of this consumer (its queue name); inbox is nil unless idempotency is on.
	ConsumerKey string
	inbox       *inboxGuard
	telemetry   telemetry
	log         *slog.Logger
	accepted    *acceptedHooks // nil: only Contract is accepted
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

	contract := p.Contract
	if env.Contract != contract.Identity {
		contract = nil
		if p.accepted != nil {
			contract = p.accepted.lookup(env.Contract)
			if contract == nil && p.accepted.configured(env.Contract) {
				// Expected but not loaded yet: not the sender's fault, so it is retried (and ends in the error queue, not lost).
				p.accepted.nudge(env.Contract)
				p.log.Warn("contract is configured but not loaded yet; the message will be retried", "contract", env.Contract.String(), "message", env.MessageID)
				reason := fmt.Sprintf("Contract %s is not loaded yet.", env.Contract)
				if p.DiscardOnFailure {
					return InboundResult{Disposition: DispositionDiscard, Reason: reason}
				}
				if attempt >= p.MaxAttempts {
					return InboundResult{Disposition: DispositionFault, Reason: reason}
				}
				return InboundResult{Disposition: DispositionRetry, Reason: reason}
			}
		}
		if contract == nil {
			return p.invalid(fmt.Sprintf("Unknown contract %s; this consumer handles %s.", env.Contract, p.Contract.Identity), nil, env.MessageID)
		}
	}
	instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(env.Payload))
	if err != nil {
		return p.invalid("Payload is not valid JSON.", []ValidationError{{"$.payload", err.Error()}}, env.MessageID)
	}
	if errs := contract.Validator.Validate(instance); len(errs) > 0 {
		return p.invalid(fmt.Sprintf("Payload failed validation against %s.", contract.Identity), errs, env.MessageID)
	}

	msg := &Message{Payload: env.Payload, MessageID: env.MessageID, Contract: env.Contract, Timestamp: env.Timestamp, Source: env.Source,
		CorrelationID: env.CorrelationID, CausationID: env.CausationID, Headers: headers}
	var token string
	key := strings.ToLower(env.MessageID) // one spelling per message id
	if p.inbox != nil {
		p.inbox.purgeInBackground(func(m string, err error) { p.log.Warn(m, "error", err) })
		p.inbox.register(p.ConsumerKey)
		claim, err := p.inbox.store.TryBegin(ctx, p.ConsumerKey, key, p.inbox.opts.Lease)
		if err != nil {
			// The inbox is down: never run the handler without its protection, and do not spend an attempt either, or an outage of
			// the database would fault every message that arrives during it.
			p.log.Error("the inbox is unavailable; the message is deferred without running the handler", "message", key, "consumer", p.ConsumerKey, "error", err)
			return InboundResult{Disposition: DispositionDefer, Reason: "The inbox is unavailable."}
		}
		switch claim.Result {
		case BeginDuplicate:
			p.log.Warn("message already processed by this consumer; acknowledged without running the handler", "message", key, "contract", env.Contract.String(), "consumer", p.ConsumerKey)
			return InboundResult{Disposition: DispositionAck}
		case BeginInProgress:
			// Look again later without spending an attempt: a crashed worker's lease can outlast the whole retry budget, and the
			// message must not reach the error queue for that.
			return InboundResult{Disposition: DispositionDefer, Reason: "Being processed by another worker."}
		}
		token = claim.Token
	}

	hctx := withMessage(ctx, currentMessage{env.MessageID, env.CorrelationID, env.CausationID})
	hctx, hspan := p.telemetry.startHandler(hctx, env.Contract)
	defer hspan.End()

	if p.inbox != nil {
		msg.inboxConsumer, msg.inboxID = p.ConsumerKey, key
	}
	herr := p.runHandler(hctx, msg)
	// The inbox bookkeeping after the handler must survive a shutdown that cancels ctx: the handler already ran, and losing the
	// "processed" mark would run it a second time.
	bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if herr == nil && token != "" {
		if err := p.inbox.store.Complete(bctx, p.ConsumerKey, key); err != nil {
			herr = fmt.Errorf("recording the message as processed failed: %w", err)
		}
	}
	if herr == nil {
		return InboundResult{Disposition: DispositionAck}
	}
	if token != "" {
		if err := p.inbox.store.Abandon(bctx, p.ConsumerKey, key, token); err != nil {
			p.log.Warn("could not release the inbox claim; it expires with the lease", "message", key, "error", err)
		}
	}
	return p.failed(env, attempt, herr, hspan)
}

// failed turns a failed attempt into the disposition: invalid, discard, fault or retry.
func (p *ConsumerPipeline) failed(env *envelope, attempt int, herr error, hspan trace.Span) InboundResult {
	if hspan != nil {
		failSpan(hspan, errorType(herr))
	}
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
