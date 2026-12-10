package polytransit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Requests and responses (docs/request-response.md, ADR 003).

type pendingRequest struct {
	expected ContractIdentity
	result   chan requestResult
}

type requestResult struct {
	payload json.RawMessage
	err     error
}

const clockTolerance = 5 * time.Second // x-expires-at is on the caller's clock

// Request sends payload as a request to endpoint and returns the response payload (validated against the response contract).
//
// It fails with ErrRequestTimeout when nothing arrives within timeout (the handler may still have run), *RequestFailedError when
// the responder answered with an error, ErrInvalidResponse when the answer does not satisfy the response contract, and everything
// Send fails with. Cancelling ctx abandons the request; there is no recall, so it may still be processed.
func (m *Messaging) Request(ctx context.Context, contract, endpoint string, payload any, timeout time.Duration, opts ...PublishOption) (json.RawMessage, error) {
	if !ValidEndpoint(endpoint) {
		return nil, fmt.Errorf("%q is not a valid endpoint name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit", endpoint)
	}
	if timeout <= 0 || timeout > time.Hour {
		return nil, errors.New("timeout must be greater than 0 and at most 1 hour")
	}
	pair, ok := m.requests[contract]
	if !ok {
		return nil, fmt.Errorf("%s is not declared as a request. Call Requests(\"%s:<version>\", \"<response>:<version>\")", contract, contract)
	}
	s, err := m.current()
	if err != nil {
		return nil, fmt.Errorf("cannot request: %w", err)
	}
	m.pendingMu.Lock()
	replyQueue := m.replyQueue
	m.pendingMu.Unlock()
	if replyQueue == "" {
		return nil, fmt.Errorf("cannot request: %w", ErrNotReady)
	}

	id := pair[0]
	messageID := uuid.NewString()
	p := &pendingRequest{expected: pair[1], result: make(chan requestResult, 1)}
	m.pendingMu.Lock()
	m.pending[messageID] = p // registered before the send: a fast reply cannot beat it
	m.pendingMu.Unlock()
	defer func() {
		m.pendingMu.Lock()
		delete(m.pending, messageID)
		m.pendingMu.Unlock()
	}()

	deadline := time.Now().Add(timeout)
	pctx, span := m.tel.startPublish(ctx, id, CommandQueueName(endpoint, id.Name), true)
	defer span.End()
	_, err = m.publish(pctx, s, span, id, payload, endpoint, messageID, map[string]string{
		hMessageKind: "request", hReplyTo: replyQueue, hExpiresAt: deadline.UTC().Format("2006-01-02T15:04:05.000Z"),
	}, timeout, settingsFrom(opts))
	if err != nil {
		failSpan(span, fmt.Sprintf("%T", err))
		return nil, err
	}
	select {
	case r := <-p.result:
		return r.payload, r.err
	case <-time.After(time.Until(deadline)):
		return nil, fmt.Errorf("%w: no response for %s from endpoint '%s' within %s; the request may still be processed", ErrRequestTimeout, id, endpoint, timeout)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (m *Messaging) startReplyConsumer(s *session) error {
	m.pendingMu.Lock()
	if m.replyQueue == "" {
		m.replyQueue = replyQueueName(m.cfg.ApplicationName, strings.ReplaceAll(uuid.NewString(), "-", ""))
	}
	name := m.replyQueue
	m.pendingMu.Unlock()
	ch, err := s.conn.Channel()
	if err != nil {
		return err
	}
	if _, err = ch.QueueDeclare(name, false, true, true, false, nil); err != nil {
		return err
	}
	tag := m.cfg.ApplicationName + "-reply-" + uuid.NewString()
	deliveries, err := ch.Consume(name, tag, true, false, false, false, nil)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.consumers = append(s.consumers, consumerHandle{ch, tag})
	s.mu.Unlock()
	go func() {
		for d := range deliveries {
			m.onReply(d)
		}
	}()
	return nil
}

func (m *Messaging) onReply(d amqp.Delivery) {
	headers := normalizeHeaders(d.Headers)
	requestID := strings.ToLower(headers[hInReplyTo])
	m.pendingMu.Lock()
	p := m.pending[requestID]
	m.pendingMu.Unlock()
	if p == nil {
		m.log.Debug("dropped a response: not waiting for it (late, duplicate or unknown)", "request", requestID)
		return
	}
	payload, err := m.readReply(p.expected, headers, d.Body)
	select {
	case p.result <- requestResult{payload, err}:
	default: // a result is already there (duplicate reply)
	}
}

func (m *Messaging) failPending(err error) {
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	for id, p := range m.pending {
		select {
		case p.result <- requestResult{err: err}:
		default:
		}
		delete(m.pending, id)
	}
}

func (m *Messaging) readReply(expected ContractIdentity, headers map[string]string, body []byte) (json.RawMessage, error) {
	var env struct {
		MessageType string          `json:"messageType"`
		Payload     json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(body, &env); err != nil || len(env.Payload) == 0 || env.MessageType == "" {
		return nil, fmt.Errorf("%w: the reply is not a well-formed envelope", ErrInvalidResponse)
	}
	switch headers[hReplyStatus] {
	case "error":
		var f struct {
			Code    *string `json:"code"`
			Message *string `json:"message"`
		}
		if env.MessageType != errorResponseType || json.Unmarshal(env.Payload, &f) != nil {
			return nil, fmt.Errorf("%w: the error reply is not a %s", ErrInvalidResponse, errorResponseType)
		}
		if f.Code == nil || f.Message == nil || !validFailureCode(*f.Code) || utf8.RuneCountInString(*f.Message) > 1024 {
			return nil, fmt.Errorf("%w: the error reply has a malformed code or message", ErrInvalidResponse)
		}
		return nil, &RequestFailedError{Code: *f.Code, Reason: *f.Message}
	case "ok":
	default:
		return nil, fmt.Errorf("%w: the reply has no valid x-reply-status", ErrInvalidResponse)
	}
	if env.MessageType != expected.Name {
		return nil, fmt.Errorf("%w: expected a response of contract %s, got '%s'", ErrInvalidResponse, expected.Name, env.MessageType)
	}
	errs, err := m.store[expected].Validator.ValidateJSON(env.Payload)
	if err != nil || len(errs) > 0 {
		return nil, fmt.Errorf("%w: the response failed validation against %s (%d error(s))", ErrInvalidResponse, expected, len(errs))
	}
	return env.Payload, nil
}

func expired(expiresAt string) bool {
	t, err := time.Parse(time.RFC3339Nano, expiresAt)
	if err != nil {
		return false // a missing or malformed value never expires a request
	}
	return t.Add(clockTolerance).Before(time.Now())
}

// responder wraps a ResponseHandler as the command handler of the request contract.
func (m *Messaging) responder(resp ContractIdentity, handler ResponseHandler) Handler {
	return func(ctx context.Context, msg *Message) error {
		replyTo := msg.Headers[hReplyTo]
		if msg.Headers[hMessageKind] != "request" || !validReplyAddress(replyTo) {
			return fmt.Errorf("%w: a request handler received a message without a valid reply address (sent with Send instead of Request?)", ErrInvalidMessage)
		}
		if expired(msg.Headers[hExpiresAt]) {
			m.log.Warn("skipped request: its caller stopped waiting (or the clocks differ by more than the tolerance)", "message", msg.MessageID)
			return nil
		}
		correlation := msg.CorrelationID
		if correlation == "" {
			correlation = msg.MessageID
		}
		result, err := handler(ctx, msg)
		var rf *RequestFailure
		if errors.As(err, &rf) {
			return m.publishReply(ctx, replyTo, msg.MessageID, correlation, nil, map[string]string{"code": rf.Code, "message": rf.Reason})
		}
		if err != nil {
			return err
		}
		wire, err := marshalJSON(result)
		if err != nil {
			return fmt.Errorf("the response cannot be written as JSON: %w", err)
		}
		errs, err := m.store[resp].Validator.ValidateJSON(wire)
		if err != nil {
			return err
		}
		if len(errs) > 0 { // a handler that answers badly has failed: retried, then the caller is told
			return &ContractValidationError{Contract: resp.String(), Errors: errs}
		}
		return m.publishReply(ctx, replyTo, msg.MessageID, correlation, &resp, json.RawMessage(wire))
	}
}

// replyFailure tells the caller its request ended in the invalid / error queue. Best effort: the request is already settled.
func (m *Messaging) replyFailure(s *session, headers map[string]string, code string) {
	replyTo, requestID := headers[hReplyTo], headers[hMessageID]
	if !validReplyAddress(replyTo) || requestID == "" {
		return
	}
	text := "The request could not be processed."
	if code == "invalid-request" {
		text = "The request did not satisfy its contract."
	}
	correlation := headers[hCorrelationID]
	if correlation == "" {
		correlation = strings.ToLower(requestID)
	}
	if err := m.publishReplyOn(m.runCtx, s, replyTo, requestID, correlation, nil, map[string]string{"code": code, "message": text}); err != nil {
		m.log.Warn("could not send the failure response", "request", requestID, "code", code, "error", err.Error())
	}
}

func (m *Messaging) publishReply(ctx context.Context, replyTo, requestID, correlation string, response *ContractIdentity, payload any) error {
	s, err := m.current()
	if err != nil {
		return fmt.Errorf("cannot reply: %w", err)
	}
	return m.publishReplyOn(ctx, s, replyTo, requestID, correlation, response, payload)
}

func (m *Messaging) publishReplyOn(ctx context.Context, s *session, replyTo, requestID, correlation string, response *ContractIdentity, payload any) error {
	messageID := uuid.NewString()
	requestID = strings.ToLower(requestID)
	name, version, status := errorResponseType, "1.0", "error"
	if response != nil {
		name, version, status = response.Name, response.Version, "ok"
	}
	body, err := marshalJSON(map[string]any{"messageId": messageID, "messageType": name, "contractVersion": version, "timestamp": utcNow(),
		"correlationId": correlation, "causationId": requestID, "source": m.cfg.ApplicationName, "payload": payload})
	if err != nil {
		return err
	}
	headers := amqp.Table{hMessageID: messageID, hMessageType: name, hContractVersion: version, hProtocol: ProtocolVersion, hSource: m.cfg.ApplicationName,
		hCorrelationID: correlation, hCausationID: requestID, hMessageKind: "response", hInReplyTo: requestID, hReplyStatus: status}
	th := map[string]any{}
	m.tel.inject(ctx, th)
	for k, v := range th {
		headers[k] = v
	}
	returned, err := s.publish(ctx, "", replyTo, true, amqp.Publishing{ContentType: "application/json", ContentEncoding: "utf-8", MessageId: messageID,
		DeliveryMode: amqp.Transient, Headers: headers, Body: body}, m.cfg.ConfirmTimeout)
	if err != nil {
		return err
	}
	if returned { // the caller is gone; there is nobody to tell
		m.log.Info("dropped the response: its caller's reply queue no longer exists", "request", requestID)
	}
	return nil
}
