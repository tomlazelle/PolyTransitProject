package polytransit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

// session is one broker connection: a publisher channel with confirms and one channel per consumer. When the connection dies
// the supervisor builds a new session (topology and consumers restored) and the old one is dropped.
type session struct {
	conn    *amqp.Connection
	pub     *amqp.Channel
	returns chan amqp.Return

	mu        sync.Mutex
	returned  map[string]bool
	consumers []consumerHandle

	broken     chan struct{} // closed when any channel of this session dies while the connection may still be open
	brokenOnce sync.Once
	closing    bool
}

// markBroken records that this session can no longer do its job (a publisher or consumer channel closed, a consumer was
// cancelled by the broker). The supervisor tears the session down and builds a new one.
func (s *session) markBroken() {
	s.mu.Lock()
	closing := s.closing
	s.mu.Unlock()
	if !closing {
		s.brokenOnce.Do(func() { close(s.broken) })
	}
}

func (s *session) isBroken() bool {
	select {
	case <-s.broken:
		return true
	default:
		return false
	}
}

// watch ties a channel's lifetime to the session: if it closes (a channel exception, a deleted queue) the session is rebuilt.
func (s *session) watch(ch *amqp.Channel) {
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	go func() {
		<-closed
		s.markBroken()
	}()
}

type consumerHandle struct {
	ch  *amqp.Channel
	tag string
}

func (s *session) cancelConsumers() {
	s.mu.Lock()
	s.closing = true // cancelling is deliberate: the channels closing afterwards is not a failure
	hs := append([]consumerHandle(nil), s.consumers...)
	s.mu.Unlock()
	for _, h := range hs {
		_ = h.ch.Cancel(h.tag, false)
	}
}

func (s *session) close() {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	if s.conn != nil && !s.conn.IsClosed() {
		_ = s.conn.Close()
	}
}

// takeReturn reports whether the broker returned the (mandatory) message with this id. A basic.return always arrives before the
// basic.ack of the same message, so by the time a confirm is seen the return is already in the buffer.
func (s *session) takeReturn(messageID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		select {
		case r := <-s.returns:
			if len(s.returned) >= 4096 { // returns for publishes that gave up are never claimed: keep the map bounded
				s.returned = map[string]bool{}
			}
			s.returned[r.MessageId] = true
		default:
			if s.returned[messageID] {
				delete(s.returned, messageID)
				return true
			}
			return false
		}
	}
}

// publish sends with a broker confirm and says whether the broker returned it as unroutable (when mandatory). Errors wrap the
// sentinels of errors.go: ErrTransportUnavailable (not sent), ErrPublishRejected, ErrPublishOutcomeUnknown.
func (s *session) publish(ctx context.Context, exchange, key string, mandatory bool, p amqp.Publishing, confirmTimeout time.Duration) (bool, error) {
	if s.pub.IsClosed() || s.conn.IsClosed() {
		return false, fmt.Errorf("%w: the broker channel is closed (recovering); the message was not sent", ErrTransportUnavailable)
	}
	cctx, cancel := context.WithTimeout(ctx, confirmTimeout)
	defer cancel()
	defer s.forget(p.MessageId) // a publish that gives up must not leave its return behind
	dc, err := s.pub.PublishWithDeferredConfirmWithContext(cctx, exchange, key, mandatory, false, p)
	if err != nil {
		if errors.Is(err, amqp.ErrClosed) {
			return false, fmt.Errorf("%w: publish failed before sending: %v", ErrTransportUnavailable, err)
		}
		return false, fmt.Errorf("%w: the broker connection failed before the message was confirmed: %v", ErrPublishOutcomeUnknown, err)
	}
	acked, err := dc.WaitContext(cctx)
	if err != nil {
		if ctx.Err() != nil {
			return false, fmt.Errorf("%w: cancelled while waiting for the broker's confirm (%v); it may or may not have been accepted", ErrPublishOutcomeUnknown, ctx.Err())
		}
		return false, fmt.Errorf("%w: the broker did not confirm the message within %s; it may or may not have been accepted", ErrPublishOutcomeUnknown, confirmTimeout)
	}
	if !acked {
		if s.pub.IsClosed() || s.conn.IsClosed() {
			return false, fmt.Errorf("%w: the broker connection failed before the message was confirmed; it may or may not have been accepted", ErrPublishOutcomeUnknown)
		}
		return false, fmt.Errorf("%w (negative acknowledgement)", ErrPublishRejected)
	}
	return s.takeReturn(p.MessageId), nil
}

func (s *session) forget(messageID string) {
	if messageID == "" {
		return
	}
	s.mu.Lock()
	delete(s.returned, messageID)
	s.mu.Unlock()
}

// withChannel runs fn on a short-lived channel: a failed declaration closes its channel, and must not take the others with it.
func withChannel(conn *amqp.Connection, fn func(*amqp.Channel) error) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	return fn(ch)
}

func isPreconditionFailed(err error) bool {
	var ae *amqp.Error
	return errors.As(err, &ae) && ae.Code == amqp.PreconditionFailed
}

func (m *Messaging) declareQueue(conn *amqp.Connection, name, queueType string, args amqp.Table, waitQueue bool) error {
	if args == nil {
		if a := queueArguments(queueType); a != nil {
			args = amqp.Table(a)
		}
	}
	err := withChannel(conn, func(ch *amqp.Channel) error {
		_, err := ch.QueueDeclare(name, true, false, false, false, args)
		return err
	})
	if isPreconditionFailed(err) {
		return &TopologyConflictError{Queue: name, Requested: queueType, Detail: err.Error(), WaitQueue: waitQueue}
	}
	return err
}

func (m *Messaging) queueTypeFor(contract string) string {
	if t, ok := m.cfg.ContractQueueTypes[contract]; ok {
		return t
	}
	return m.cfg.QueueType
}

func (m *Messaging) declareConsumerTopology(conn *amqp.Connection, c *declaredConsumer) error {
	// A command handler consumes its own queue, bound to nothing: it never sees events of the same contract (docs/commands.md).
	queueType := m.queueTypeFor(c.decl.id.Name)
	for _, q := range []string{c.queue, invalidQueueName(c.queue), errorQueueName(c.queue)} {
		if err := m.declareQueue(conn, q, queueType, nil, false); err != nil {
			return err
		}
	}
	if !c.decl.command {
		exchange := exchangeName(c.decl.id.Name)
		err := withChannel(conn, func(ch *amqp.Channel) error {
			if err := ch.ExchangeDeclare(exchange, "fanout", true, false, false, false, nil); err != nil {
				return err
			}
			return ch.QueueBind(c.queue, "", exchange, false, nil)
		})
		if err != nil {
			return err
		}
	}
	for _, delay := range m.schedule.Tiers() { // one uniform-TTL wait queue per delay; expiry dead-letters back to the consumer queue
		args := amqp.Table{"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
			"x-message-ttl": int32(delay), "x-dead-letter-exchange": "", "x-dead-letter-routing-key": c.queue}
		if err := m.declareQueue(conn, retryQueueName(c.queue, delay), "quorum", args, true); err != nil {
			return err
		}
	}
	return nil
}

func brokerDown(err error) *StartupError {
	return &StartupError{Message: "RabbitMQ unavailable: " + err.Error(), Cause: err, Transient: true}
}

// connectAndServe builds a complete session: connection, publisher channel, topology, consumers, reply queue.
func (m *Messaging) connectAndServe(ctx context.Context) error {
	conn, err := amqp.DialConfig(m.cfg.AMQPURL, amqp.Config{
		Heartbeat: 10 * time.Second, Locale: "en_US", Dial: amqp.DefaultDial(15 * time.Second),
		Properties: amqp.Table{"connection_name": m.cfg.ApplicationName},
	})
	if err != nil {
		return brokerDown(err)
	}
	s := &session{conn: conn, returned: map[string]bool{}, broken: make(chan struct{})}
	fail := func(err error) error {
		s.close()
		var tc *TopologyConflictError
		var se *StartupError
		if errors.As(err, &tc) || errors.As(err, &se) {
			return err
		}
		return brokerDown(err)
	}
	if s.pub, err = conn.Channel(); err != nil {
		return fail(err)
	}
	if err = s.pub.Confirm(false); err != nil {
		return fail(err)
	}
	s.watch(s.pub)
	s.returns = s.pub.NotifyReturn(make(chan amqp.Return, 1024))
	for _, id := range m.publishes {
		name := exchangeName(id.Name)
		if err = withChannel(conn, func(ch *amqp.Channel) error {
			return ch.ExchangeDeclare(name, "fanout", true, false, false, false, nil)
		}); err != nil {
			return fail(err)
		}
	}
	// Declare every queue first, then start consuming: a conflicting queue fails startup before any handler can run.
	for _, c := range m.declared {
		if err = m.declareConsumerTopology(conn, c); err != nil {
			return fail(err)
		}
	}
	for _, c := range m.declared {
		if err = m.startConsumer(s, c); err != nil {
			return fail(err)
		}
	}
	if len(m.requests) > 0 {
		if err = m.startReplyConsumer(s); err != nil {
			return fail(err)
		}
	}
	m.mu.Lock()
	m.sess, m.ready = s, true
	m.mu.Unlock()
	return nil
}

func (m *Messaging) startConsumer(s *session, c *declaredConsumer) error {
	ch, err := s.conn.Channel()
	if err != nil {
		return err
	}
	if err = ch.Qos(m.cfg.Prefetch, 0, false); err != nil {
		return err
	}
	s.watch(ch)
	tag := m.cfg.ApplicationName + "-" + uuid.NewString()
	deliveries, err := ch.Consume(c.queue, tag, false, false, false, false, nil)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.consumers = append(s.consumers, consumerHandle{ch, tag})
	s.mu.Unlock()
	go func() {
		defer s.markBroken() // the deliveries channel closes when the consumer is cancelled or the channel dies
		for d := range deliveries {
			if !m.track.enter() { // shutting down: give it back
				_ = d.Nack(false, true)
				continue
			}
			go func(d amqp.Delivery) {
				defer m.track.leave()
				m.process(s, c, d)
			}(d)
		}
	}()
	return nil
}

// supervise waits for the connection to die and rebuilds the session until Stop (protocol section 7: reconnect automatically
// and restore topology and consumers; while down, publishes fail immediately).
func (m *Messaging) supervise() {
	defer close(m.superDone)
	for {
		m.mu.RLock()
		s := m.sess
		m.mu.RUnlock()
		if s == nil {
			return
		}
		closed := s.conn.NotifyClose(make(chan *amqp.Error, 1))
		select {
		case <-m.stopping:
			return
		case err := <-closed:
			m.sessionLost("broker connection lost", fmt.Sprint(err))
		case <-s.broken:
			m.sessionLost("a broker channel closed (queue deleted or consumer cancelled?)", "")
			s.close() // the connection is still open: drop it, the rebuilt session starts clean
		}
		delay := time.Second
		for {
			select {
			case <-m.stopping:
				return
			case <-time.After(time.Duration(float64(delay) * (0.5 + rand.Float64()))):
			}
			if err := m.connectAndServe(m.runCtx); err != nil {
				m.log.Warn("reconnect failed", "error", err.Error())
				delay = min(delay*2, 30*time.Second)
				continue
			}
			m.log.Info("broker connection restored")
			break
		}
	}
}

func (m *Messaging) sessionLost(what, detail string) {
	m.mu.Lock()
	m.ready = false
	m.mu.Unlock()
	m.failPending(fmt.Errorf("%w: %s while waiting for a response", ErrTransportUnavailable, what))
	m.log.Warn(what+"; reconnecting", "error", detail)
}

// -- consuming ---------------------------------------------------------------------------------------------------------------

func normalizeHeaders(t amqp.Table) map[string]string {
	out := make(map[string]string, len(t))
	for k, v := range t {
		switch x := v.(type) {
		case nil:
		case string:
			out[k] = x
		case []byte:
			out[k] = string(x)
		default:
			out[k] = fmt.Sprint(x)
		}
	}
	return out
}

func utcNow() string { return time.Now().UTC().Format("2006-01-02T15:04:05.000Z") }

func (m *Messaging) process(s *session, c *declaredConsumer, d amqp.Delivery) {
	headers := normalizeHeaders(d.Headers)
	result := c.pipe.Handle(m.runCtx, d.Body, headers)
	failureCode, err := m.settle(s, c, d, headers, result)
	if err != nil { // never lose a message: give it back to the broker
		m.log.Error("could not settle message; requeueing", "queue", c.queue, "error", err.Error())
		select { // avoid a hot redelivery loop when the retry/error queue is broken
		case <-time.After(time.Second):
		case <-m.runCtx.Done():
		}
		_ = d.Nack(false, true)
		return
	}
	if failureCode != "" && headers[hMessageKind] == "request" {
		m.replyFailure(s, headers, failureCode)
	}
}

// settle applies the disposition (protocol section 6.1). The copy is confirmed before the original is acknowledged. The returned
// failure code is set when a request reached its final failure: the caller is told after the settle.
func (m *Messaging) settle(s *session, c *declaredConsumer, d amqp.Delivery, headers map[string]string, r InboundResult) (string, error) {
	switch r.Disposition {
	case DispositionAck:
		return "", d.Ack(false)
	case DispositionInvalid:
		reason := r.Reason
		if reason == "" {
			reason = "invalid message"
		}
		errs, _ := json.Marshal(r.Errors)
		if err := m.republish(s, invalidQueueName(c.queue), d, map[string]string{
			hInvalidReason: reason, hInvalidErrors: string(errs), hInvalidStamp: utcNow(), hInvalidConsumer: m.cfg.ApplicationName,
		}, c.queue); err != nil {
			return "", err
		}
		return "invalid-request", d.Ack(false)
	case DispositionRetry:
		failed := readRetryCount(headers) + 1
		delay := m.schedule.DelayMs(failed, rand.Float64())
		target := c.queue
		if delay > 0 {
			target = retryQueueName(c.queue, delay)
		}
		reason := r.Reason
		if reason == "" {
			reason = "consumer failed"
		}
		if err := m.republish(s, target, d, map[string]string{
			hRetryCount: fmt.Sprint(failed), hRetryReason: reason, hRetryTimestamp: utcNow(),
		}, c.queue); err != nil {
			return "", err
		}
		return "", d.Ack(false)
	case DispositionFault:
		reason := r.Reason
		if reason == "" {
			reason = "consumer failed"
		}
		if err := m.republish(s, errorQueueName(c.queue), d, map[string]string{
			hErrorReason: reason, hErrorTimestamp: utcNow(), hErrorConsumer: m.cfg.ApplicationName,
		}, c.queue); err != nil {
			return "", err
		}
		return "handler-failed", d.Ack(false)
	case DispositionDiscard:
		return "handler-failed", d.Reject(false)
	}
	return "", fmt.Errorf("unknown disposition %q", r.Disposition)
}

// republish publishes a confirmed, mandatory copy via the default exchange: a missing target queue fails (the original is
// requeued), never drops. The broker's own x-death bookkeeping is dropped; x-retry-* replaces it.
func (m *Messaging) republish(s *session, queue string, d amqp.Delivery, extra map[string]string, originalQueue string) error {
	headers := amqp.Table{}
	for k, v := range d.Headers {
		if k != "x-death" && !strings.HasPrefix(k, "x-first-death-") {
			headers[k] = v
		}
	}
	headers[hOriginalQueue] = originalQueue
	for k, v := range extra {
		headers[k] = v
	}
	returned, err := s.publish(m.runCtx, "", queue, true, amqp.Publishing{
		ContentType: d.ContentType, ContentEncoding: d.ContentEncoding, MessageId: d.MessageId,
		DeliveryMode: amqp.Persistent, Headers: headers, Body: d.Body,
	}, m.cfg.ConfirmTimeout)
	if err != nil {
		return err
	}
	if returned {
		return fmt.Errorf("queue '%s' does not exist (message returned)", queue)
	}
	return nil
}

// inflightTracker counts running handlers so Stop can wait for them without the WaitGroup rule about Add during Wait.
type inflightTracker struct {
	mu     sync.Mutex
	n      int
	closed bool
	idle   chan struct{}
}

func newTracker() *inflightTracker { return &inflightTracker{idle: make(chan struct{})} }

func (t *inflightTracker) enter() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	t.n++
	return true
}

func (t *inflightTracker) leave() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.n--
	if t.closed && t.n == 0 {
		close(t.idle)
	}
}

// closeAndWait refuses new work and waits until the running work is done or the timeout passes. It reports whether it finished.
func (t *inflightTracker) closeAndWait(timeout time.Duration, ctx context.Context) bool {
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		if t.n == 0 {
			close(t.idle)
		}
	}
	t.mu.Unlock()
	select {
	case <-t.idle:
		return true
	case <-time.After(timeout):
		return false
	case <-ctx.Done():
		return false
	}
}
