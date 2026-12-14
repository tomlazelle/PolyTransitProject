package polytransit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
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

// RabbitMQConfig configures the RabbitMQ transport.
type RabbitMQConfig struct {
	ApplicationName string
	URL             string

	Prefetch           int               // consumer prefetch, 1-65535 (default 16)
	QueueType          string            // "classic" (default) or "quorum": the consumer, invalid and error queues (docs/topology.md)
	ContractQueueTypes map[string]string // per-contract override, keyed by the lower-case contract name

	ConfirmTimeout   time.Duration // how long a publish waits for the broker's confirm before the outcome is unknown (default 30s)
	ShutdownTimeout  time.Duration // how long Stop waits for running handlers (default 30s; Messaging passes its own through ConsumeSettings)
	FailOnUnroutable bool          // fail a publish that no queue received (off by default: no subscriber yet is normal)

	Logger *slog.Logger // default: slog.Default()
}

type rabbitEndpoint struct {
	ep    ConsumerEndpoint
	queue string
}

// RabbitMQTransport is the RabbitMQ adapter: the amqp091 connection, topology, publisher confirms, consumers, settlement, reply
// queues and recovery.
type RabbitMQTransport struct {
	cfg  RabbitMQConfig
	log  *slog.Logger
	caps Capabilities

	publishes map[string]ContractIdentity
	endpoints []rabbitEndpoint
	settings  ConsumeSettings

	onNotify    func(ctx context.Context, body []byte)
	onReconnect func(ctx context.Context)
	onReply     func(InboundMessage)
	onLost      func(reason string)

	mu        sync.RWMutex
	sess      *session
	ready     bool
	started   bool
	runCtx    context.Context
	runCancel context.CancelFunc
	stopping  chan struct{}
	superDone chan struct{}
	track     *inflightTracker

	shutdown   time.Duration // effective shutdown timeout (from ConsumeSettings when set)
	replyMu    sync.Mutex
	replyQueue string
}

// NewRabbitMQTransport validates the configuration (docs/topology.md).
func NewRabbitMQTransport(cfg RabbitMQConfig) (*RabbitMQTransport, error) {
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
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}
	if cfg.ConfirmTimeout == 0 {
		cfg.ConfirmTimeout = 30 * time.Second
	}
	cfg.ContractQueueTypes = maps.Clone(cfg.ContractQueueTypes)
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	caps := CapEvents | CapConsuming | CapCommands | CapRequestReply | CapEventRouteProvisioning | CapCreatesResources | CapNotifications
	if cfg.FailOnUnroutable {
		caps |= CapUnroutableDetection
	}
	return &RabbitMQTransport{cfg: cfg, log: logger, caps: caps, publishes: map[string]ContractIdentity{}}, nil
}

func (t *RabbitMQTransport) Provider() string           { return "rabbitmq" }
func (t *RabbitMQTransport) Capabilities() Capabilities { return t.caps }

// ApplicationName is the application this transport serves.
func (t *RabbitMQTransport) ApplicationName() string { return t.cfg.ApplicationName }

func (t *RabbitMQTransport) IsReady() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.ready && t.sess != nil && !t.sess.conn.IsClosed() && !t.sess.isBroken()
}

func (t *RabbitMQTransport) DeclarePublisher(contract ContractIdentity) {
	t.mu.Lock()
	t.publishes[contract.Name] = contract
	t.mu.Unlock()
}

// EnsureEventRoute declares the event's exchange now (idempotent) and keeps it declared across reconnects.
func (t *RabbitMQTransport) EnsureEventRoute(_ context.Context, contract ContractIdentity) error {
	s, err := t.current()
	if err != nil {
		return err
	}
	if err := withChannel(s.conn, func(ch *amqp.Channel) error {
		return ch.ExchangeDeclare(exchangeName(contract.Name), "fanout", true, false, false, false, nil)
	}); err != nil {
		var ae *amqp.Error
		if errors.As(err, &ae) && ae.Server { // the broker refused it (a different exchange type, no permission): a configuration problem, not an outage
			return fmt.Errorf("%w: the broker refused to declare the exchange for %s: %v", ErrPublishRejected, contract, err)
		}
		return fmt.Errorf("%w: cannot declare the exchange for %s: %v", ErrTransportUnavailable, contract, err)
	}
	t.DeclarePublisher(contract)
	return nil
}

func (t *RabbitMQTransport) ConsumerName(contract ContractIdentity, command bool) string {
	if command {
		return CommandQueueName(t.cfg.ApplicationName, contract.Name)
	}
	return queueName(t.cfg.ApplicationName, contract.Name)
}

func (t *RabbitMQTransport) Consume(endpoints []ConsumerEndpoint, settings ConsumeSettings) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.endpoints = t.endpoints[:0]
	for _, e := range endpoints {
		t.endpoints = append(t.endpoints, rabbitEndpoint{ep: e, queue: t.ConsumerName(e.Contract, e.Command)})
	}
	t.settings = settings
	if settings.ShutdownTimeout > 0 { // Messaging's shutdown timeout applies to the consumers it hands over
		t.shutdown = settings.ShutdownTimeout
	}
}

// -- lifecycle ---------------------------------------------------------------------------------------------------------------

func (t *RabbitMQTransport) Start(ctx context.Context) error {
	t.mu.Lock()
	if t.started {
		t.mu.Unlock()
		return errors.New("already started")
	}
	t.started = true
	t.runCtx, t.runCancel = context.WithCancel(context.Background())
	t.stopping = make(chan struct{})
	t.superDone = nil
	t.track = newTracker()
	t.mu.Unlock()

	if err := t.connectAndServe(ctx); err != nil {
		t.mu.Lock()
		stopped := !t.started // Stop got there first and already cleaned up
		t.started = false
		t.mu.Unlock()
		if !stopped {
			t.runCancel()
		}
		return err
	}
	t.mu.Lock()
	if !t.started { // Stop ran while this attempt was connecting
		t.mu.Unlock()
		t.closeSession()
		return errors.New("stopped while starting")
	}
	t.superDone = make(chan struct{})
	t.mu.Unlock()
	go t.supervise()
	t.warnUnusedQueueOverrides()
	return nil
}

func (t *RabbitMQTransport) warnUnusedQueueOverrides() {
	used := map[string]bool{}
	t.mu.RLock()
	for _, e := range t.endpoints {
		used[e.ep.Contract.Name] = true
	}
	t.mu.RUnlock()
	for contract := range t.cfg.ContractQueueTypes {
		if !used[contract] {
			t.log.Warn("ContractQueueTypes has an entry for a contract this application does not consume; the default queue type applies to its queues", "contract", contract)
		}
	}
}

func (t *RabbitMQTransport) Stop(ctx context.Context) error {
	t.mu.Lock()
	if !t.started {
		t.mu.Unlock()
		return nil
	}
	t.ready = false
	t.started = false
	superDone := t.superDone
	shutdown := t.cfg.ShutdownTimeout
	if t.shutdown > 0 {
		shutdown = t.shutdown
	}
	close(t.stopping)
	t.mu.Unlock()

	if superDone != nil {
		<-superDone
	}
	t.mu.RLock()
	sess := t.sess // the supervisor may have rebuilt the session since
	t.mu.RUnlock()
	if sess != nil {
		sess.cancelConsumers()
	}
	if !t.track.closeAndWait(shutdown, ctx) {
		t.log.Warn("shutdown timeout: cancelling in-flight handlers")
	}
	t.runCancel() // handlers still running are cancelled; their messages stay unacknowledged and are redelivered
	t.closeSession()
	return nil
}

func (t *RabbitMQTransport) closeSession() {
	t.mu.Lock()
	sess := t.sess
	t.sess, t.ready = nil, false
	t.mu.Unlock()
	if sess != nil {
		sess.close()
	}
}

func (t *RabbitMQTransport) current() (*session, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if !t.ready || t.sess == nil || t.sess.conn.IsClosed() || t.sess.isBroken() {
		return nil, fmt.Errorf("%w: messaging is not ready (not started, or the broker connection is down): %w", ErrNotReady, ErrTransportUnavailable)
	}
	return t.sess, nil
}

// -- topology ----------------------------------------------------------------------------------------------------------------

func (t *RabbitMQTransport) declareQueue(conn *amqp.Connection, name, queueType string, args amqp.Table, waitQueue bool) error {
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

func (t *RabbitMQTransport) queueTypeFor(contract string) string {
	if qt, ok := t.cfg.ContractQueueTypes[contract]; ok {
		return qt
	}
	return t.cfg.QueueType
}

func (t *RabbitMQTransport) declareConsumerTopology(conn *amqp.Connection, c rabbitEndpoint) error {
	// A command handler consumes its own queue, bound to nothing: it never sees events of the same contract (docs/commands.md).
	queueType := t.queueTypeFor(c.ep.Contract.Name)
	for _, q := range []string{c.queue, invalidQueueName(c.queue), errorQueueName(c.queue)} {
		if err := t.declareQueue(conn, q, queueType, nil, false); err != nil {
			return err
		}
	}
	if !c.ep.Command {
		exchange := exchangeName(c.ep.Contract.Name)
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
	for _, delay := range t.settings.Retry.Tiers() { // one uniform-TTL wait queue per delay; expiry dead-letters back to the consumer queue
		args := amqp.Table{"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
			"x-message-ttl": int32(delay), "x-dead-letter-exchange": "", "x-dead-letter-routing-key": c.queue}
		if err := t.declareQueue(conn, retryQueueName(c.queue, delay), "quorum", args, true); err != nil {
			return err
		}
	}
	return nil
}

func brokerDown(err error) *StartupError {
	return &StartupError{Message: "RabbitMQ unavailable: " + err.Error(), Cause: err, Transient: true}
}

// connectAndServe builds a complete session: connection, publisher channel, topology, consumers, reply queue.
func (t *RabbitMQTransport) connectAndServe(ctx context.Context) error {
	conn, err := amqp.DialConfig(t.cfg.URL, amqp.Config{
		Heartbeat: 10 * time.Second, Locale: "en_US", Dial: amqp.DefaultDial(15 * time.Second),
		Properties: amqp.Table{"connection_name": t.cfg.ApplicationName},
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
	t.mu.RLock()
	publishes := make([]ContractIdentity, 0, len(t.publishes))
	for _, id := range t.publishes {
		publishes = append(publishes, id)
	}
	endpoints := append([]rabbitEndpoint(nil), t.endpoints...)
	t.mu.RUnlock()
	for _, id := range publishes {
		name := exchangeName(id.Name)
		if err = withChannel(conn, func(ch *amqp.Channel) error {
			return ch.ExchangeDeclare(name, "fanout", true, false, false, false, nil)
		}); err != nil {
			return fail(err)
		}
	}
	// Declare every queue first, then start consuming: a conflicting queue fails startup before any handler can run.
	for _, c := range endpoints {
		if err = t.declareConsumerTopology(conn, c); err != nil {
			return fail(err)
		}
	}
	for _, c := range endpoints {
		if err = t.startConsumer(s, c); err != nil {
			return fail(err)
		}
	}
	if t.onReply != nil {
		if err = t.startReplyConsumer(s); err != nil {
			return fail(err)
		}
	}
	if t.onNotify != nil {
		if err = t.startNotificationConsumer(s); err != nil {
			return fail(err)
		}
	}
	t.mu.Lock()
	t.sess, t.ready = s, true
	t.mu.Unlock()
	return nil
}

func (t *RabbitMQTransport) startConsumer(s *session, c rabbitEndpoint) error {
	ch, err := s.conn.Channel()
	if err != nil {
		return err
	}
	if err = ch.Qos(t.cfg.Prefetch, 0, false); err != nil {
		return err
	}
	s.watch(ch)
	tag := t.cfg.ApplicationName + "-" + uuid.NewString()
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
			if !t.track.enter() { // shutting down: give it back
				_ = d.Nack(false, true)
				continue
			}
			go func(d amqp.Delivery) {
				defer t.track.leave()
				t.process(s, c, d)
			}(d)
		}
	}()
	return nil
}

// supervise waits for the connection to die and rebuilds the session until Stop (protocol section 7: reconnect automatically
// and restore topology and consumers; while down, publishes fail immediately).
func (t *RabbitMQTransport) supervise() {
	defer close(t.superDone)
	for {
		t.mu.RLock()
		s := t.sess
		t.mu.RUnlock()
		if s == nil {
			return
		}
		closed := s.conn.NotifyClose(make(chan *amqp.Error, 1))
		select {
		case <-t.stopping:
			return
		case err := <-closed:
			t.sessionLost("broker connection lost", fmt.Sprint(err))
		case <-s.broken:
			t.sessionLost("a broker channel closed (queue deleted or consumer cancelled?)", "")
			s.close() // the connection is still open: drop it, the rebuilt session starts clean
		}
		delay := time.Second
		for {
			select {
			case <-t.stopping:
				return
			case <-time.After(time.Duration(float64(delay) * (0.5 + rand.Float64()))):
			}
			if err := t.connectAndServe(t.runCtx); err != nil {
				t.log.Warn("reconnect failed", "error", err.Error())
				delay = min(delay*2, 30*time.Second)
				continue
			}
			t.log.Info("broker connection restored")
			t.fireReconnect()
			break
		}
	}
}

func (t *RabbitMQTransport) sessionLost(what, detail string) {
	t.mu.Lock()
	t.ready = false
	t.mu.Unlock()
	if t.onLost != nil {
		t.onLost(what)
	}
	t.log.Warn(what+"; reconnecting", "error", detail)
}

// -- consuming ---------------------------------------------------------------------------------------------------------------

func normalizeHeaders(tbl amqp.Table) map[string]string {
	out := make(map[string]string, len(tbl))
	for k, v := range tbl {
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

func (t *RabbitMQTransport) process(s *session, c rabbitEndpoint, d amqp.Delivery) {
	headers := normalizeHeaders(d.Headers)
	inbound := InboundMessage{Body: d.Body, Headers: headers, MessageID: d.MessageId}
	result := c.ep.Handler.Handle(t.runCtx, inbound)
	failed, err := t.settle(s, c, d, headers, result)
	if err != nil { // never lose a message: give it back to the broker
		t.log.Error("could not settle message; requeueing", "queue", c.queue, "error", err.Error())
		select { // avoid a hot redelivery loop when the retry/error queue is broken
		case <-time.After(time.Second):
		case <-t.runCtx.Done():
		}
		_ = d.Nack(false, true)
		return
	}
	if failed {
		if n, ok := c.ep.Handler.(FailureNotifier); ok {
			n.NotifyFailure(t.runCtx, inbound, result)
		}
	}
}

// settle applies the disposition (protocol section 6.1). The copy is confirmed before the original is acknowledged. It reports
// whether the message reached its final failure (invalid, fault or discard).
func (t *RabbitMQTransport) settle(s *session, c rabbitEndpoint, d amqp.Delivery, headers map[string]string, r InboundResult) (bool, error) {
	switch r.Disposition {
	case DispositionAck:
		return false, d.Ack(false)
	case DispositionInvalid:
		reason := r.Reason
		if reason == "" {
			reason = "invalid message"
		}
		errs, _ := json.Marshal(r.Errors)
		if err := t.republish(s, invalidQueueName(c.queue), d, map[string]string{
			hInvalidReason: reason, hInvalidErrors: string(errs), hInvalidStamp: utcNow(), hInvalidConsumer: t.cfg.ApplicationName,
		}, c.queue); err != nil {
			return false, err
		}
		return true, d.Ack(false)
	case DispositionRetry:
		failed := readRetryCount(headers) + 1
		delay := t.settings.Retry.DelayMs(failed, rand.Float64())
		target := c.queue
		if delay > 0 {
			target = retryQueueName(c.queue, delay)
		}
		reason := r.Reason
		if reason == "" {
			reason = "consumer failed"
		}
		if err := t.republish(s, target, d, map[string]string{
			hRetryCount: fmt.Sprint(failed), hRetryReason: reason, hRetryTimestamp: utcNow(),
		}, c.queue); err != nil {
			return false, err
		}
		return false, d.Ack(false)
	case DispositionFault:
		reason := r.Reason
		if reason == "" {
			reason = "consumer failed"
		}
		if err := t.republish(s, errorQueueName(c.queue), d, map[string]string{
			hErrorReason: reason, hErrorTimestamp: utcNow(), hErrorConsumer: t.cfg.ApplicationName,
		}, c.queue); err != nil {
			return false, err
		}
		return true, d.Ack(false)
	case DispositionDefer:
		// Look again later without spending an attempt: same x-retry-count, parked in a wait queue.
		delay := t.settings.Retry.DelayMs(max(1, readRetryCount(headers)), 0)
		if tiers := t.settings.Retry.Tiers(); len(tiers) > 0 && !slices.Contains(tiers, delay) {
			delay = tiers[len(tiers)-1] // a declared wait queue, never a missing one
		}
		parked := delay > 0 && slices.Contains(t.settings.Retry.Tiers(), delay)
		target := c.queue
		if parked {
			target = retryQueueName(c.queue, delay)
		} else { // no wait queue to use: pause here instead
			select {
			case <-time.After(time.Second):
			case <-t.runCtx.Done():
			}
		}
		reason := r.Reason
		if reason == "" {
			reason = "deferred"
		}
		if err := t.republish(s, target, d, map[string]string{hRetryReason: reason}, c.queue); err != nil {
			return false, err
		}
		return false, d.Ack(false)
	case DispositionDiscard:
		return true, d.Reject(false)
	}
	return false, fmt.Errorf("unknown disposition %q", r.Disposition)
}

// republish publishes a confirmed, mandatory copy via the default exchange: a missing target queue fails (the original is
// requeued), never drops. The broker's own x-death bookkeeping is dropped; x-retry-* replaces it.
func (t *RabbitMQTransport) republish(s *session, queue string, d amqp.Delivery, extra map[string]string, originalQueue string) error {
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
	returned, err := s.publish(t.runCtx, "", queue, true, amqp.Publishing{
		ContentType: d.ContentType, ContentEncoding: d.ContentEncoding, MessageId: d.MessageId,
		DeliveryMode: amqp.Persistent, Headers: headers, Body: d.Body,
	}, t.cfg.ConfirmTimeout)
	if err != nil {
		return err
	}
	if returned {
		return fmt.Errorf("queue '%s' does not exist (message returned)", queue)
	}
	return nil
}

// -- publishing --------------------------------------------------------------------------------------------------------------

func toTable(h map[string]string) amqp.Table {
	tbl := make(amqp.Table, len(h))
	for k, v := range h {
		tbl[k] = v
	}
	return tbl
}

func (t *RabbitMQTransport) Publish(ctx context.Context, msg OutboundMessage) error {
	s, err := t.current()
	if err != nil {
		return err
	}
	id := msg.Contract
	pub := amqp.Publishing{ContentType: "application/json", ContentEncoding: "utf-8", MessageId: msg.MessageID(), DeliveryMode: amqp.Persistent,
		Headers: toTable(msg.Headers), Body: msg.Body}
	if msg.Transient {
		pub.DeliveryMode = amqp.Transient
	}
	if msg.TTL > 0 {
		pub.Expiration = strconv.FormatInt(max(1, (msg.TTL+time.Millisecond-1).Milliseconds()), 10) // rounded up: 0 would expire it at once
	}
	exchange, key, mandatory := exchangeName(id.Name), "", t.cfg.FailOnUnroutable
	if msg.Endpoint != "" { // a command goes to the default exchange, which routes by queue name; mandatory makes a missing queue come back
		exchange, key, mandatory = "", CommandQueueName(msg.Endpoint, id.Name), true
	}
	returned, err := s.publish(ctx, exchange, key, mandatory, pub, t.cfg.ConfirmTimeout)
	if err != nil {
		return fmt.Errorf("publishing %s: %w", id, err)
	}
	if returned {
		if msg.Endpoint != "" {
			return &EndpointNotFoundError{Endpoint: msg.Endpoint, Message: fmt.Sprintf("RabbitMQ returned the command for %s: endpoint '%s' does not exist (no worker of it has ever started), so it was not delivered", id, msg.Endpoint)}
		}
		return fmt.Errorf("%w: RabbitMQ accepted the message for %s but no queue is bound to its exchange (nobody is subscribed), so it was dropped", ErrUnroutable, id)
	}
	return nil
}

// -- request / response ------------------------------------------------------------------------------------------------------

func (t *RabbitMQTransport) ValidateReplyOwner(applicationName string) error {
	if !validReplyAddress(replyQueueName(applicationName, strings.Repeat("0", 32))) {
		return fmt.Errorf("ApplicationName %q cannot own a reply queue: it must be a valid endpoint name", applicationName)
	}
	return nil
}

func (t *RabbitMQTransport) IsValidReplyAddress(address string) bool {
	return validReplyAddress(address)
}

func (t *RabbitMQTransport) ReplyAddress() string {
	t.replyMu.Lock()
	defer t.replyMu.Unlock()
	return t.replyQueue
}

func (t *RabbitMQTransport) ConfigureReplies(onReply func(InboundMessage), onConnectionLost func(reason string)) {
	t.mu.Lock()
	t.onReply, t.onLost = onReply, onConnectionLost
	t.mu.Unlock()
}

func (t *RabbitMQTransport) startReplyConsumer(s *session) error {
	t.replyMu.Lock()
	if t.replyQueue == "" {
		t.replyQueue = replyQueueName(t.cfg.ApplicationName, strings.ReplaceAll(uuid.NewString(), "-", ""))
	}
	name := t.replyQueue
	t.replyMu.Unlock()
	ch, err := s.conn.Channel()
	if err != nil {
		return err
	}
	if _, err = ch.QueueDeclare(name, false, true, true, false, nil); err != nil {
		return err
	}
	tag := t.cfg.ApplicationName + "-reply-" + uuid.NewString()
	deliveries, err := ch.Consume(name, tag, true, false, false, false, nil)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.consumers = append(s.consumers, consumerHandle{ch, tag})
	s.mu.Unlock()
	go func() {
		for d := range deliveries {
			t.onReply(InboundMessage{Body: d.Body, Headers: normalizeHeaders(d.Headers), MessageID: d.MessageId})
		}
	}()
	return nil
}

// PublishReply is non-persistent and mandatory, to the default exchange: a returned reply means the caller is gone and there is
// nobody to tell.
func (t *RabbitMQTransport) PublishReply(ctx context.Context, replyTo string, msg OutboundMessage) error {
	// Not gated on ready: a request that failed for good while Stop drains its handlers must still tell its caller, as long as the
	// session itself is alive.
	t.mu.RLock()
	s := t.sess
	t.mu.RUnlock()
	if s == nil || s.conn.IsClosed() || s.isBroken() {
		return fmt.Errorf("cannot reply: %w: the broker connection is down", ErrTransportUnavailable)
	}
	returned, err := s.publish(ctx, "", replyTo, true, amqp.Publishing{ContentType: "application/json", ContentEncoding: "utf-8", MessageId: msg.MessageID(),
		DeliveryMode: amqp.Transient, Headers: toTable(msg.Headers), Body: msg.Body}, t.cfg.ConfirmTimeout)
	if err != nil {
		return err
	}
	if returned { // the caller is gone; there is nobody to tell
		t.log.Info("dropped the response: its caller's reply queue no longer exists", "request", msg.Headers[hInReplyTo])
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

// -- notifications -----------------------------------------------------------------------------------------------------------

func (t *RabbitMQTransport) ConsumeNotifications(onNotification func(ctx context.Context, body []byte), onReconnect func(ctx context.Context)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.onNotify, t.onReconnect = onNotification, onReconnect
}

// startNotificationConsumer gives this instance its own copy of every notification: an exclusive, auto-delete queue bound to the
// fanout exchange, with a fresh name on every (re)connect because the old queue went away with the old connection.
func (t *RabbitMQTransport) startNotificationConsumer(s *session) error {
	if err := t.setUpNotifications(s); err != nil {
		// Notifications are best effort: a broker that refuses them (the exchange exists with other arguments, or this user may not
		// configure it) must not take events, commands and replies down with it.
		t.log.Error("contract notifications are unavailable: the notification queue could not be set up", "exchange", NotificationExchange, "error", err.Error())
	}
	return nil
}

func (t *RabbitMQTransport) setUpNotifications(s *session) error {
	ch, err := s.conn.Channel()
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			_ = ch.Close()
		}
	}()
	if err = ch.ExchangeDeclare(NotificationExchange, "fanout", true, false, false, false, nil); err != nil {
		return err
	}
	queue := t.cfg.ApplicationName + ".contract-events." + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = ch.QueueDeclare(queue, false, true, true, false, nil); err != nil {
		return err
	}
	if err = ch.QueueBind(queue, "", NotificationExchange, false, nil); err != nil {
		return err
	}
	tag := t.cfg.ApplicationName + "-notify-" + uuid.NewString()
	deliveries, err := ch.Consume(queue, tag, true, true, false, false, nil) // best effort: nothing is redelivered
	if err != nil {
		return err
	}
	ok = true
	s.watch(ch) // only now: a failed setup must not make the supervisor rebuild the whole session
	s.mu.Lock()
	s.consumers = append(s.consumers, consumerHandle{ch, tag})
	s.mu.Unlock()
	// One worker handles notifications in arrival order. The buffer absorbs a burst; beyond it the oldest guarantee is lost anyway
	// (notifications are hints), so a full buffer drops the newest and says so.
	work := make(chan []byte, 256)
	go func() {
		defer s.markBroken()
		defer close(work)
		for d := range deliveries {
			select {
			case work <- d.Body:
			default:
				t.log.Warn("contract notification dropped: the handler is too far behind")
			}
		}
	}()
	go func() {
		for body := range work {
			if !t.track.enter() {
				continue
			}
			t.safely("notification handler", func() { t.onNotify(t.runCtx, body) })
			t.track.leave()
		}
	}()
	return nil
}

// fireReconnect tells the core that notifications may have been missed. It runs off the supervisor so a slow registry cannot delay
// the next reconnect.
func (t *RabbitMQTransport) fireReconnect() {
	t.mu.RLock()
	cb := t.onReconnect
	t.mu.RUnlock()
	if cb == nil || !t.track.enter() {
		return
	}
	go func() {
		defer t.track.leave()
		t.safely("reconnect handler", func() { cb(t.runCtx) })
	}()
}

func (t *RabbitMQTransport) safely(what string, f func()) {
	defer func() {
		if r := recover(); r != nil {
			t.log.Error(what+" panicked", "panic", fmt.Sprint(r))
		}
	}()
	f()
}
