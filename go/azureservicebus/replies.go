package azureservicebus

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// Request/response (docs/request-response-cloud-design.md): one session-enabled reply queue per application, <application>._reply, and one
// session per process (a new id at every start). The reply address is <application>._reply.<session id>.

const (
	// ReplyQueueSuffix ends the name of an application's reply queue.
	ReplyQueueSuffix = "._reply"
	// ReplyTTL bounds a reply to a caller that is gone when the response carries no x-expires-at (a live caller gets it in milliseconds).
	ReplyTTL = time.Minute

	replyReceiveWindow = 10 * time.Second
	sessionIDLength    = 32
)

// ReplyQueueFor is the session-enabled reply queue of an application: <application>._reply.
func ReplyQueueFor(applicationName string) (string, error) {
	if !polytransit.ValidReplyAddress(polytransit.ReplyQueueName(applicationName, strings.Repeat("0", sessionIDLength))) {
		return "", fmt.Errorf("the application '%s' cannot own a Service Bus reply queue (it must be a valid endpoint name)", applicationName)
	}
	name := applicationName + ReplyQueueSuffix
	if len(name) > MaxTopicLength || !topicRE.MatchString(name) {
		return "", fmt.Errorf("the application '%s' cannot own a Service Bus reply queue (letters, digits, '.', '_', '-', at most %d characters, starting and ending with a letter or digit)", applicationName, MaxTopicLength)
	}
	return name, nil
}

// ReplyTargetFor is the queue and session a validated reply address names: the broker entity is derived from the address, so a hostile
// x-reply-to can name nothing but the reply queue of an application.
func ReplyTargetFor(address string) (queue, sessionID string, err error) {
	if !polytransit.ValidReplyAddress(address) {
		return "", "", fmt.Errorf("'%s' is not a valid reply address", address)
	}
	split := strings.LastIndex(address, ".")
	queue, err = ReplyQueueFor(address[:split-len(ReplyQueueSuffix)])
	return queue, address[split+1:], err
}

type replyState struct {
	mu      sync.Mutex
	onReply func(polytransit.InboundMessage)
	onLost  func(string)
	session string // empty until the first start; the process's session id while running
	cancel  context.CancelFunc
	done    chan struct{}
}

var _ polytransit.RequestTransport = (*Transport)(nil)

func (t *Transport) ValidateReplyOwner(applicationName string) error {
	_, err := ReplyQueueFor(applicationName)
	return err
}

func (t *Transport) IsValidReplyAddress(address string) bool {
	return polytransit.ValidReplyAddress(address)
}

// ReplyAddress is this process's reply address, empty until the transport started with replies configured.
func (t *Transport) ReplyAddress() string {
	t.replies.mu.Lock()
	defer t.replies.mu.Unlock()
	if t.replies.session == "" {
		return ""
	}
	return polytransit.ReplyQueueName(t.app, t.replies.session)
}

func (t *Transport) ConfigureReplies(onReply func(polytransit.InboundMessage), onConnectionLost func(reason string)) {
	t.replies.mu.Lock()
	t.replies.onReply, t.replies.onLost = onReply, onConnectionLost
	t.replies.mu.Unlock()
}

// startReplies verifies or creates the reply queue and opens this process's session; called from start when replies are configured.
func (t *Transport) startReplies(ctx context.Context) error {
	t.replies.mu.Lock()
	onReply := t.replies.onReply
	t.replies.mu.Unlock()
	if onReply == nil {
		return nil
	}
	queue, err := ReplyQueueFor(t.app)
	if err != nil {
		return &polytransit.StartupError{Message: err.Error(), Cause: err}
	}
	if err := t.ensureReplyQueue(ctx, queue); err != nil {
		return err
	}
	t.mu.Lock()
	client := t.client // captured: teardown forgets t.client before the loop has stopped
	t.mu.Unlock()
	if client == nil {
		return fmt.Errorf("%w: the transport is not started (or was stopped)", polytransit.ErrTransportUnavailable)
	}
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	session := hex.EncodeToString(raw[:])
	rctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.replies.mu.Lock()
	t.replies.session, t.replies.cancel, t.replies.done = session, cancel, done
	t.replies.mu.Unlock()
	// The first session is accepted before Start returns, so a request can be sent at once and a failure is a startup failure.
	c, cc := t.opCtx(ctx)
	first, err := client.AcceptSessionForQueue(c, queue, session, &azservicebus.SessionReceiverOptions{ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
	cc()
	if err != nil {
		cancel()
		close(done)
		t.replies.mu.Lock()
		t.replies.session, t.replies.cancel, t.replies.done = "", nil, nil
		t.replies.mu.Unlock()
		switch {
		case isNotFound(err):
			return polytransit.NewResourceMissingError(queue, fmt.Sprintf("The Service Bus reply queue '%s' does not exist.", queue), err)
		case isDenied(err):
			return t.unauthorized(queue, "listen on", err)
		}
		return err
	}
	go t.replyLoop(rctx, done, client, queue, session, first, onReply)
	t.log.Info("Reply queue session ready", "queue", queue, "address", polytransit.ReplyQueueName(t.app, session))
	return nil
}

func (t *Transport) stopReplies() {
	t.replies.mu.Lock()
	cancel, done := t.replies.cancel, t.replies.done
	t.replies.session, t.replies.cancel, t.replies.done = "", nil, nil
	t.replies.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// replyLoop receives the replies of this process's session. A reply is never retried (a lost reply is a timeout), so they are received
// and deleted; a lost session is opened again. The idle session lock is renewed on every pass.
func (t *Transport) replyLoop(ctx context.Context, done chan struct{}, client *azservicebus.Client, queue, session string, receiver *azservicebus.SessionReceiver, onReply func(polytransit.InboundMessage)) {
	defer close(done)
	defer func() {
		if receiver != nil {
			c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = receiver.Close(c)
			cancel()
		}
	}()
	for ctx.Err() == nil {
		if receiver == nil {
			c, cancel := context.WithTimeout(ctx, t.o.OperationTimeout)
			r, err := client.AcceptSessionForQueue(c, queue, session, &azservicebus.SessionReceiverOptions{ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					t.log.Warn("Could not open the reply session again", "queue", queue, "error", err)
					select {
					case <-time.After(time.Second):
					case <-ctx.Done():
					}
				}
				continue
			}
			receiver = r
		}
		rc, cancel := context.WithTimeout(ctx, replyReceiveWindow)
		messages, err := receiver.ReceiveMessages(rc, 10, nil)
		cancel()
		for _, m := range messages {
			headers := headersOf(m.ApplicationProperties)
			id := headers[polytransit.HeaderMessageID]
			if id == "" {
				id = m.MessageID
			}
			onReply(polytransit.InboundMessage{Body: m.Body, Headers: headers, MessageID: id})
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.log.Warn("Service Bus error on the reply queue", "queue", queue, "error", err)
			c, cc := context.WithTimeout(context.Background(), 5*time.Second)
			_ = receiver.Close(c)
			cc()
			receiver = nil
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
			}
			continue
		}
		c, cc := context.WithTimeout(ctx, t.o.OperationTimeout)
		if err := receiver.RenewSessionLock(c, nil); err != nil && ctx.Err() == nil {
			t.log.Warn("Could not renew the reply session lock", "queue", queue, "error", err)
			c2, cc2 := context.WithTimeout(context.Background(), 5*time.Second)
			_ = receiver.Close(c2)
			cc2()
			receiver = nil
		}
		cc()
	}
}

// ensureReplyQueue creates (CreateIfMissing, needs Manage) the session-enabled reply queue, then verifies it on the data plane: an existing
// queue is never altered, so one without sessions must fail now, not as a timeout of every request.
func (t *Transport) ensureReplyQueue(ctx context.Context, queue string) error {
	if t.o.ProvisioningMode == polytransit.CreateIfMissing {
		c, cancel := t.opCtx(ctx)
		lock := fmt.Sprintf("PT%dS", int(t.o.LockDuration.Seconds()))
		maxDelivery, ttl, yes, no := int32(1), "PT1H", true, false
		props := &admin.QueueProperties{LockDuration: &lock, MaxDeliveryCount: &maxDelivery, RequiresSession: &yes, DefaultMessageTimeToLive: &ttl, DeadLetteringOnMessageExpiration: &no}
		_, err := t.admin.CreateQueue(c, queue, &admin.CreateQueueOptions{Properties: props})
		cancel()
		switch {
		case err == nil:
			t.log.Info("Topology created", "queue", queue)
		case isConflict(err):
		case isDenied(err):
			return t.unauthorized(queue, "create", err)
		default:
			return err
		}
	}
	missing := func(what string) string {
		return fmt.Sprintf("The Service Bus reply queue '%s' %s. Create it with RequiresSession true, or set ProvisioningMode to CreateIfMissing.", queue, what)
	}
	c, cancel := t.opCtx(ctx)
	defer cancel()
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	probe, err := t.client.AcceptSessionForQueue(c, queue, hex.EncodeToString(raw[:]), &azservicebus.SessionReceiverOptions{ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
	if err == nil {
		_ = probe.Close(context.WithoutCancel(c))
		return nil
	}
	switch {
	case isNotFound(err):
		return polytransit.NewResourceMissingError(queue, missing("does not exist"), err)
	case isDenied(err):
		return t.unauthorized(queue, "listen on", err)
	case !isUnreachable(err) && strings.Contains(strings.ToLower(err.Error()), "session"):
		return polytransit.NewResourceMissingError(queue, missing(fmt.Sprintf("could not be opened as a session queue (%v)", err)), err)
	}
	return err
}

// PublishReply sends a reply into the caller's session. A reply to a queue that does not exist, nobody is waiting for: dropped and
// logged, never created here.
func (t *Transport) PublishReply(ctx context.Context, replyTo string, msg polytransit.OutboundMessage) error {
	t.mu.Lock()
	ok := t.started && t.client != nil
	t.mu.Unlock()
	if !ok {
		return fmt.Errorf("cannot reply: %w: the transport is not started (or was stopped)", polytransit.ErrTransportUnavailable)
	}
	queue, session, err := ReplyTargetFor(replyTo)
	if err != nil {
		return fmt.Errorf("%w: %v", polytransit.ErrPublishRejected, err)
	}
	// A live caller receives a reply in milliseconds; the TTL only bounds one to a caller that is gone. When the response carries
	// x-expires-at it bounds the reply (1 second to 1 hour), otherwise a minute applies.
	ttl := ReplyTTL
	if at, perr := time.Parse(time.RFC3339Nano, msg.Headers[polytransit.HeaderExpiresAt]); perr == nil {
		ttl = min(time.Hour, max(time.Second, time.Until(at)))
	}
	s, err := t.sender(queue, true)
	if err != nil {
		return err
	}
	props := make(map[string]any, len(msg.Headers))
	for k, v := range msg.Headers {
		props[k] = v
	}
	ct, id, corr := "application/json", msg.Headers[polytransit.HeaderMessageID], msg.Headers[polytransit.HeaderCorrelationID]
	m := &azservicebus.Message{Body: msg.Body, ContentType: &ct, MessageID: &id, ApplicationProperties: props, SessionID: &session, TimeToLive: &ttl}
	if corr != "" {
		m.CorrelationID = &corr
	}
	c, cancel := t.opCtx(ctx)
	defer cancel()
	if err := s.SendMessage(c, m, nil); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if isNotFound(err) {
			t.dropSender(queue, true)
			t.log.Warn("Dropped a reply: the reply queue does not exist", "address", replyTo, "queue", queue)
			return nil
		}
		return t.classifySend(ctx, queue, "reply", err)
	}
	t.sendProblem.Store(0)
	return nil
}
