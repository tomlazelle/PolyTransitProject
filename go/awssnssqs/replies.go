package awssnssqs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// Request/response (docs/request-response-cloud-design.md). SQS cannot receive "only my messages" from a shared queue, so every process owns
// a short-lived queue <prefix><application>__reply__<32 hex>, created when its first request is sent and read only while a request is pending.

const (
	// ReplyInfix separates the application from the instance in a reply queue's name.
	ReplyInfix = "__reply__"
	// ReplyQueueMaxIdle is how idle a reply queue of this application must be before the next start deletes it as abandoned.
	ReplyQueueMaxIdle = 15 * time.Minute
	// ReplyQueueTouchEvery is how often a live process touches its queue so a sibling never takes it for abandoned.
	ReplyQueueTouchEvery = 5 * time.Minute
	// replyOwnerTag marks a reply queue with the application that owns it.
	replyOwnerTag = "polytransit:owner"
)

// ReplyQueuePrefixFor is what every reply queue of an application starts with: <prefix><escaped application>__reply__.
func ReplyQueuePrefixFor(prefix, applicationName string) string {
	return prefix + Escape(applicationName) + ReplyInfix
}

// ReplyQueueFor is the SQS reply queue a validated reply address names: <prefix><escaped application>__reply__<32 hex>. The queue is derived from
// the address, so a hostile x-reply-to can name nothing but a reply queue.
func ReplyQueueFor(prefix, replyAddress string) (string, error) {
	if !polytransit.ValidReplyAddress(replyAddress) {
		return "", fmt.Errorf("'%s' is not a valid reply address", replyAddress)
	}
	split := len(replyAddress) - 33 // '.' + 32 hex
	application := replyAddress[:split-len("._reply")]
	return check(ReplyQueuePrefixFor(prefix, application)+replyAddress[split+1:], MaxQueueLength, application, "an SQS reply queue")
}

type replyState struct {
	mu      sync.Mutex
	onReply func(polytransit.InboundMessage)
	onLost  func(string)
	addr    string // this process's reply address, new at every start; empty when replies are not configured or the transport is stopped
	queue   string
	url     string
	pending map[string]time.Time // request id (lower case) -> the moment nobody is waiting any more
	running bool
	ctx     context.Context // the reply tasks' context of the current start
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	toggle  bool
	touchOn bool
	targets map[string]string // reply queue name -> URL of callers this process answered

	createMu sync.Mutex // one creation at a time
}

var _ polytransit.RequestTransport = (*Transport)(nil)

func (t *Transport) ValidateReplyOwner(applicationName string) error {
	_, err := ReplyQueueFor(t.o.NamePrefix, polytransit.ReplyQueueName(applicationName, strings.Repeat("0", 32)))
	return err
}

func (t *Transport) IsValidReplyAddress(address string) bool {
	return polytransit.ValidReplyAddress(address)
}

// ReplyAddress is this process's reply address, empty until the transport started with replies configured.
func (t *Transport) ReplyAddress() string {
	t.replies.mu.Lock()
	defer t.replies.mu.Unlock()
	return t.replies.addr
}

func (t *Transport) ConfigureReplies(onReply func(polytransit.InboundMessage), onConnectionLost func(reason string)) {
	t.replies.mu.Lock()
	t.replies.onReply, t.replies.onLost = onReply, onConnectionLost
	t.replies.mu.Unlock()
}

// startReplies fixes this process's reply address (the queue is created by the first request) and sweeps this application's abandoned reply queues.
func (t *Transport) startReplies(ctx context.Context) error {
	t.replies.mu.Lock()
	if t.replies.onReply == nil {
		t.replies.mu.Unlock()
		return nil
	}
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	addr := polytransit.ReplyQueueName(t.app, hex.EncodeToString(raw[:]))
	queue, err := ReplyQueueFor(t.o.NamePrefix, addr) // validates the length now, not at the first request
	if err != nil {
		t.replies.mu.Unlock()
		return &polytransit.StartupError{Message: err.Error(), Cause: err}
	}
	rctx, cancel := context.WithCancel(context.Background())
	t.replies.addr, t.replies.queue, t.replies.url, t.replies.ctx, t.replies.cancel = addr, queue, "", rctx, cancel
	t.replies.pending = map[string]time.Time{}
	t.replies.targets = map[string]string{}
	t.replies.mu.Unlock()
	t.sweepAbandonedReplyQueues(ctx, queue)
	t.log.Info("Reply address ready (the queue is created by the first request)", "address", addr, "queue", queue)
	return nil
}

// armReply is called before a command leaves: when it is a request of this process, its reply queue exists and is read until the request's
// deadline. It returns the id to disarm if the send fails.
func (t *Transport) armReply(ctx context.Context, msg polytransit.OutboundMessage) (string, error) {
	h := msg.Headers
	id := h[polytransit.HeaderMessageID]
	t.replies.mu.Lock()
	addr := t.replies.addr
	t.replies.mu.Unlock()
	if addr == "" || h["x-message-kind"] != "request" || h["x-reply-to"] != addr || id == "" {
		return "", nil
	}
	timeout := msg.TTL
	if timeout <= 0 {
		timeout = time.Minute
	}
	deadline := time.Now().Add(timeout)
	if v := h[polytransit.HeaderExpiresAt]; v != "" {
		if at, err := time.Parse(time.RFC3339Nano, v); err == nil {
			deadline = at
		} else {
			t.log.Warn("A request has an unreadable x-expires-at header; its reply is awaited for the request's timeout", "request", id)
		}
	}
	if err := t.ensureReplyQueue(ctx); err != nil {
		return "", err
	}
	key := strings.ToLower(id)
	t.replies.mu.Lock()
	defer t.replies.mu.Unlock()
	if t.replies.addr != addr { // stopped or restarted meanwhile
		return "", fmt.Errorf("%w: cannot request: the transport is not started (or was stopped)", polytransit.ErrTransportUnavailable)
	}
	t.replies.pending[key] = deadline
	if !t.replies.running { // cleared by the loop in the same critical section in which it decides to stop, so a request arming now always starts a new loop
		t.replies.running = true
		t.replies.wg.Add(1)
		go t.readReplies(t.replies.ctx)
	}
	if !t.replies.touchOn {
		t.replies.touchOn = true
		t.replies.wg.Add(1)
		go t.touchReplyQueue(t.replies.ctx)
	}
	return key, nil
}

func (t *Transport) disarmReply(key string) {
	if key == "" {
		return
	}
	t.replies.mu.Lock()
	delete(t.replies.pending, key)
	t.replies.mu.Unlock()
}

// ensureReplyQueue creates this process's reply queue once. It is created even under VerifyExisting (the single exception,
// docs/request-response-cloud-design.md): a per-process queue cannot exist in infrastructure code.
func (t *Transport) ensureReplyQueue(ctx context.Context) error {
	t.replies.createMu.Lock()
	defer t.replies.createMu.Unlock()
	t.replies.mu.Lock()
	queue, have := t.replies.queue, t.replies.url != ""
	t.replies.mu.Unlock()
	if have {
		return nil
	}
	_, sqsc := t.clients()
	if sqsc == nil || queue == "" {
		return fmt.Errorf("%w: cannot request: the transport is not started (or was stopped)", polytransit.ErrTransportUnavailable)
	}
	c, cancel := t.opCtx(ctx)
	defer cancel()
	out, err := sqsc.CreateQueue(c, &sqs.CreateQueueInput{QueueName: aws.String(queue),
		Attributes: map[string]string{"MessageRetentionPeriod": "60", "VisibilityTimeout": "30"}, Tags: map[string]string{replyOwnerTag: t.app}})
	if err != nil {
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case isDenied(err):
			return polytransit.NewResourceMissingError(queue, fmt.Sprintf("Not authorized to create the reply queue '%s' (sqs:CreateQueue and sqs:TagQueue on '%s*'). A requesting application needs this even with VerifyExisting: its reply queue is private to the process and cannot be pre-created.", queue, ReplyQueuePrefixFor(t.o.NamePrefix, t.app)), err)
		case isUnreachable(err):
			t.problem()
			return fmt.Errorf("%w: AWS could not be reached while creating the reply queue '%s': %v", polytransit.ErrTransportUnavailable, queue, err)
		}
		return err
	}
	t.replies.mu.Lock()
	if t.replies.queue == queue {
		t.replies.url = aws.ToString(out.QueueUrl)
	}
	t.replies.mu.Unlock()
	t.log.Info("Reply queue created", "queue", queue)
	return nil
}

// readReplies reads the reply queue while any request is pending: long polling, so nothing is received, and nothing is billed beyond one poll per wait, once none is.
func (t *Transport) readReplies(ctx context.Context) {
	defer t.replies.wg.Done()
	for ctx.Err() == nil {
		now := time.Now()
		t.replies.mu.Lock()
		for k, deadline := range t.replies.pending {
			if deadline.Before(now) {
				delete(t.replies.pending, k)
			}
		}
		if len(t.replies.pending) == 0 { // idle: no receive calls until the next request
			t.replies.running = false
			t.replies.mu.Unlock()
			return
		}
		url, queue, onReply := t.replies.url, t.replies.queue, t.replies.onReply
		t.replies.mu.Unlock()
		_, sqsc := t.clients()
		if sqsc == nil {
			t.markReplyLoopStopped()
			return
		}
		if url == "" { // taken from under us: create it again so the next reply can land
			if err := t.ensureReplyQueue(ctx); err != nil && ctx.Err() == nil {
				t.log.Warn("Could not create the reply queue again", "queue", queue, "error", err)
				sleepCtx(ctx, 2*time.Second)
			}
			continue
		}
		c, cancel := context.WithTimeout(ctx, t.o.WaitTime+t.o.OperationTimeout)
		out, err := sqsc.ReceiveMessage(c, &sqs.ReceiveMessageInput{QueueUrl: aws.String(url), MaxNumberOfMessages: 10, WaitTimeSeconds: int32(t.o.WaitTime.Seconds()),
			MessageAttributeNames: []string{"All"}})
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				continue
			}
			if noQueueCodes[codeOf(err)] {
				// Taken from under us (an operator, a sweeper): create it again so the next reply can land; replies already sent to it are lost and those requests time out.
				t.log.Warn("The reply queue disappeared; creating it again", "queue", queue)
				t.replies.mu.Lock()
				t.replies.url = ""
				t.replies.mu.Unlock()
				continue
			}
			t.recvProblem.Store(time.Now().UnixNano())
			t.log.Warn("Receiving from the reply queue failed; trying again shortly (pending requests time out if it does not recover)", "queue", queue, "error", err)
			sleepCtx(ctx, 2*time.Second)
			continue
		}
		for _, m := range out.Messages {
			headers := readHeaders(m)
			if id := headers[polytransit.HeaderMessageID]; headers != nil && id != "" {
				t.replies.mu.Lock()
				delete(t.replies.pending, strings.ToLower(headers[polytransit.HeaderInReplyTo]))
				t.replies.mu.Unlock()
				onReply(polytransit.InboundMessage{Body: []byte(aws.ToString(m.Body)), Headers: headers, MessageID: id})
			}
			// a reply is never retried: a lost reply is a timeout
			dc, dcancel := context.WithTimeout(context.WithoutCancel(ctx), t.o.OperationTimeout)
			if _, err := sqsc.DeleteMessage(dc, &sqs.DeleteMessageInput{QueueUrl: aws.String(url), ReceiptHandle: m.ReceiptHandle}); err != nil && ctx.Err() == nil {
				t.log.Warn("Could not delete a reply message", "error", err)
			}
			dcancel()
		}
		if len(out.Messages) == 0 && t.o.WaitTime == 0 {
			sleepCtx(ctx, time.Second) // short polling returns at once: never a tight request loop
		}
	}
	t.markReplyLoopStopped()
}

func (t *Transport) markReplyLoopStopped() {
	t.replies.mu.Lock()
	t.replies.running = false
	t.replies.mu.Unlock()
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// touchReplyQueue touches the queue every few minutes while the transport runs, so a sibling instance starting later never takes an idle but
// live process's queue for an abandoned one.
func (t *Transport) touchReplyQueue(ctx context.Context) {
	defer t.replies.wg.Done()
	tick := time.NewTicker(ReplyQueueTouchEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		t.replies.mu.Lock()
		url := t.replies.url
		t.replies.toggle = !t.replies.toggle
		value := "30"
		if t.replies.toggle {
			value = "31" // a different value each time: SQS may not count an unchanged attribute as a modification
		}
		t.replies.mu.Unlock()
		_, sqsc := t.clients()
		if sqsc == nil || url == "" {
			continue
		}
		c, cancel := context.WithTimeout(ctx, t.o.OperationTimeout)
		_, err := sqsc.SetQueueAttributes(c, &sqs.SetQueueAttributesInput{QueueUrl: aws.String(url), Attributes: map[string]string{"VisibilityTimeout": value}})
		cancel()
		switch {
		case err == nil || ctx.Err() != nil:
		case noQueueCodes[codeOf(err)]:
			t.replies.mu.Lock()
			t.replies.url = "" // taken from under us: the next request creates it again
			t.replies.mu.Unlock()
		default:
			t.log.Warn("Could not refresh the reply queue (sqs:SetQueueAttributes): a sibling instance of this application may delete it as abandoned", "error", err)
		}
	}
}

// PublishReply sends a reply to the caller's queue. A caller whose queue no longer exists is gone: nobody is waiting, so the reply is dropped
// (as RabbitMQ drops an unroutable one).
func (t *Transport) PublishReply(ctx context.Context, replyTo string, msg polytransit.OutboundMessage) error {
	_, sqsc := t.clients()
	t.mu.Lock()
	started := t.started
	t.mu.Unlock()
	if sqsc == nil || !started {
		return fmt.Errorf("cannot reply: %w: the transport is not started (or was stopped)", polytransit.ErrTransportUnavailable)
	}
	queue, err := ReplyQueueFor(t.o.NamePrefix, replyTo) // only ever a reply queue
	if err != nil {
		return fmt.Errorf("%w: %v", polytransit.ErrPublishRejected, err)
	}
	t.replies.mu.Lock()
	url := t.replies.targets[queue]
	t.replies.mu.Unlock()
	if url == "" {
		in := &sqs.GetQueueUrlInput{QueueName: aws.String(queue)}
		if owner := t.o.CommandQueueOwnerAccountID; owner != "" {
			in.QueueOwnerAWSAccountId = aws.String(owner)
		}
		c, cancel := t.opCtx(ctx)
		out, err := sqsc.GetQueueUrl(c, in)
		cancel()
		if err != nil {
			return t.replyFailure(ctx, replyTo, queue, err)
		}
		url = aws.ToString(out.QueueUrl)
		t.replies.mu.Lock()
		if t.replies.targets == nil || len(t.replies.targets) > 1000 {
			t.replies.targets = map[string]string{}
		}
		t.replies.targets[queue] = url
		t.replies.mu.Unlock()
	}
	headers, _ := json.Marshal(msg.Headers)
	c, cancel := t.opCtx(ctx)
	defer cancel()
	if _, err := sqsc.SendMessage(c, &sqs.SendMessageInput{QueueUrl: aws.String(url), MessageBody: aws.String(string(msg.Body)),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(headers))}}); err != nil {
		return t.replyFailure(ctx, replyTo, queue, err)
	}
	t.sendProblem.Store(0)
	return nil
}

// replyFailure: a missing queue means the caller is gone (dropped, not an error); anything else is classified like any send.
func (t *Transport) replyFailure(ctx context.Context, replyTo, queue string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if noQueueCodes[codeOf(err)] {
		t.replies.mu.Lock()
		delete(t.replies.targets, queue)
		t.replies.mu.Unlock()
		t.log.Info("Dropped a reply: the caller no longer exists", "address", replyTo)
		return nil
	}
	return t.translate(queue, err, "SQS", "queue")
}

// sweepAbandonedReplyQueues deletes this application's reply queues that nothing has touched for 15 minutes: the leftovers of crashed
// processes. Best effort, never a startup failure.
func (t *Transport) sweepAbandonedReplyQueues(ctx context.Context, own string) {
	_, sqsc := t.clients()
	if sqsc == nil {
		return
	}
	prefix := ReplyQueuePrefixFor(t.o.NamePrefix, t.app)
	var token *string
	for {
		c, cancel := t.opCtx(ctx)
		page, err := sqsc.ListQueues(c, &sqs.ListQueuesInput{QueueNamePrefix: aws.String(prefix), MaxResults: aws.Int32(100), NextToken: token})
		cancel()
		if err != nil {
			t.log.Warn("Could not list this application's reply queues to remove abandoned ones (sqs:ListQueues, sqs:GetQueueAttributes, sqs:DeleteQueue); delete them by hand", "prefix", prefix+"*", "error", err)
			return
		}
		for _, url := range page.QueueUrls {
			name := url[strings.LastIndex(url, "/")+1:]
			if name == own || len(name) != len(prefix)+32 {
				continue
			}
			ac, acancel := t.opCtx(ctx)
			attrs, err := sqsc.GetQueueAttributes(ac, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(url), AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameLastModifiedTimestamp}})
			acancel()
			if err != nil {
				t.log.Info("Could not clean up a reply queue", "queue", name, "error", err)
				continue
			}
			var seconds int64
			if _, err := fmt.Sscan(attrs.Attributes[string(sqstypes.QueueAttributeNameLastModifiedTimestamp)], &seconds); err != nil || seconds <= 0 || time.Since(time.Unix(seconds, 0)) < ReplyQueueMaxIdle {
				continue // unknown age: never delete
			}
			dc, dcancel := t.opCtx(ctx)
			if _, err := sqsc.DeleteQueue(dc, &sqs.DeleteQueueInput{QueueUrl: aws.String(url)}); err != nil {
				t.log.Info("Could not clean up a reply queue", "queue", name, "error", err)
			} else {
				t.log.Info("Deleted the abandoned reply queue", "queue", name)
			}
			dcancel()
		}
		if page.NextToken == nil {
			return
		}
		token = page.NextToken
	}
}

// stopReplies, at a graceful stop (after the handlers drained: one of them may still be asking): stops reading and deletes this process's reply queue.
func (t *Transport) stopReplies() {
	t.replies.createMu.Lock() // a creation in flight finishes first, so its queue is recorded and deleted below, not left behind
	t.replies.mu.Lock()
	cancel, url, queue := t.replies.cancel, t.replies.url, t.replies.queue
	t.replies.cancel, t.replies.ctx, t.replies.url, t.replies.queue, t.replies.addr = nil, nil, "", "", ""
	t.replies.pending, t.replies.targets = nil, nil
	t.replies.mu.Unlock()
	t.replies.createMu.Unlock() // not held while waiting: a reply task may be about to take it
	if cancel != nil {
		cancel()
	}
	t.replies.wg.Wait()
	t.replies.mu.Lock()
	t.replies.running, t.replies.touchOn = false, false
	t.replies.mu.Unlock()
	if url == "" {
		return
	}
	if _, sqsc := t.clients(); sqsc != nil {
		c, cancel := context.WithTimeout(context.Background(), t.o.OperationTimeout)
		defer cancel()
		if _, err := sqsc.DeleteQueue(c, &sqs.DeleteQueueInput{QueueUrl: aws.String(url)}); err != nil {
			t.log.Info("Could not delete the reply queue; the next start of this application removes it", "queue", queue, "error", err)
		} else {
			t.log.Info("Reply queue deleted", "queue", queue)
		}
	}
}
