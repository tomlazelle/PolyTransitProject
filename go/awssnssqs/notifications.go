package awssnssqs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// Registry notifications (docs/contract-notifications-cloud-design.md): the registry publishes a published contract to the SNS topic
// NotificationTopicName and every running process hears it through a queue of its own, subscribed to that topic with raw delivery.
const (
	// NotificationInfix sits between the application and the instance in the name of a notification queue.
	NotificationInfix = "__contracts__"
	// NotificationTopicName is the contract-like name the registry's SNS topic is named after (the .NET registry and adapters use the same).
	NotificationTopicName = "polytransit.contracts"
	// NotificationResyncDelay is how long after the listener starts, or recovers, the resync callback runs.
	NotificationResyncDelay = 5 * time.Second
	// NotificationMinResyncInterval is the shortest gap between two resyncs caused by problems (a recovery always resyncs).
	NotificationMinResyncInterval = time.Minute
)

// NotificationQueuePrefixFor is the name every contract-notification queue of an application starts with (what the start-up sweep lists).
func NotificationQueuePrefixFor(prefix, applicationName string) string {
	return prefix + Escape(applicationName) + NotificationInfix
}

// NotificationQueueFor is the queue one running process owns to receive the registry's announcements: <prefix><app>__contracts__<instance>.
func NotificationQueueFor(prefix, applicationName, instance string) (string, error) {
	return check(NotificationQueuePrefixFor(prefix, applicationName)+instance, MaxQueueLength, applicationName, "an SQS contract-notification queue")
}

// ConsumeNotifications configures the notification listener; the transport listens when it starts. onNotification gets each raw body (best
// effort: nothing is redelivered); onReconnect runs after the listener starts and after a receive problem (at most once a minute), because
// notifications may have been missed meanwhile.
func (t *Transport) ConsumeNotifications(onNotification func(ctx context.Context, body []byte), onReconnect func(ctx context.Context)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.onNotify, t.onReconnect = onNotification, onReconnect
}

var _ polytransit.NotificationTransport = (*Transport)(nil)

// notifier listens on one queue, subscribed to the notification topic, until stopped.
type notifier struct {
	t           *Transport
	sns         *sns.Client
	sqs         *sqs.Client
	onNotify    func(ctx context.Context, body []byte)
	onReconnect func(ctx context.Context)
	named       string // a queue the caller named: never created, never deleted
	topic       string
	topicARN    string

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu           sync.Mutex
	queue, url   string
	owned        bool   // this process created the queue (and deletes it with its subscription)
	subscription string // the subscription this process created
	toggle       bool
	resyncing    bool
	lastResync   time.Time
}

func (t *Transport) startNotifications(ctx context.Context) error {
	t.mu.Lock()
	on, reconnect, snsc, sqsc := t.onNotify, t.onReconnect, t.sns, t.sqs
	t.mu.Unlock()
	if on == nil {
		return nil
	}
	topic, err := TopicFor(t.o.NamePrefix, NotificationTopicName)
	if err != nil {
		return err
	}
	n := &notifier{t: t, sns: snsc, sqs: sqsc, onNotify: on, onReconnect: reconnect, named: t.o.NotificationQueue, topic: topic}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	if n.topicARN, err = t.topicARN(ctx, topic); err == nil {
		if n.named != "" {
			err = n.openNamed(ctx)
		} else {
			n.sweepAbandoned(ctx)
			err = n.create(ctx)
		}
	}
	if err != nil {
		n.cancel()
		n.deleteOwned()
		switch {
		case errors.As(err, new(*polytransit.ResourceMissingError)), errors.As(err, new(*polytransit.StartupError)):
			return err
		case isDenied(err) && !credentialCodes[codeOf(err)]: // a bad credential is not a missing permission
			return n.denied(err)
		case isUnreachable(err):
			return &polytransit.StartupError{Message: "AWS SNS/SQS unavailable: " + err.Error(), Cause: err, Transient: true}
		}
		return err
	}
	t.mu.Lock()
	t.notifier = n
	t.mu.Unlock()
	n.wg.Add(1)
	go n.run()
	t.log.Info("Listening for contract notifications", "queue", n.queue)
	n.scheduleResync(false) // anything announced while no listener existed is repaired by reconciling now
	return nil
}

func (n *notifier) denied(err error) error {
	resource := n.queue
	if resource == "" {
		resource = n.topic
	}
	return polytransit.NewResourceMissingError(resource, fmt.Sprintf("Not authorized for contract notifications on '%s': the identity needs sqs:CreateQueue, SetQueueAttributes, TagQueue, GetQueueAttributes, DeleteQueue, ListQueues on '%s*' and sns:Subscribe, Unsubscribe, ListSubscriptionsByTopic on '%s' (or name an existing, subscribed queue in NotificationQueue). (%v)",
		resource, NotificationQueuePrefixFor(n.t.o.NamePrefix, n.t.app), n.topic, err), err)
}

func (n *notifier) openNamed(ctx context.Context) error {
	t := n.t
	n.queue = n.named
	url, err := t.queueURL(ctx, n.sqs, n.named, "notification queue")
	if err != nil {
		return err
	}
	n.url = url
	arn, err := t.queueARN(ctx, n.sqs, url)
	if err != nil {
		return err
	}
	return t.verifySubscription(ctx, n.sns, n.topicARN, n.topic, arn, n.named) // subscribed, with raw delivery
}

// create makes the process's own queue and subscription, even under VerifyExisting (the second exception, docs/contract-notifications-cloud-design.md):
// a per-process queue cannot exist in infrastructure code.
func (n *notifier) create(ctx context.Context) error {
	t := n.t
	raw := make([]byte, 8)
	_, _ = rand.Read(raw)
	name, err := NotificationQueueFor(t.o.NamePrefix, t.app, hex.EncodeToString(raw))
	if err != nil {
		return err
	}
	c, cancel := t.opCtx(ctx)
	defer cancel()
	out, err := n.sqs.CreateQueue(c, &sqs.CreateQueueInput{QueueName: aws.String(name),
		Attributes: map[string]string{"MessageRetentionPeriod": "600", "VisibilityTimeout": "30"}, Tags: map[string]string{replyOwnerTag: t.app}})
	if err != nil {
		return err
	}
	n.mu.Lock()
	n.queue, n.url, n.owned = name, aws.ToString(out.QueueUrl), true
	url := n.url
	n.mu.Unlock()
	arn, err := t.queueARN(ctx, n.sqs, url)
	if err == nil {
		_, err = n.sqs.SetQueueAttributes(c, &sqs.SetQueueAttributesInput{QueueUrl: aws.String(url), Attributes: map[string]string{"Policy": queuePolicy(arn, n.topicARN)}})
	}
	if err == nil {
		var sub *sns.SubscribeOutput
		sub, err = n.sns.Subscribe(c, &sns.SubscribeInput{TopicArn: aws.String(n.topicARN), Protocol: aws.String("sqs"), Endpoint: aws.String(arn),
			Attributes: map[string]string{"RawMessageDelivery": "true"}, ReturnSubscriptionArn: true})
		if err == nil {
			n.mu.Lock()
			n.subscription = aws.ToString(sub.SubscriptionArn)
			n.mu.Unlock()
		}
	}
	if err != nil {
		n.deleteOwned()
		if noTopicCodes[codeOf(err)] {
			return polytransit.NewResourceMissingError(n.topic, fmt.Sprintf("The SNS topic '%s' does not exist; create it in your infrastructure code (the registry publishes to it, applications subscribe to it).", n.topic), err)
		}
		return err
	}
	return nil
}

// deleteOwned removes the subscription and the queue this process created (best effort: the next start of the application sweeps leftovers).
func (n *notifier) deleteOwned() {
	n.mu.Lock()
	sub, url, owned, queue := n.subscription, n.url, n.owned, n.queue
	n.subscription, n.owned = "", false
	n.mu.Unlock()
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if sub != "" {
		if _, err := n.sns.Unsubscribe(c, &sns.UnsubscribeInput{SubscriptionArn: aws.String(sub)}); err != nil {
			// The queue stays: the sweep finds subscriptions through the queue, so deleting it now would leave this one on the topic for good.
			n.t.log.Info("Could not remove the notification subscription; the queue stays and the next start of this application removes both", "queue", queue, "error", err)
			return
		}
	}
	if owned && url != "" {
		if _, err := n.sqs.DeleteQueue(c, &sqs.DeleteQueueInput{QueueUrl: aws.String(url)}); err != nil {
			n.t.log.Info("Could not delete the notification queue; the next start of this application removes it", "queue", queue, "error", err)
		} else {
			n.t.log.Info("Notification queue deleted", "queue", queue)
		}
	}
}

func (n *notifier) stop() {
	n.cancel()
	n.wg.Wait()
	n.deleteOwned()
}

func (n *notifier) scheduleResync(recovered bool) {
	if n.onReconnect == nil || n.ctx.Err() != nil {
		return
	}
	n.mu.Lock()
	if n.resyncing || (!recovered && !n.lastResync.IsZero() && time.Since(n.lastResync) < NotificationMinResyncInterval) { // a recovery always reconciles
		n.mu.Unlock()
		return
	}
	n.resyncing = true
	n.mu.Unlock()
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		defer func() { n.mu.Lock(); n.resyncing = false; n.mu.Unlock() }()
		select {
		case <-time.After(NotificationResyncDelay):
		case <-n.ctx.Done():
			return
		}
		n.mu.Lock()
		n.lastResync = time.Now()
		n.mu.Unlock()
		n.onReconnect(n.ctx)
	}()
}

// pause waits d, or less when the listener stops.
func (n *notifier) pause(d time.Duration) {
	select {
	case <-time.After(d):
	case <-n.ctx.Done():
	}
}

// run receives announcements until stopped. Best effort: each is deleted after it was handed on, never retried. A broken receive is retried after
// a growing pause; a queue another instance swept as abandoned (this process was suspended for 15 minutes) is created again, or the process would stay deaf.
func (n *notifier) run() {
	defer n.wg.Done()
	t, failures, lastTouch := n.t, 0, time.Now()
	for n.ctx.Err() == nil {
		n.mu.Lock()
		url, queue := n.url, n.queue
		n.mu.Unlock()
		c, cancel := context.WithTimeout(n.ctx, t.o.WaitTime+t.o.OperationTimeout) // a receive long-polls: its timeout must outlast the wait
		out, err := n.sqs.ReceiveMessage(c, &sqs.ReceiveMessageInput{QueueUrl: aws.String(url), MaxNumberOfMessages: 10, WaitTimeSeconds: int32(t.o.WaitTime.Seconds())})
		cancel()
		if err == nil {
			if failures > 0 {
				failures = 0
				n.scheduleResync(true) // the receive works again: repair what the outage swallowed
			}
			for _, m := range out.Messages {
				n.deliver(m, url)
			}
			if n.touchDue(lastTouch) {
				lastTouch = time.Now()
				n.touch(url)
			}
			if len(out.Messages) == 0 && t.o.WaitTime == 0 {
				n.pause(time.Second) // short polling returns at once: never a tight request loop
			}
			continue
		}
		if n.ctx.Err() != nil {
			return
		}
		failures++
		var pause time.Duration
		if noQueueCodes[codeOf(err)] {
			if n.named == "" {
				t.log.Warn("The notification queue disappeared; creating a new one", "queue", queue)
				n.mu.Lock()
				old := n.subscription
				n.owned, n.subscription = false, "" // the queue is gone: nothing to delete
				n.mu.Unlock()
				if old != "" {
					uc, ucancel := t.opCtx(n.ctx)
					_, _ = n.sns.Unsubscribe(uc, &sns.UnsubscribeInput{SubscriptionArn: aws.String(old)}) // its subscription is not: it would stay on the topic, delivering to nothing
					ucancel()
				}
				if cerr := n.create(n.ctx); cerr == nil {
					lastTouch, failures = time.Now(), 0
					n.scheduleResync(true) // the queue was gone for a while: what was announced meanwhile is lost
					continue
				} else if n.ctx.Err() != nil {
					n.deleteOwned()
					return
				} else {
					t.log.Error("Could not recreate the notification queue", "error", cerr)
				}
			} else {
				t.log.Warn("The notification queue does not exist", "queue", queue)
			}
			pause = 30 * time.Second
		} else {
			t.log.Warn("Contract notification listener problem", "queue", queue, "error", err)
			n.scheduleResync(false)
			pause = time.Duration(min(60, 2<<min(failures, 5))) * time.Second
		}
		n.pause(pause)
	}
}

func (n *notifier) deliver(m sqstypes.Message, url string) {
	func() {
		defer func() {
			if r := recover(); r != nil {
				n.t.log.Warn("A contract notification could not be processed", "panic", r)
			}
		}()
		n.onNotify(n.ctx, []byte(aws.ToString(m.Body)))
	}()
	c, cancel := n.t.opCtx(n.ctx)
	defer cancel()
	if _, err := n.sqs.DeleteMessage(c, &sqs.DeleteMessageInput{QueueUrl: aws.String(url), ReceiptHandle: m.ReceiptHandle}); err != nil && n.ctx.Err() == nil {
		n.t.log.Info("Could not delete a notification message", "error", err)
	}
}

func (n *notifier) touchDue(last time.Time) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.owned && time.Since(last) >= ReplyQueueTouchEvery
}

// touch refreshes the queue so a sibling instance starting later never takes an idle but live process's queue for an abandoned one. A failure
// is not a receive problem: a missing queue is found by the next receive, anything else only risks the sweep.
func (n *notifier) touch(url string) {
	n.mu.Lock()
	n.toggle = !n.toggle
	value := "30"
	if n.toggle {
		value = "31" // a different value each time: SQS may not count an unchanged attribute as a modification
	}
	n.mu.Unlock()
	c, cancel := n.t.opCtx(n.ctx)
	defer cancel()
	if _, err := n.sqs.SetQueueAttributes(c, &sqs.SetQueueAttributesInput{QueueUrl: aws.String(url), Attributes: map[string]string{"VisibilityTimeout": value}}); err != nil && n.ctx.Err() == nil && !noQueueCodes[codeOf(err)] {
		n.t.log.Warn("Could not refresh the notification queue (sqs:SetQueueAttributes): a sibling instance of this application may delete it as abandoned", "error", err)
	}
}

// sweepAbandoned deletes this application's notification queues that nothing has touched for 15 minutes, and their subscriptions: the leftovers
// of crashed processes. Best effort.
func (n *notifier) sweepAbandoned(ctx context.Context) {
	t := n.t
	prefix := NotificationQueuePrefixFor(t.o.NamePrefix, t.app)
	var token *string
	for {
		c, cancel := t.opCtx(ctx)
		page, err := n.sqs.ListQueues(c, &sqs.ListQueuesInput{QueueNamePrefix: aws.String(prefix), MaxResults: aws.Int32(100), NextToken: token})
		cancel()
		if err != nil {
			t.log.Warn("Could not list this application's notification queues to remove abandoned ones (sqs:ListQueues, sqs:GetQueueAttributes, sqs:DeleteQueue, sns:ListSubscriptionsByTopic, sns:Unsubscribe)", "prefix", prefix+"*", "error", err)
			return
		}
		for _, url := range page.QueueUrls {
			name := url[strings.LastIndex(url, "/")+1:]
			if len(name) != len(prefix)+16 {
				continue
			}
			ac, acancel := t.opCtx(ctx)
			attrs, err := n.sqs.GetQueueAttributes(ac, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(url), AttributeNames: []sqstypes.QueueAttributeName{
				sqstypes.QueueAttributeNameLastModifiedTimestamp, sqstypes.QueueAttributeNameQueueArn}})
			acancel()
			if err != nil {
				t.log.Info("Could not clean up a notification queue", "queue", name, "error", err)
				continue
			}
			var seconds int64
			if _, err := fmt.Sscan(attrs.Attributes[string(sqstypes.QueueAttributeNameLastModifiedTimestamp)], &seconds); err != nil || seconds <= 0 || time.Since(time.Unix(seconds, 0)) < ReplyQueueMaxIdle {
				continue // unknown age: never delete
			}
			if err := n.unsubscribeEndpoint(ctx, attrs.Attributes[string(sqstypes.QueueAttributeNameQueueArn)]); err != nil {
				t.log.Info("Could not clean up a notification queue", "queue", name, "error", err)
				continue
			}
			dc, dcancel := t.opCtx(ctx)
			if _, err := n.sqs.DeleteQueue(dc, &sqs.DeleteQueueInput{QueueUrl: aws.String(url)}); err != nil {
				t.log.Info("Could not clean up a notification queue", "queue", name, "error", err)
			} else {
				t.log.Info("Deleted the abandoned notification queue", "queue", name)
			}
			dcancel()
		}
		if page.NextToken == nil {
			return
		}
		token = page.NextToken
	}
}

func (n *notifier) unsubscribeEndpoint(ctx context.Context, queueARN string) error {
	var token *string
	for {
		c, cancel := n.t.opCtx(ctx)
		page, err := n.sns.ListSubscriptionsByTopic(c, &sns.ListSubscriptionsByTopicInput{TopicArn: aws.String(n.topicARN), NextToken: token})
		if err != nil {
			cancel()
			return err
		}
		for _, s := range page.Subscriptions {
			if aws.ToString(s.Endpoint) == queueARN {
				if _, err := n.sns.Unsubscribe(c, &sns.UnsubscribeInput{SubscriptionArn: s.SubscriptionArn}); err != nil {
					cancel()
					return err
				}
			}
		}
		cancel()
		if token = page.NextToken; token == nil {
			return nil
		}
	}
}
