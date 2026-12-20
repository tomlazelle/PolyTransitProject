package azureservicebus

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// Registry notifications (docs/contract-notifications-cloud-design.md): the registry announces a published contract on the topic
// NotificationTopic and every running process hears it through a subscription of its own.
const (
	// NotificationTopic is the topic the registry announces published contracts on (the topic is created by your infrastructure code).
	NotificationTopic = "polytransit.contracts"
	// NotificationResyncDelay is how long after the listener starts, or recovers, the resync callback runs.
	NotificationResyncDelay = 5 * time.Second
	// NotificationMinResyncInterval is the shortest gap between two resyncs caused by problems (a recovery always resyncs).
	NotificationMinResyncInterval = time.Minute
	notificationReceiveWait       = 5 * time.Second
)

// ConsumeNotifications configures the notification listener; the transport listens when it starts. onNotification gets each raw body (best
// effort: nothing is redelivered); onReconnect runs after the listener starts and after a receive problem (at most once a minute), because
// notifications may have been missed meanwhile.
func (t *Transport) ConsumeNotifications(onNotification func(ctx context.Context, body []byte), onReconnect func(ctx context.Context)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.onNotify, t.onReconnect = onNotification, onReconnect
}

var _ polytransit.NotificationTransport = (*Transport)(nil)

func randomHex(n int) string {
	raw := make([]byte, n)
	_, _ = rand.Read(raw)
	return hex.EncodeToString(raw)
}

// notifier listens on one subscription of the topic NotificationTopic until stopped.
type notifier struct {
	t           *Transport
	client      *azservicebus.Client
	admin       *admin.Client
	onNotify    func(ctx context.Context, body []byte)
	onReconnect func(ctx context.Context)
	named       string // a subscription the caller named: never created, never deleted

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu         sync.Mutex
	created    string // the subscription this process created (and deletes), if any
	resyncing  bool
	lastResync time.Time
}

func (t *Transport) startNotifications(ctx context.Context) error {
	t.mu.Lock()
	on, reconnect, client, adm := t.onNotify, t.onReconnect, t.client, t.admin
	t.mu.Unlock()
	if on == nil {
		return nil
	}
	n := &notifier{t: t, client: client, admin: adm, onNotify: on, onReconnect: reconnect, named: t.o.NotificationSubscription}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	sub, err := n.open(ctx)
	if err != nil {
		n.cancel()
		return err
	}
	t.mu.Lock()
	t.notifier = n
	t.mu.Unlock()
	n.wg.Add(1)
	go n.run(sub)
	t.log.Info("Listening for contract notifications", "entity", NotificationTopic+"/"+sub)
	n.scheduleResync(false) // anything announced while no listener existed is repaired by reconciling now
	return nil
}

// open creates (or takes the named) subscription and proves it can be read, so a missing entity or right fails startup naming it.
func (n *notifier) open(ctx context.Context) (string, error) {
	t, topic := n.t, NotificationTopic
	sub := n.named
	if sub == "" {
		if t.o.ProvisioningMode != polytransit.CreateIfMissing || n.admin == nil {
			return "", polytransit.NewResourceMissingError(topic, "Contract notifications on Azure Service Bus need a subscription of their own per process: use ProvisioningMode CreateIfMissing with the management API "+
				fmt.Sprintf("(Manage on the topic '%s'), or name an existing subscription in NotificationSubscription (created by your infrastructure code).", topic), nil)
		}
		sub = "ntf-" + randomHex(16)
		c, cancel := t.opCtx(ctx)
		idle, ttl, lock, deliveries, dead, owner := "PT1H", "PT10M", "PT30S", int32(3), false, t.app
		_, err := n.admin.CreateSubscription(c, topic, sub, &admin.CreateSubscriptionOptions{Properties: &admin.SubscriptionProperties{
			AutoDeleteOnIdle: &idle, DefaultMessageTimeToLive: &ttl, LockDuration: &lock, MaxDeliveryCount: &deliveries, DeadLetteringOnMessageExpiration: &dead, UserMetadata: &owner}})
		cancel()
		switch {
		case err == nil:
			n.mu.Lock()
			n.created = sub
			n.mu.Unlock()
		case isNotFound(err):
			return "", polytransit.NewResourceMissingError(topic, fmt.Sprintf("The Service Bus topic '%s' does not exist; create it in your infrastructure code (the registry announces on it, applications listen on it).", topic), err)
		case isDenied(err):
			return "", polytransit.NewResourceMissingError(topic, fmt.Sprintf("Not authorized to create a notification subscription on '%s': the identity needs Manage on that topic (or name an existing subscription in NotificationSubscription).", topic), err)
		default:
			return "", err
		}
	}
	if err := n.probe(ctx, sub); err != nil {
		n.deleteCreated()
		return "", err
	}
	return sub, nil
}

func (n *notifier) probe(ctx context.Context, sub string) error {
	t, topic := n.t, NotificationTopic
	entity := topic + "/" + sub
	c, cancel := t.opCtx(ctx)
	defer cancel()
	receiver, err := n.client.NewReceiverForSubscription(topic, sub, nil)
	if err == nil {
		defer receiver.Close(context.WithoutCancel(c))
		_, err = receiver.PeekMessages(c, 1, nil)
	}
	switch {
	case err == nil:
		return nil
	case isNotFound(err):
		return polytransit.NewResourceMissingError(entity, fmt.Sprintf("The Service Bus subscription '%s' on topic '%s' does not exist.", sub, topic), err)
	case isDenied(err):
		return polytransit.NewResourceMissingError(entity, fmt.Sprintf("Not authorized to listen on subscription '%s' of topic '%s': the identity needs Listen (Azure Service Bus Data Receiver).", sub, topic), err)
	}
	var sbe *azservicebus.Error
	if errors.As(err, &sbe) && sbe.Code == azservicebus.CodeConnectionLost {
		return &polytransit.StartupError{Message: "Azure Service Bus unavailable: " + err.Error(), Cause: err, Transient: true}
	}
	// The emulator reports a missing subscription as a timeout, so a timeout is reported as missing or unreachable; the operator must know which entity.
	return polytransit.NewResourceMissingError(entity, fmt.Sprintf("Could not read the notification subscription '%s' on topic '%s' (%v). It may not exist, the identity may lack Listen, or the namespace may be unreachable.", sub, topic, err), err)
}

// deleteCreated removes the subscription this process created (best effort: the broker removes it after an hour idle anyway).
func (n *notifier) deleteCreated() {
	n.mu.Lock()
	created := n.created
	n.created = ""
	n.mu.Unlock()
	if created == "" || n.admin == nil {
		return
	}
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := n.admin.DeleteSubscription(c, NotificationTopic, created, nil); err != nil && !isNotFound(err) {
		n.t.log.Warn("Could not delete the notification subscription (the broker removes it after an hour idle)", "subscription", created, "error", err)
	}
}

func (n *notifier) stop() {
	n.cancel()
	n.wg.Wait()
	n.deleteCreated()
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

// run receives announcements until stopped. Best effort: they are received and deleted, never retried. A broken receiver is reopened after a
// growing pause; a subscription the broker removed (idle for an hour) is created again, or the process would stay deaf.
func (n *notifier) run(sub string) {
	defer n.wg.Done()
	t, failures := n.t, 0
	for n.ctx.Err() == nil {
		err := n.receive(sub, &failures)
		if n.ctx.Err() != nil {
			return
		}
		failures++
		t.log.Warn("Contract notification listener problem", "entity", NotificationTopic+"/"+sub, "error", err)
		n.scheduleResync(false)
		if isNotFound(err) && n.named == "" {
			n.mu.Lock()
			n.created = "" // already gone: nothing to delete
			n.mu.Unlock()
			if again, oerr := n.open(n.ctx); oerr == nil {
				sub, failures = again, 0
				n.scheduleResync(true) // the subscription was gone for a while: what was announced meanwhile is lost
				t.log.Warn("The notification subscription disappeared; listening on the new one", "subscription", sub)
				continue
			} else if n.ctx.Err() == nil {
				t.log.Error("Could not recreate the notification subscription", "error", oerr)
			}
		}
		pause := time.Duration(min(60, 2<<min(failures, 5))) * time.Second
		select {
		case <-time.After(pause):
		case <-n.ctx.Done():
			return
		}
	}
}

// receive reads one subscription until stopped or it fails; the failure is returned.
func (n *notifier) receive(sub string, failures *int) error {
	receiver, err := n.client.NewReceiverForSubscription(NotificationTopic, sub, &azservicebus.ReceiverOptions{ReceiveMode: azservicebus.ReceiveModeReceiveAndDelete})
	if err != nil {
		return err
	}
	defer func() { // bounded: a dead link must not keep a stop waiting
		c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = receiver.Close(c)
	}()
	for n.ctx.Err() == nil {
		rc, cancel := context.WithTimeout(n.ctx, notificationReceiveWait)
		messages, err := receiver.ReceiveMessages(rc, 10, nil)
		timedOut := rc.Err() != nil && n.ctx.Err() == nil
		cancel()
		if err != nil && len(messages) == 0 && !(timedOut && errors.Is(err, context.DeadlineExceeded)) {
			return err
		}
		if *failures > 0 {
			*failures = 0
			n.scheduleResync(true) // the receive works again: repair what the outage swallowed
		}
		for _, m := range messages {
			n.deliver(m)
		}
	}
	return nil
}

func (n *notifier) deliver(m *azservicebus.ReceivedMessage) {
	defer func() {
		if r := recover(); r != nil {
			n.t.log.Warn("A contract notification could not be processed", "panic", r)
		}
	}()
	n.onNotify(n.ctx, m.Body)
}
