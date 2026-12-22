package azureservicebus

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	mrand "math/rand/v2"
	"net"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// Provider is the transport's name in diagnostics and in UnsupportedCapabilityError.
const Provider = "azure-service-bus"

const (
	// MaxTopicLength and MaxSubscriptionLength are Service Bus limits.
	MaxTopicLength        = 260
	MaxSubscriptionLength = 50
	// TargetApplicationProperty addresses a redelivered copy to one application's subscription (the subscription rule filters on it,
	// and the transport enforces it again on receive).
	TargetApplicationProperty = "x-target-application"
	// TargetRuleName is the subscription rule that keeps a copy addressed to another application out.
	TargetRuleName = "polytransit-target"
	// CommandQueueSuffix ends the name of a command queue, <endpoint>/<contract>._command (the .NET name).
	CommandQueueSuffix = "._command"
	// ProblemWindow is how long after a connection problem the transport reports itself not ready.
	ProblemWindow = 10 * time.Second

	descriptionLimit = 4096
)

var (
	topicRE        = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9._/-]*[A-Za-z0-9])?$`)
	subscriptionRE = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?$`)
)

// TopicFor is the topic of an event contract: its name (letters, digits and . _ - /, at most 260 characters, starting and ending
// with a letter or digit).
func TopicFor(contractName string) (string, error) {
	if len(contractName) > MaxTopicLength || !topicRE.MatchString(contractName) {
		return "", fmt.Errorf("the contract name '%s' cannot be a Service Bus topic name (letters, digits, '.', '_', '-', '/', at most %d characters, starting and ending with a letter or digit)", contractName, MaxTopicLength)
	}
	return contractName, nil
}

// CommandQueueFor is the queue of the commands of a contract for an endpoint: <endpoint>/<contract>._command (the .NET name; '/' cannot
// occur in an endpoint, so two pairs never share a queue).
func CommandQueueFor(endpoint, contractName string) (string, error) {
	name := endpoint + "/" + contractName + CommandQueueSuffix
	if len(name) > MaxTopicLength || !topicRE.MatchString(name) {
		return "", fmt.Errorf("the endpoint '%s' and contract '%s' cannot be a Service Bus queue name (letters, digits, '.', '_', '-', '/', at most %d characters, starting and ending with a letter or digit)", endpoint, contractName, MaxTopicLength)
	}
	return name, nil
}

// SubscriptionFor is the subscription of a consuming application: its name (letters, digits and . _ -, at most 50 characters,
// starting and ending with a letter or digit).
func SubscriptionFor(applicationName string) (string, error) {
	if len(applicationName) > MaxSubscriptionLength || !subscriptionRE.MatchString(applicationName) {
		return "", fmt.Errorf("the application name '%s' cannot be a Service Bus subscription name (letters, digits, '.', '_', '-', at most %d characters, starting and ending with a letter or digit); shorten the application name", applicationName, MaxSubscriptionLength)
	}
	return applicationName, nil
}

// TargetFilter is the SQL filter of the target rule: untargeted messages and copies addressed to this application.
func TargetFilter(applicationName string) string {
	return fmt.Sprintf("[%s] IS NULL OR [%s] = '%s'", TargetApplicationProperty, TargetApplicationProperty, strings.ReplaceAll(applicationName, "'", "''"))
}

// Options configures the transport. Set ConnectionString, or FullyQualifiedNamespace with a Credential (for example
// azidentity.NewDefaultAzureCredential()), exactly one of the two.
type Options struct {
	ConnectionString        string
	FullyQualifiedNamespace string
	Credential              azcore.TokenCredential

	// ProvisioningMode: VerifyExisting (the default) creates nothing, fails at startup naming anything missing and needs Send and
	// Listen only. CreateIfMissing creates missing topics and subscriptions (it needs Manage).
	ProvisioningMode polytransit.ProvisioningMode
	// DisableManagementAPI skips the management API (the development emulator has none). CreateIfMissing needs it.
	DisableManagementAPI bool

	// MaxConcurrentCalls is how many messages one subscription handles at once (default 1).
	MaxConcurrentCalls int
	// MaxLockRenewal bounds how long a message's lock is renewed while its handler runs (default 5 minutes; a negative value turns renewal off).
	MaxLockRenewal time.Duration
	// LockDuration and MaxDeliveryCount apply to subscriptions this transport creates (defaults 60 s and 10).
	LockDuration     time.Duration
	MaxDeliveryCount int32
	// OperationTimeout bounds one send; past it the outcome is unknown (default 30 s).
	OperationTimeout time.Duration
	// NotificationSubscription is the name of an existing subscription on the topic polytransit.contracts to listen on for registry
	// notifications (Listen is enough, nothing is created). Without it every process creates its own ntf-<32 hex> subscription (needs
	// CreateIfMissing and Manage on the topic), deleted at stop and removed by the broker after an hour idle.
	NotificationSubscription string

	Logger *slog.Logger
}

// Stats are the counters the transport keeps (a copy; see Transport.Stats).
type Stats struct {
	Published     int64
	PublishFailed map[string]int64 // by neutral outcome: not-sent, rejected, unknown
	Settled       map[string]int64 // by disposition
	Abandoned     int64
	LockLost      int64
}

// Transport carries events and commands over Azure Service Bus: one topic per event contract, one subscription per consuming application,
// one queue per command endpoint and contract, the .NET adapter's names and wire format. Pass it as polytransit.Config.Transport; it serves one application.
type Transport struct {
	app string
	o   Options
	log *slog.Logger

	mu             sync.Mutex
	publishes      []polytransit.ContractIdentity
	endpoints      []polytransit.ConsumerEndpoint
	settings       polytransit.ConsumeSettings
	client         *azservicebus.Client
	admin          *admin.Client
	senders        map[string]*azservicebus.Sender
	topics         map[string]bool
	loops          []*loop
	started        bool
	stopping       bool
	runCtx         context.Context
	runCancel      context.CancelFunc
	inflight       sync.WaitGroup
	sendProblem    atomic.Int64 // unix nanoseconds of the last sender connection problem; 0 = none
	recvProblem    atomic.Int64
	receiverFailed atomic.Bool

	replies replyState

	onNotify    func(ctx context.Context, body []byte)
	onReconnect func(ctx context.Context)
	notifier    *notifier

	statMu sync.Mutex
	stats  Stats
}

var (
	_ polytransit.Transport           = (*Transport)(nil)
	_ polytransit.ConsumerTransport   = (*Transport)(nil)
	_ polytransit.EventRouteTransport = (*Transport)(nil)
)

// New validates the options; it connects to nothing.
func New(applicationName string, o Options) (*Transport, error) {
	if strings.TrimSpace(applicationName) == "" {
		return nil, errors.New("azureservicebus: applicationName is required")
	}
	hasCS, hasNS := strings.TrimSpace(o.ConnectionString) != "", strings.TrimSpace(o.FullyQualifiedNamespace) != ""
	switch {
	case hasCS == hasNS:
		return nil, errors.New("azureservicebus: set either ConnectionString or FullyQualifiedNamespace with a Credential (exactly one)")
	case hasNS && o.Credential == nil:
		return nil, errors.New("azureservicebus: FullyQualifiedNamespace needs a Credential (for example azidentity.NewDefaultAzureCredential())")
	case hasCS && o.Credential != nil:
		return nil, errors.New("azureservicebus: Credential is only used with FullyQualifiedNamespace; do not set it together with ConnectionString")
	}
	if o.MaxConcurrentCalls == 0 {
		o.MaxConcurrentCalls = 1
	}
	if o.MaxLockRenewal == 0 {
		o.MaxLockRenewal = 5 * time.Minute
	}
	if o.LockDuration == 0 {
		o.LockDuration = time.Minute
	}
	if o.MaxDeliveryCount == 0 {
		o.MaxDeliveryCount = 10
	}
	if o.OperationTimeout == 0 {
		o.OperationTimeout = 30 * time.Second
	}
	switch {
	case o.ProvisioningMode == polytransit.CreateIfMissing && o.DisableManagementAPI:
		return nil, errors.New("azureservicebus: CreateIfMissing needs the management API (DisableManagementAPI false); with no management API (the emulator) use VerifyExisting")
	case o.MaxConcurrentCalls < 1:
		return nil, errors.New("azureservicebus: MaxConcurrentCalls must be at least 1")
	case o.LockDuration < 5*time.Second || o.LockDuration > 5*time.Minute:
		return nil, errors.New("azureservicebus: LockDuration must be between 5 seconds and 5 minutes (Service Bus limit)")
	case o.MaxDeliveryCount < 1:
		return nil, errors.New("azureservicebus: MaxDeliveryCount must be at least 1")
	case o.OperationTimeout < 0:
		return nil, errors.New("azureservicebus: OperationTimeout must not be negative")
	}
	if _, err := SubscriptionFor(applicationName); err != nil {
		return nil, err
	}
	if o.NotificationSubscription != "" {
		if _, err := SubscriptionFor(o.NotificationSubscription); err != nil {
			return nil, err
		}
	}
	log := o.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Transport{app: applicationName, o: o, log: log, senders: map[string]*azservicebus.Sender{}, topics: map[string]bool{},
		stats: Stats{PublishFailed: map[string]int64{}, Settled: map[string]int64{}}}, nil
}

func (t *Transport) Provider() string { return Provider }

// EventDestination is the topic an event of the contract is published to (polytransit.DestinationTransport).
func (t *Transport) EventDestination(contractName string) (string, error) {
	return TopicFor(contractName)
}

// CommandDestination is the queue a command of the contract for the endpoint is sent to.
func (t *Transport) CommandDestination(endpoint, contractName string) (string, error) {
	return CommandQueueFor(endpoint, contractName)
}

func (t *Transport) Capabilities() polytransit.Capabilities {
	c := polytransit.CapEvents | polytransit.CapConsuming | polytransit.CapCommands | polytransit.CapRequestReply | polytransit.CapEventRouteProvisioning | polytransit.CapNotifications | polytransit.CapPreprovisionedResources | polytransit.CapFailedMessageInspect | polytransit.CapFailedMessageCount | polytransit.CapFailedMessageReplay
	if !t.o.DisableManagementAPI {
		c |= polytransit.CapCreatesResources
	}
	return c
}

// ApplicationName is the application this transport serves.
func (t *Transport) ApplicationName() string { return t.app }

// Stats returns a copy of the counters.
func (t *Transport) Stats() Stats {
	t.statMu.Lock()
	defer t.statMu.Unlock()
	s := Stats{Published: t.stats.Published, Abandoned: t.stats.Abandoned, LockLost: t.stats.LockLost, PublishFailed: map[string]int64{}, Settled: map[string]int64{}}
	for k, v := range t.stats.PublishFailed {
		s.PublishFailed[k] = v
	}
	for k, v := range t.stats.Settled {
		s.Settled[k] = v
	}
	return s
}

func (t *Transport) count(f func(*Stats)) {
	t.statMu.Lock()
	f(&t.stats)
	t.statMu.Unlock()
}

// IsReady is false before Start, after Stop, while a receiver reports a permanent problem, and for ten seconds after the last
// connection problem a sender or receiver reported (the SDK reconnects by itself and gives no positive signal).
func (t *Transport) IsReady() bool {
	t.mu.Lock()
	ok := t.started && t.client != nil && !t.stopping
	t.mu.Unlock()
	if !ok || t.receiverFailed.Load() {
		return false
	}
	now := time.Now().UnixNano()
	recent := func(at int64) bool { return at != 0 && now-at <= int64(ProblemWindow) }
	return !recent(t.sendProblem.Load()) && !recent(t.recvProblem.Load())
}

func (t *Transport) DeclarePublisher(contract polytransit.ContractIdentity) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, c := range t.publishes {
		if c == contract {
			return
		}
	}
	t.publishes = append(t.publishes, contract)
}

// ConsumerName is what the inbox keys on, the same in every SDK: <application>.<contract>.
func (t *Transport) ConsumerName(contract polytransit.ContractIdentity, command bool) string {
	if command {
		return t.app + "." + contract.Name + "._command"
	}
	return t.app + "." + contract.Name
}

func (t *Transport) Consume(endpoints []polytransit.ConsumerEndpoint, settings polytransit.ConsumeSettings) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.endpoints, t.settings = endpoints, settings
}

// Start connects, verifies or creates the topics this application publishes to and the subscriptions it consumes from, and starts
// consuming. A failure is a *polytransit.StartupError (Transient when the namespace could not be reached) or a
// *polytransit.ResourceMissingError; nothing is left running after it.
func (t *Transport) Start(ctx context.Context) error {
	t.mu.Lock()
	if t.started {
		t.mu.Unlock()
		return nil
	}
	t.stopping = false
	t.receiverFailed.Store(false)
	t.sendProblem.Store(0)
	t.recvProblem.Store(0)
	t.mu.Unlock()
	if err := t.start(ctx); err != nil {
		t.teardown()
		var missing *polytransit.ResourceMissingError
		var startup *polytransit.StartupError
		if errors.As(err, &missing) || errors.As(err, &startup) {
			return err
		}
		return &polytransit.StartupError{Message: "Azure Service Bus unavailable: " + err.Error(), Cause: err, Transient: isUnreachable(err)}
	}
	return nil
}

func (t *Transport) start(ctx context.Context) error {
	o := t.o
	var err error
	t.mu.Lock()
	clientOptions := &azservicebus.ClientOptions{RetryOptions: azservicebus.RetryOptions{MaxRetries: 3, MaxRetryDelay: 5 * time.Second}}
	if o.ConnectionString != "" {
		t.client, err = azservicebus.NewClientFromConnectionString(o.ConnectionString, clientOptions)
		if err == nil && !o.DisableManagementAPI {
			t.admin, err = admin.NewClientFromConnectionString(o.ConnectionString, nil)
		}
	} else {
		t.client, err = azservicebus.NewClient(o.FullyQualifiedNamespace, o.Credential, clientOptions)
		if err == nil && !o.DisableManagementAPI {
			t.admin, err = admin.NewClient(o.FullyQualifiedNamespace, o.Credential, nil)
		}
	}
	publishes := append([]polytransit.ContractIdentity(nil), t.publishes...)
	endpoints := append([]polytransit.ConsumerEndpoint(nil), t.endpoints...)
	t.mu.Unlock()
	if err != nil {
		return &polytransit.StartupError{Message: "Azure Service Bus options are not usable: " + err.Error(), Cause: err}
	}
	for _, c := range publishes { // a publisher declares its topics when it starts
		if err := t.EnsureEventRoute(ctx, c); err != nil {
			return err
		}
	}
	type entity struct {
		ep           polytransit.ConsumerEndpoint
		topic, subID string // for a command: the queue, and no subscription
	}
	var entities []entity
	for _, ep := range endpoints {
		if ep.Command {
			queue, err := CommandQueueFor(t.app, ep.Contract.Name)
			if err != nil {
				return err
			}
			entities = append(entities, entity{ep, queue, ""})
			continue
		}
		topic, err := TopicFor(ep.Contract.Name)
		if err != nil {
			return err
		}
		sub, err := SubscriptionFor(t.app)
		if err != nil {
			return err
		}
		entities = append(entities, entity{ep, topic, sub})
	}
	// Phase one verifies or creates every queue and subscription, so a missing one fails startup before any handler runs; phase two receives.
	for _, e := range entities {
		var err error
		if e.subID == "" {
			err = t.ensureQueue(ctx, e.topic)
		} else {
			err = t.ensureSubscription(ctx, e.topic, e.subID)
		}
		if err != nil {
			return err
		}
	}
	t.mu.Lock()
	t.runCtx, t.runCancel = context.WithCancel(context.Background())
	t.started = true
	t.mu.Unlock()
	if err := t.startReplies(ctx); err != nil {
		return err
	}
	if err := t.startNotifications(ctx); err != nil {
		return err
	}
	t.mu.Lock()
	for _, e := range entities {
		var receiver *azservicebus.Receiver
		var err error
		if e.subID == "" {
			receiver, err = t.client.NewReceiverForQueue(e.topic, &azservicebus.ReceiverOptions{ReceiveMode: azservicebus.ReceiveModePeekLock})
		} else {
			receiver, err = t.client.NewReceiverForSubscription(e.topic, e.subID, &azservicebus.ReceiverOptions{ReceiveMode: azservicebus.ReceiveModePeekLock})
		}
		if err != nil {
			t.mu.Unlock()
			return err
		}
		l := &loop{t: t, receiver: receiver, ep: e.ep, topic: e.topic, sub: e.subID, done: make(chan struct{}), stop: make(chan struct{})}
		t.loops = append(t.loops, l)
		go l.run(t.runCtx)
		t.log.Info("Consumer started", "entity", loopLabel(e.topic, e.subID), "contract", e.ep.Contract.String())
	}
	t.mu.Unlock()
	return nil
}

// teardown closes everything and forgets it (a failed start, and the end of Stop).
func (t *Transport) teardown() {
	t.mu.Lock()
	t.started = false
	cancel := t.runCancel
	loops := t.loops
	senders := t.senders
	client := t.client
	notifier := t.notifier
	t.notifier = nil
	t.loops, t.senders, t.topics, t.client, t.admin = nil, map[string]*azservicebus.Sender{}, map[string]bool{}, nil, nil
	t.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	t.stopReplies()
	if notifier != nil {
		notifier.stop() // before the client closes: it deletes its subscription
	}
	ctx, done := context.WithTimeout(context.Background(), 10*time.Second)
	defer done()
	for _, l := range loops {
		<-l.done
		_ = l.receiver.Close(ctx)
	}
	for _, s := range senders {
		_ = s.Close(ctx)
	}
	if client != nil {
		_ = client.Close(ctx)
	}
}

// Stop stops taking deliveries, lets running handlers finish (bounded by the shutdown timeout and ctx), abandons the rest (their
// messages are delivered again) and closes. Idempotent.
func (t *Transport) Stop(ctx context.Context) error {
	t.mu.Lock()
	if !t.started && t.client == nil {
		t.mu.Unlock()
		return nil
	}
	t.stopping = true
	loops := append([]*loop(nil), t.loops...)
	timeout := t.settings.ShutdownTimeout
	t.mu.Unlock()
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	for _, l := range loops {
		l.stopReceiving() // no new deliveries; the links stay open so running handlers can still settle
	}
	drained := make(chan struct{})
	go func() {
		for _, l := range loops {
			<-l.done // after this no loop can add a handler, so the wait below sees every one
		}
		t.inflight.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(timeout):
		t.log.Warn("Shutdown timeout: handlers are still running; their messages will be delivered again")
	case <-ctx.Done():
	}
	t.teardown()
	return nil
}

// ---- provisioning ----------------------------------------------------------------------------------------------------------

// isDenied: the Go SDK has no error code for an authorization failure, so it is the management API's status or the AMQP condition in the text.
func isDenied(err error) bool {
	var re *azcore.ResponseError
	if errors.As(err, &re) && (re.StatusCode == 401 || re.StatusCode == 403) {
		return true
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "unauthorized-access") || strings.Contains(s, "unauthorizedaccess") || strings.Contains(s, "401") && strings.Contains(s, "unauthorized")
}

func isNotFound(err error) bool {
	var sbe *azservicebus.Error
	if errors.As(err, &sbe) && sbe.Code == azservicebus.CodeNotFound {
		return true
	}
	var re *azcore.ResponseError
	if errors.As(err, &re) && re.StatusCode == 404 {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), "amqp:not-found")
}

func isConflict(err error) bool {
	var re *azcore.ResponseError
	return errors.As(err, &re) && re.StatusCode == 409
}

func isCredentialFailure(err error) bool {
	n := fmt.Sprintf("%T", err)
	return strings.Contains(n, "azidentity") || strings.Contains(strings.ToLower(err.Error()), "credential")
}

// isUnreachable reports whether a failure says the namespace could not be reached right now (a startup may retry it).
func isUnreachable(err error) bool {
	if err == nil {
		return false
	}
	var sbe *azservicebus.Error
	if errors.As(err, &sbe) {
		return sbe.Code == azservicebus.CodeConnectionLost || sbe.Code == azservicebus.CodeTimeout
	}
	var ne net.Error
	var re *azcore.ResponseError
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &ne):
		return true
	case errors.As(err, &re):
		return re.StatusCode == 408 || re.StatusCode == 429 || re.StatusCode >= 500
	}
	return isCredentialFailure(err)
}

func (t *Transport) unauthorized(resource, action string, err error) error {
	// Not a missing resource: a ResourceMissingError is "not sent, safe to retry" and a missing role does not heal by retrying.
	return fmt.Errorf("%w: not authorized to %s '%s'. CreateIfMissing needs Manage rights; VerifyExisting needs Send and Listen (and Manage only to check topics through the management API). (%v)", polytransit.ErrPublishRejected, action, resource, err)
}

func (t *Transport) opCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, t.o.OperationTimeout)
}

// EnsureEventRoute creates (CreateIfMissing) or verifies (VerifyExisting, with the management API) the topic of an event contract.
// Idempotent.
func (t *Transport) EnsureEventRoute(ctx context.Context, contract polytransit.ContractIdentity) error {
	topic, err := TopicFor(contract.Name)
	if err != nil {
		return err
	}
	t.mu.Lock()
	adm, known, started := t.admin, t.topics[topic], t.client != nil
	t.mu.Unlock()
	if !started {
		return fmt.Errorf("%w: the transport is not started", polytransit.ErrTransportUnavailable)
	}
	if known {
		return nil
	}
	if adm != nil {
		c, cancel := t.opCtx(ctx)
		defer cancel()
		if t.o.ProvisioningMode == polytransit.CreateIfMissing {
			if _, err := adm.CreateTopic(c, topic, nil); err != nil {
				switch {
				case isConflict(err): // already exists
				case isDenied(err):
					return t.unauthorized(topic, "create", err)
				default:
					return err
				}
			} else {
				t.log.Info("Topology created", "topic", topic)
			}
		} else {
			resp, err := adm.GetTopic(c, topic, nil)
			switch {
			case err == nil && resp == nil, err != nil && isNotFound(err):
				return polytransit.NewResourceMissingError(topic, fmt.Sprintf("The Service Bus topic '%s' does not exist. Create it (and a subscription per consuming application), or set ProvisioningMode to CreateIfMissing.", topic), err)
			case err != nil && isDenied(err):
				// A Send-only identity cannot look at the topic through the management API; the publish itself will name a missing topic.
				t.log.Warn("Not authorized to check that the topic exists (Manage rights, or DisableManagementAPI); the first publish will report it if it is missing", "topic", topic)
			case err != nil:
				return err
			}
		}
	}
	t.mu.Lock()
	t.topics[topic] = true
	t.mu.Unlock()
	return nil
}

func (t *Transport) ensureSubscription(ctx context.Context, topic, sub string) error {
	c, cancel := t.opCtx(ctx)
	defer cancel()
	if t.o.ProvisioningMode == polytransit.CreateIfMissing {
		adm := t.admin
		if _, err := adm.CreateTopic(c, topic, nil); err != nil && !isConflict(err) {
			if isDenied(err) {
				return t.unauthorized(topic+"/"+sub, "create", err)
			}
			return err
		}
		lock := fmt.Sprintf("PT%dS", int(t.o.LockDuration.Seconds()))
		max := t.o.MaxDeliveryCount
		if _, err := adm.CreateSubscription(c, topic, sub, &admin.CreateSubscriptionOptions{Properties: &admin.SubscriptionProperties{LockDuration: &lock, MaxDeliveryCount: &max}}); err != nil {
			if isConflict(err) {
				return nil // never altered afterwards
			}
			if isDenied(err) {
				return t.unauthorized(topic+"/"+sub, "create", err)
			}
			return err
		}
		// The target rule replaces the default match-everything rule: untargeted events and redelivery copies addressed to this application only.
		name := TargetRuleName
		_, rerr := adm.CreateRule(c, topic, sub, &admin.CreateRuleOptions{Name: &name, Filter: &admin.SQLFilter{Expression: TargetFilter(t.app)}})
		if rerr == nil {
			if _, rerr = adm.DeleteRule(c, topic, sub, "$Default", nil); rerr != nil && isNotFound(rerr) {
				rerr = nil
			}
		}
		if rerr != nil {
			// Never leave a subscription we created without its rule: the next start would find it and, never altering it, keep it that way.
			_, _ = adm.DeleteSubscription(context.WithoutCancel(c), topic, sub, nil)
			return rerr
		}
		t.log.Info("Topology created", "subscription", topic+"/"+sub)
		return nil
	}
	// VerifyExisting: a read-only look at the subscription on the data plane (Listen is enough); nothing is created.
	probe, err := t.client.NewReceiverForSubscription(topic, sub, nil)
	if err != nil {
		return err
	}
	defer probe.Close(context.WithoutCancel(c))
	if _, err := probe.PeekMessages(c, 1, nil); err != nil {
		switch {
		case isNotFound(err):
			return polytransit.NewResourceMissingError(topic+"/"+sub, fmt.Sprintf("The Service Bus subscription '%s' on topic '%s' does not exist. Create it (with the '%s' rule from docs/azure-service-bus.md), or set ProvisioningMode to CreateIfMissing.", sub, topic, TargetRuleName), err)
		case isDenied(err):
			return t.unauthorized(topic+"/"+sub, "listen on", err)
		}
		return err
	}
	return nil
}

// ensureQueue creates (CreateIfMissing, needs Manage) or verifies (VerifyExisting, a read-only look needing Listen) the command queue of this
// application. It is never altered if it exists.
func (t *Transport) ensureQueue(ctx context.Context, queue string) error {
	c, cancel := t.opCtx(ctx)
	defer cancel()
	if t.o.ProvisioningMode == polytransit.CreateIfMissing {
		lock := fmt.Sprintf("PT%dS", int(t.o.LockDuration.Seconds()))
		max := t.o.MaxDeliveryCount
		if _, err := t.admin.CreateQueue(c, queue, &admin.CreateQueueOptions{Properties: &admin.QueueProperties{LockDuration: &lock, MaxDeliveryCount: &max}}); err != nil {
			if isConflict(err) {
				return nil
			}
			if isDenied(err) {
				return t.unauthorized(queue, "create", err)
			}
			return err
		}
		t.log.Info("Topology created", "queue", queue)
		return nil
	}
	probe, err := t.client.NewReceiverForQueue(queue, nil)
	if err != nil {
		return err
	}
	defer probe.Close(context.WithoutCancel(c))
	if _, err := probe.PeekMessages(c, 1, nil); err != nil {
		switch {
		case isNotFound(err):
			return polytransit.NewResourceMissingError(queue, fmt.Sprintf("The Service Bus queue '%s' does not exist. Create it, or set ProvisioningMode to CreateIfMissing.", queue), err)
		case isDenied(err):
			return t.unauthorized(queue, "listen on", err)
		}
		return err
	}
	return nil
}

// ---- publishing -------------------------------------------------------------------------------------------------------------

func senderKey(entity string, queue bool) string {
	if queue {
		return "q:" + entity
	}
	return "t:" + entity
}

func (t *Transport) sender(entity string, queue bool) (*azservicebus.Sender, error) {
	key := senderKey(entity, queue)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.client == nil {
		return nil, fmt.Errorf("%w: the transport is not started (or was stopped)", polytransit.ErrTransportUnavailable)
	}
	if s := t.senders[key]; s != nil {
		return s, nil
	}
	s, err := t.client.NewSender(entity, nil)
	if err != nil {
		return nil, err
	}
	t.senders[key] = s
	return s, nil
}

func (t *Transport) dropSender(entity string, queue bool) {
	key := senderKey(entity, queue)
	t.mu.Lock()
	s := t.senders[key]
	delete(t.senders, key)
	t.mu.Unlock()
	if s != nil {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.Close(c)
	}
}

// Publish sends an event to its contract's topic, or a command (msg.Endpoint set) to the queue of that endpoint, and returns once
// Service Bus has taken it. Errors wrap the neutral sentinels (polytransit.ClassifyPublishOutcome): a missing topic is
// *polytransit.ResourceMissingError (not sent), a missing command queue *polytransit.EndpointNotFoundError (unroutable), a timeout
// ErrPublishOutcomeUnknown.
func (t *Transport) Publish(ctx context.Context, msg polytransit.OutboundMessage) error {
	err := t.publish(ctx, msg)
	if err != nil && ctx.Err() == nil {
		if outcome, ok := polytransit.ClassifyPublishOutcome(err); ok {
			t.count(func(s *Stats) { s.PublishFailed[string(outcome)]++ })
		}
	}
	return err
}

func (t *Transport) publish(ctx context.Context, msg polytransit.OutboundMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	isCommand := msg.Endpoint != ""
	var topic string
	var err error
	if isCommand {
		topic, err = CommandQueueFor(msg.Endpoint, msg.Contract.Name)
	} else {
		topic, err = TopicFor(msg.Contract.Name)
	}
	if err != nil { // it can never be sent: refused at once, not retried as if a resource were missing
		return fmt.Errorf("%w: %v", polytransit.ErrPublishRejected, err)
	}
	s, err := t.sender(topic, isCommand)
	if err != nil {
		return err
	}
	props := make(map[string]any, len(msg.Headers))
	for k, v := range msg.Headers {
		props[k] = v
	}
	ct, id, corr := "application/json", msg.Headers[polytransit.HeaderMessageID], msg.Headers[polytransit.HeaderCorrelationID]
	m := &azservicebus.Message{Body: msg.Body, ContentType: &ct, MessageID: &id, ApplicationProperties: props}
	if corr != "" {
		m.CorrelationID = &corr
	}
	if msg.TTL > 0 {
		m.TimeToLive = &msg.TTL // Transient has no Service Bus meaning: always durable
	}
	c, cancel := t.opCtx(ctx)
	defer cancel()
	if err := s.SendMessage(c, m, nil); err != nil {
		return t.classifySend(ctx, topic, msg.Endpoint, err)
	}
	t.sendProblem.Store(0)
	t.count(func(s *Stats) { s.Published++ })
	return nil
}

// classifySend maps a failed send to the neutral outcomes; endpoint is set for a command (and topic is then its queue).
func (t *Transport) classifySend(ctx context.Context, topic, endpoint string, err error) error {
	if ctx.Err() != nil { // the caller's own cancellation is not a neutral outcome
		return ctx.Err()
	}
	text := strings.ToLower(err.Error())
	switch {
	case isNotFound(err):
		t.dropSender(topic, endpoint != "") // so a topic or queue created later is found
		if endpoint != "" {
			// A command to a queue that does not exist: reported, never dropped, never sent as an event, and never created (a typo is an error).
			return &polytransit.EndpointNotFoundError{Endpoint: endpoint, Message: fmt.Sprintf("Service Bus has no queue '%s': the endpoint '%s' does not exist for this contract (no worker of it has provisioned it), so the command was not sent.", topic, endpoint)}
		}
		return polytransit.NewResourceMissingError(topic, fmt.Sprintf("The Service Bus topic '%s' does not exist. Create it, or set ProvisioningMode to CreateIfMissing.", topic), err)
	case isDenied(err):
		return fmt.Errorf("%w: not authorized to send to '%s': %v", polytransit.ErrPublishRejected, topic, err)
	case strings.Contains(text, "message-size") || strings.Contains(text, "messagesizeexceeded") || strings.Contains(text, "entity-disabled"):
		return fmt.Errorf("%w: Service Bus refused the message for '%s': %v", polytransit.ErrPublishRejected, topic, err)
	case strings.Contains(text, "server-busy") || strings.Contains(text, "resource-limit-exceeded") || strings.Contains(text, "quota"):
		return fmt.Errorf("%w: Service Bus did not accept the message for '%s' (%v); try again later", polytransit.ErrTransportUnavailable, topic, err)
	case isCredentialFailure(err):
		return fmt.Errorf("%w: could not get a token to send to '%s' (%v); try again later", polytransit.ErrTransportUnavailable, topic, err)
	}
	t.sendProblem.Store(time.Now().UnixNano()) // a timeout or a communication problem: the message may or may not have been accepted
	return fmt.Errorf("%w: Service Bus did not confirm the message for '%s' (%v). It may or may not have been accepted", polytransit.ErrPublishOutcomeUnknown, topic, err)
}

// ---- consuming --------------------------------------------------------------------------------------------------------------

type loop struct {
	t        *Transport
	receiver *azservicebus.Receiver
	ep       polytransit.ConsumerEndpoint
	topic    string
	sub      string
	done     chan struct{}

	mu     sync.Mutex
	cancel context.CancelFunc
	halted bool
	stop   chan struct{} // closed by stopReceiving
}

func loopLabel(topic, sub string) string {
	if sub == "" {
		return topic
	}
	return topic + "/" + sub
}

func (l *loop) label() string { return loopLabel(l.topic, l.sub) }

// isEvent: an event consumer reads a subscription; a command consumer reads the queue of its endpoint.
func (l *loop) isEvent() bool { return l.sub != "" }

func (l *loop) stopReceiving() {
	l.mu.Lock()
	if !l.halted {
		l.halted = true
		close(l.stop)
	}
	if l.cancel != nil {
		l.cancel()
	}
	l.mu.Unlock()
}

func (l *loop) stopping() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.halted
}

func (l *loop) run(run context.Context) {
	defer close(l.done)
	t := l.t
	slots := make(chan struct{}, t.o.MaxConcurrentCalls)
	for !l.stopping() && run.Err() == nil {
		select { // wait for a free slot, then ask for as many messages as there are free slots
		case slots <- struct{}{}:
		case <-l.stop:
			return
		case <-run.Done():
			return
		}
		free := 1
		for free < cap(slots) {
			select {
			case slots <- struct{}{}:
				free++
				continue
			default:
			}
			break
		}
		rc, cancel := context.WithCancel(run)
		l.mu.Lock()
		if l.halted {
			l.mu.Unlock()
			cancel()
			return
		}
		l.cancel = cancel
		l.mu.Unlock()
		messages, err := l.receiver.ReceiveMessages(rc, free, nil)
		cancel()
		for i := len(messages); i < free; i++ {
			<-slots
		}
		if err != nil && len(messages) == 0 {
			if l.stopping() || run.Err() != nil {
				return
			}
			l.onError(err)
			select {
			case <-time.After(time.Second):
			case <-l.stop:
				return
			case <-run.Done():
				return
			}
			continue
		}
		t.recvProblem.Store(0)
		for _, m := range messages {
			t.inflight.Add(1)
			go func() {
				defer t.inflight.Done()
				defer func() { <-slots }()
				l.onMessage(run, m)
			}()
		}
	}
}

func (l *loop) onError(err error) {
	t := l.t
	t.recvProblem.Store(time.Now().UnixNano())
	if isNotFound(err) || isDenied(err) {
		t.receiverFailed.Store(true) // a deleted subscription or a lost role does not heal by itself: stay unhealthy
		t.log.Error("Cannot receive", "entity", l.label(), "error", err)
		return
	}
	t.log.Warn("Service Bus receive error", "entity", l.label(), "error", err)
}

func headersOf(props map[string]any) map[string]string {
	out := make(map[string]string, len(props))
	for k, v := range props {
		switch x := v.(type) {
		case nil:
		case string:
			out[k] = x
		case time.Time:
			out[k] = x.UTC().Format(time.RFC3339Nano)
		default:
			out[k] = fmt.Sprint(x)
		}
	}
	return out
}

func (l *loop) onMessage(run context.Context, m *azservicebus.ReceivedMessage) {
	t := l.t
	t.recvProblem.Store(0)
	headers := headersOf(m.ApplicationProperties)
	// A redelivery copy addressed to another application (the subscription rule normally keeps these out): not ours, drop our copy.
	target := headers[TargetApplicationProperty]
	delete(headers, TargetApplicationProperty) // routing only: never shown to the handler
	if l.isEvent() && target != "" && target != t.app {
		if err := l.settleCtx(func(c context.Context) error { return l.receiver.CompleteMessage(c, m, nil) }); err != nil {
			l.failed(m, err)
		}
		return
	}
	id := headers[polytransit.HeaderMessageID]
	if id == "" {
		id = m.MessageID
	}
	inbound := polytransit.InboundMessage{Body: m.Body, Headers: headers, MessageID: id}
	stopRenewal := l.renew(run, m)
	result := l.ep.Handler.Handle(run, inbound)
	stopRenewal()
	if err := l.settle(m, headers, result); err != nil {
		l.failed(m, err)
		return
	}
	d := string(result.Disposition)
	t.count(func(s *Stats) { s.Settled[d]++ }) // only a settlement the broker accepted
	switch result.Disposition {
	case polytransit.DispositionInvalid, polytransit.DispositionFault, polytransit.DispositionDiscard:
		if n, ok := l.ep.Handler.(polytransit.FailureNotifier); ok {
			n.NotifyFailure(run, inbound, result)
		}
	}
}

// failed is a delivery that could not be settled (including a lost lock or connection mid-flight): give it back, so the broker
// delivers it again.
func (l *loop) failed(m *azservicebus.ReceivedMessage, err error) {
	t := l.t
	var sbe *azservicebus.Error
	if errors.As(err, &sbe) && sbe.Code == azservicebus.CodeLockLost {
		t.count(func(s *Stats) { s.LockLost++ })
		t.log.Warn("The lock on a message was lost; it will be delivered again", "entity", l.label())
	} else {
		t.log.Error("Failed to settle a delivery; it will be delivered again", "entity", l.label(), "error", err)
	}
	if aerr := l.settleCtx(func(c context.Context) error { return l.receiver.AbandonMessage(c, m, nil) }); aerr != nil {
		t.log.Warn("Could not abandon a delivery (its lock is probably lost); the broker delivers it again", "entity", l.label())
	} else {
		t.count(func(s *Stats) { s.Abandoned++ })
	}
	// After the abandon, so a shutdown has already given the message back; pauses so a broken broker cannot cause a hot loop.
	if !l.stopping() {
		time.Sleep(time.Second)
	}
}

// settleCtx runs a broker operation bounded by the operation timeout, independent of shutdown (a running handler still settles).
func (l *loop) settleCtx(f func(context.Context) error) error {
	c, cancel := context.WithTimeout(context.Background(), l.t.o.OperationTimeout)
	defer cancel()
	return f(c)
}

// renew keeps the message's lock while the handler runs (the Go SDK does not), up to MaxLockRenewal; the returned func stops it.
func (l *loop) renew(run context.Context, m *azservicebus.ReceivedMessage) func() {
	stop := make(chan struct{})
	if m.LockedUntil == nil || l.t.o.MaxLockRenewal <= 0 {
		return func() {}
	}
	go func() {
		deadline := time.Now().Add(l.t.o.MaxLockRenewal)
		until := *m.LockedUntil
		for {
			wait := time.Until(until) / 2
			if wait < 500*time.Millisecond {
				wait = 500 * time.Millisecond
			}
			select {
			case <-stop:
				return
			case <-run.Done():
				return
			case <-time.After(wait):
			}
			if time.Now().After(deadline) {
				l.t.log.Warn("The lock on a message was not renewed any more (MaxLockRenewal); it may be delivered again", "entity", l.label())
				return
			}
			if err := l.settleCtx(func(c context.Context) error { return l.receiver.RenewMessageLock(c, m, nil) }); err != nil {
				l.t.log.Warn("Could not renew a message lock", "entity", l.label(), "error", err)
				return
			}
			if m.LockedUntil != nil {
				until = *m.LockedUntil
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(stop) }) }
}

func describe(reason string, pairs map[string]string) string {
	var b strings.Builder
	b.WriteString(reason)
	for _, k := range sortedKeys(pairs) {
		fmt.Fprintf(&b, "; %s=%s", k, pairs[k])
	}
	s := b.String()
	if len(s) > descriptionLimit {
		cut := descriptionLimit - 3
		for cut > 0 && !utf8.RuneStart(s[cut]) { // never split a multi-byte character
			cut--
		}
		s = s[:cut] + "..."
	}
	return s
}

func sortedKeys(m map[string]string) []string {
	return slices.Sorted(maps.Keys(m))
}

func (l *loop) settle(m *azservicebus.ReceivedMessage, headers map[string]string, r polytransit.InboundResult) error {
	t := l.t
	retry := t.settings.Retry
	switch r.Disposition {
	case polytransit.DispositionAck, polytransit.DispositionDiscard:
		return l.settleCtx(func(c context.Context) error { return l.receiver.CompleteMessage(c, m, nil) })
	case polytransit.DispositionRetry:
		// Wait in the broker, not here: a copy addressed to this application's subscription is scheduled for the delay, then the original is completed.
		failed := polytransit.RetryCount(headers) + 1
		reason := orDefault(r.Reason, "consumer failed")
		delay := time.Duration(retry.DelayMs(failed, randFloat())) * time.Millisecond
		if err := l.redeliver(m, headers, map[string]string{polytransit.HeaderRetryCount: fmt.Sprint(failed), polytransit.HeaderRetryReason: reason, polytransit.HeaderRetryStamp: polytransit.UTCNow()}, delay); err != nil {
			return err
		}
		return l.settleCtx(func(c context.Context) error { return l.receiver.CompleteMessage(c, m, nil) })
	case polytransit.DispositionDefer:
		// Look again later without spending an attempt: the same x-retry-count.
		delay := time.Duration(retry.DelayMs(max(1, polytransit.RetryCount(headers)), 0)) * time.Millisecond
		if delay <= 0 {
			delay = time.Second
		}
		if err := l.redeliver(m, headers, map[string]string{polytransit.HeaderRetryReason: orDefault(r.Reason, "deferred")}, delay); err != nil {
			return err
		}
		return l.settleCtx(func(c context.Context) error { return l.receiver.CompleteMessage(c, m, nil) })
	case polytransit.DispositionInvalid:
		errs, _ := json.Marshal(r.Errors)
		stamp := map[string]string{polytransit.HeaderInvalidErrors: string(errs), polytransit.HeaderInvalidStamp: polytransit.UTCNow(), polytransit.HeaderInvalidConsumer: t.app}
		reason := orDefault(r.Reason, "invalid message")
		if err := l.deadLetter(m, "invalid", describe(reason, stamp), stamp); err != nil {
			return err
		}
		t.log.Warn("Invalid message dead-lettered", "entity", l.label(), "reason", reason)
		return nil
	case polytransit.DispositionFault:
		stamp := map[string]string{polytransit.HeaderErrorStamp: polytransit.UTCNow(), polytransit.HeaderErrorConsumer: t.app}
		reason := orDefault(r.Reason, "consumer failed")
		if err := l.deadLetter(m, "fault", describe(reason, stamp), stamp); err != nil {
			return err
		}
		t.log.Error("Message dead-lettered after repeated consumer failures", "entity", l.label(), "reason", reason)
		return nil
	}
	return fmt.Errorf("unknown disposition %q", r.Disposition)
}

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

func (l *loop) deadLetter(m *azservicebus.ReceivedMessage, reason, description string, props map[string]string) error {
	modify := make(map[string]any, len(props))
	for k, v := range props {
		modify[k] = v
	}
	return l.settleCtx(func(c context.Context) error {
		return l.receiver.DeadLetterMessage(c, m, &azservicebus.DeadLetterOptions{Reason: &reason, ErrorDescription: &description, PropertiesToModify: modify})
	})
}

// redeliver sends a copy of the delivery, becoming visible after delay: an event copy to the topic, addressed to this application's
// subscription only (x-target-application), a command copy back onto the endpoint's own queue (no routing property).
func (l *loop) redeliver(orig *azservicebus.ReceivedMessage, headers, extra map[string]string, delay time.Duration) error {
	props := make(map[string]any, len(headers)+len(extra)+1)
	for k, v := range headers {
		props[k] = v
	}
	for k, v := range extra {
		props[k] = v
	}
	if l.isEvent() { // a command goes back onto its own queue, which belongs to one endpoint already
		props[TargetApplicationProperty] = l.t.app
	}
	// A fresh broker message id: a topic with duplicate detection would drop a copy that reused the original's. The PolyTransit id stays in x-message-id.
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	fresh := hex.EncodeToString(raw[:])
	cp := &azservicebus.Message{Body: orig.Body, ContentType: orig.ContentType, CorrelationID: orig.CorrelationID, MessageID: &fresh, ApplicationProperties: props}
	cp.TimeToLive = copyTTL(orig, time.Now())
	s, err := l.t.sender(l.topic, !l.isEvent())
	if err != nil {
		return err
	}
	return l.settleCtx(func(c context.Context) error {
		if delay <= 0 {
			return s.SendMessage(c, cp, nil)
		}
		_, err := s.ScheduleMessages(c, []*azservicebus.Message{cp}, time.Now().Add(delay), nil)
		return err
	})
}

func randFloat() float64 { return mrand.Float64() }

// copyTTL is the time to live of a retry copy: the copy expires when the original would have, not later. A message sent without a TTL reports TimeToLive 0 and
// ExpiresAt equal to its enqueue time on a real namespace, so only an explicit, positive TTL is carried over; otherwise the copy would expire at once and the
// retry would be silently lost (PT-957). Nil means "no TTL".
func copyTTL(orig *azservicebus.ReceivedMessage, now time.Time) *time.Duration {
	if orig.ExpiresAt == nil || orig.TimeToLive == nil || *orig.TimeToLive <= 0 {
		return nil
	}
	ttl := max(orig.ExpiresAt.Sub(now), time.Millisecond)
	return &ttl
}
