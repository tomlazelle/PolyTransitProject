package awssnssqs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// Provider is the transport's name in diagnostics and in UnsupportedCapabilityError.
const Provider = "aws-sns-sqs"

const (
	MaxTopicLength = 256
	MaxQueueLength = 80
	// ParkingSuffix ends the name of a queue's parking queue (what the .NET adapter calls its dead-letter queue).
	ParkingSuffix = "__dlq"
	// SubscriptionDeadLetterSuffix ends the name of a queue's subscription dead-letter queue: where SNS puts what it could not deliver to the queue (docs/aws-sns-sqs.md).
	SubscriptionDeadLetterSuffix = "__sdl"
	// CommandSuffix ends the name of a command queue.
	CommandSuffix = "__cmd"
	Separator     = "__"
	// HeadersAttribute is the one message attribute that carries every header as a JSON object (AWS allows ten attributes per message).
	HeadersAttribute = "polytransit-headers"
	// ParkedReasonAttribute and ParkedDetailAttribute say why a message was moved to the parking queue.
	ParkedReasonAttribute = "polytransit-parked-reason"
	ParkedDetailAttribute = "polytransit-parked-detail"
	// ProblemWindow is how long after a connection problem the transport reports itself not ready.
	ProblemWindow = 10 * time.Second
)

var (
	validRE = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	escaper = strings.NewReplacer("_", "_u", ".", "_p", "/", "_s")

	deniedCodes    = set("AuthorizationError", "AccessDenied", "AccessDeniedException", "KMS.AccessDeniedException", "InvalidClientTokenId", "SignatureDoesNotMatch", "UnrecognizedClientException", "AuthorizationErrorException", "InvalidSecurity")
	refusedCodes   = set("InvalidParameter", "InvalidParameterValue", "ValidationError", "ValidationException", "EndpointDisabled", "KMSDisabled", "KMSInvalidState", "KMSNotFound", "InvalidParameterException")
	throttledCodes = set("Throttled", "ThrottledException", "Throttling", "ThrottlingException", "KMSThrottling", "RequestThrottled", "RequestLimitExceeded")
	expiredCodes   = set("ExpiredToken", "ExpiredTokenException", "RequestExpired", "RequestTimeout", "RequestTimeoutException")
	noQueueCodes   = set("AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist")
	noTopicCodes   = set("NotFound", "NotFoundException", "NotFoundError")
)

func set(v ...string) map[string]bool {
	m := make(map[string]bool, len(v))
	for _, s := range v {
		m[s] = true
	}
	return m
}

// Escape is the injective escape of a logical name: '_' becomes "_u", '.' becomes "_p", '/' becomes "_s". Two different names never collide.
func Escape(name string) string { return escaper.Replace(name) }

func validatePrefix(prefix string) error {
	if prefix != "" && (!validRE.MatchString(prefix) || strings.Contains(prefix, Separator)) {
		return errors.New("NamePrefix may contain only letters, digits, '-' and '_' (no two underscores in a row)")
	}
	return nil
}

func check(name string, limit int, logical, kind string) (string, error) {
	if len(name) > limit || !validRE.MatchString(name) {
		return "", fmt.Errorf("'%s' cannot be %s name here ('%s': letters, digits, '-' and '_' only after escaping, at most %d characters); shorten the name or the prefix", logical, kind, name, limit)
	}
	return name, nil
}

// TopicFor is the SNS topic of an event contract: <prefix><escaped contract>.
func TopicFor(prefix, contractName string) (string, error) {
	return check(prefix+Escape(contractName), MaxTopicLength, contractName, "an SNS topic")
}

// QueueFor is the SQS queue of an application for an event contract: <prefix><app>__<contract> (escaped).
func QueueFor(prefix, applicationName, contractName string) (string, error) {
	return check(prefix+Escape(applicationName)+Separator+Escape(contractName), MaxQueueLength-len(ParkingSuffix), applicationName+" / "+contractName, "an SQS queue (and its parking queue)")
}

// CommandQueueFor is the SQS queue of the commands of a contract for an endpoint: <prefix><endpoint>__<contract>__cmd (the .NET name; SNS is not involved).
func CommandQueueFor(prefix, endpoint, contractName string) (string, error) {
	return check(prefix+Escape(endpoint)+Separator+Escape(contractName)+CommandSuffix, MaxQueueLength-len(ParkingSuffix), endpoint+" / "+contractName, "an SQS command queue (and its parking queue)")
}

// ParkingQueueFor is the parking queue of a queue.
func ParkingQueueFor(queue string) string { return queue + ParkingSuffix }

// SubscriptionDeadLetterQueueFor is the subscription dead-letter queue of a queue.
func SubscriptionDeadLetterQueueFor(queue string) string { return queue + SubscriptionDeadLetterSuffix }

// Options configures the transport. Credentials come from the AWS SDK's usual chain (environment, shared config and AWS_PROFILE, SSO,
// container and instance roles) unless Credentials is set.
type Options struct {
	Region string // default us-east-1
	// ServiceURL points at an emulator such as LocalStack; leave empty for AWS.
	ServiceURL  string
	Credentials aws.CredentialsProvider
	// AccountID is the account that owns the topics; empty means the caller's (STS GetCallerIdentity, once).
	AccountID string
	// CommandQueueOwnerAccountID is the account that owns the command queues this application sends to, when it is not the caller's (that
	// queue's policy must allow sqs:GetQueueUrl and sqs:SendMessage to this identity).
	CommandQueueOwnerAccountID string
	// NamePrefix scopes every topic and queue to one environment and lets an IAM policy name arn:aws:sns:*:*:pt-*. Default "pt-"; NoPrefix for none.
	NamePrefix string
	NoPrefix   bool

	// ProvisioningMode: polytransit.VerifyExisting (the default) creates nothing and fails at startup naming anything missing;
	// polytransit.CreateIfMissing creates topics, queues and subscriptions (never altered afterwards).
	ProvisioningMode polytransit.ProvisioningMode
	// SkipTopicCheck skips the publisher's startup check that its topic exists (VerifyExisting; the check needs sns:GetTopicAttributes):
	// the first publish then reports a missing topic.
	SkipTopicCheck bool

	// MaxConcurrentCalls is how many messages one queue handles at once (default 1).
	MaxConcurrentCalls int
	// WaitTime is how long a receive long-polls (0-20 s, default 20 s; a negative value means short polling).
	WaitTime time.Duration
	// VisibilityTimeout is how long a received message stays invisible to other workers; on queues this transport creates it is also the
	// queue's default (default 60 s).
	VisibilityTimeout time.Duration
	// MaxVisibilityExtension is the longest a handler's visibility is extended (SQS has no lock renewal: it is pushed forward at half its
	// length); a handler running longer is delivered again. Default 30 minutes; a negative value turns extension off.
	MaxVisibilityExtension time.Duration
	// MaxReceiveCount is the receives before SQS moves a message to the parking queue, on queues this transport creates (infrastructure
	// failures; handler results are settled explicitly). Default 10.
	MaxReceiveCount int
	// MessageRetention is how long SQS keeps a message, on queues this transport creates (default 4 days).
	MessageRetention time.Duration
	// OperationTimeout bounds one AWS call; past it a publish's outcome is unknown (default 30 s).
	OperationTimeout time.Duration
	// MaxRetries is the SDK's retries of a call before the failure is reported (default 3; negative for none).
	MaxRetries int
	// NotificationQueue is the name of an existing queue, subscribed to the topic pt-polytransit_pcontracts with raw delivery, to listen on for
	// registry notifications (nothing is created). Without it every process creates its own queue <prefix><application>__contracts__<16 hex>
	// with its SNS subscription, deleted at stop (needs sqs:CreateQueue and sns:Subscribe), even under VerifyExisting.
	NotificationQueue string

	Logger *slog.Logger
}

// Stats are the counters the transport keeps (a copy; see Transport.Stats).
type Stats struct {
	Published          int64
	PublishFailed      map[string]int64 // by neutral outcome: not-sent, rejected, unknown
	Settled            map[string]int64 // by disposition
	Abandoned          int64            // deliveries released back to the queue after a failure or a shutdown
	Unrecognized       int64            // queue messages without PolyTransit headers, parked
	VisibilityExtended int64            // visibility timeouts pushed forward while a handler ran
}

// Transport carries events (and, over direct SQS queues, commands) over AWS SNS and SQS: one topic per event contract, one queue per consuming application and contract,
// the .NET adapter's names and wire format. Pass it as polytransit.Config.Transport; it serves one application.
type Transport struct {
	app string
	o   Options
	log *slog.Logger

	mu        sync.Mutex
	publishes []polytransit.ContractIdentity
	endpoints []polytransit.ConsumerEndpoint
	settings  polytransit.ConsumeSettings
	sns       *sns.Client
	sqs       *sqs.Client
	sts       *sts.Client
	caller    string
	topicARNs map[string]string
	cmdURLs   map[string]string // command queue name -> URL, cached after the first lookup
	loops     []*loop
	inflight  map[*delivery]struct{}
	started   bool
	stopping  bool
	runCtx    context.Context
	runCancel context.CancelFunc
	handlers  sync.WaitGroup

	replies replyState

	onNotify    func(ctx context.Context, body []byte)
	onReconnect func(ctx context.Context)
	notifier    *notifier

	sendProblem  atomic.Int64 // unix nanoseconds of the last publishing problem; 0 = none
	recvProblem  atomic.Int64 // the same for receiving: a success on one side never hides a failure on the other
	pollerFailed atomic.Bool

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
		return nil, errors.New("awssnssqs: applicationName is required")
	}
	if o.Region == "" {
		o.Region = "us-east-1"
	}
	if o.NoPrefix {
		o.NamePrefix = ""
	} else if o.NamePrefix == "" {
		o.NamePrefix = "pt-"
	}
	if err := validatePrefix(o.NamePrefix); err != nil {
		return nil, fmt.Errorf("awssnssqs: %w", err)
	}
	if o.MaxConcurrentCalls == 0 {
		o.MaxConcurrentCalls = 1
	}
	switch {
	case o.WaitTime == 0:
		o.WaitTime = 20 * time.Second
	case o.WaitTime < 0:
		o.WaitTime = 0
	case o.WaitTime < time.Second:
		o.WaitTime = time.Second // SQS counts whole seconds
	}
	if o.VisibilityTimeout == 0 {
		o.VisibilityTimeout = time.Minute
	}
	if o.MaxVisibilityExtension == 0 {
		o.MaxVisibilityExtension = 30 * time.Minute
	}
	if o.MaxReceiveCount == 0 {
		o.MaxReceiveCount = 10
	}
	if o.MessageRetention == 0 {
		o.MessageRetention = 4 * 24 * time.Hour
	}
	if o.OperationTimeout == 0 {
		o.OperationTimeout = 30 * time.Second
	}
	switch {
	case o.MaxRetries == 0:
		o.MaxRetries = 3
	case o.MaxRetries < 0:
		o.MaxRetries = 0
	}
	switch {
	case o.AccountID != "" && !regexp.MustCompile(`^\d{12}$`).MatchString(o.AccountID):
		return nil, errors.New("awssnssqs: AccountID must be a 12-digit AWS account id")
	case o.CommandQueueOwnerAccountID != "" && !regexp.MustCompile(`^\d{12}$`).MatchString(o.CommandQueueOwnerAccountID):
		return nil, errors.New("awssnssqs: CommandQueueOwnerAccountID must be a 12-digit AWS account id")
	case o.MaxConcurrentCalls < 1:
		return nil, errors.New("awssnssqs: MaxConcurrentCalls must be at least 1")
	case o.WaitTime > 20*time.Second:
		return nil, errors.New("awssnssqs: WaitTime must be between 0 and 20 seconds (SQS limit)")
	case o.VisibilityTimeout < time.Second || o.VisibilityTimeout > 12*time.Hour:
		return nil, errors.New("awssnssqs: VisibilityTimeout must be between 1 second and 12 hours (SQS limit)")
	case o.MaxReceiveCount < 1:
		return nil, errors.New("awssnssqs: MaxReceiveCount must be at least 1")
	case o.MessageRetention < time.Minute || o.MessageRetention > 14*24*time.Hour:
		return nil, errors.New("awssnssqs: MessageRetention must be between 1 minute and 14 days (SQS limit)")
	case o.OperationTimeout < 0:
		return nil, errors.New("awssnssqs: OperationTimeout must not be negative")
	}
	if o.NotificationQueue != "" {
		if _, err := check(o.NotificationQueue, MaxQueueLength, o.NotificationQueue, "an SQS queue"); err != nil {
			return nil, fmt.Errorf("awssnssqs: %w", err)
		}
	}
	log := o.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Transport{app: applicationName, o: o, log: log, topicARNs: map[string]string{}, cmdURLs: map[string]string{}, inflight: map[*delivery]struct{}{},
		stats: Stats{PublishFailed: map[string]int64{}, Settled: map[string]int64{}}}, nil
}

func (t *Transport) Provider() string { return Provider }

// EventDestination is the SNS topic an event of the contract is published to (polytransit.DestinationTransport).
func (t *Transport) EventDestination(contractName string) (string, error) {
	return TopicFor(t.o.NamePrefix, contractName)
}

// CommandDestination is the SQS queue a command of the contract for the endpoint is sent to.
func (t *Transport) CommandDestination(endpoint, contractName string) (string, error) {
	return CommandQueueFor(t.o.NamePrefix, endpoint, contractName)
}

func (t *Transport) Capabilities() polytransit.Capabilities {
	return polytransit.CapEvents | polytransit.CapConsuming | polytransit.CapCommands | polytransit.CapRequestReply | polytransit.CapEventRouteProvisioning | polytransit.CapNotifications | polytransit.CapCreatesResources | polytransit.CapPreprovisionedResources |
		polytransit.CapFailedMessageInspect | polytransit.CapFailedMessageCount | polytransit.CapFailedMessageReplay
}

// ApplicationName is the application this transport serves.
func (t *Transport) ApplicationName() string { return t.app }

// Stats returns a copy of the counters.
func (t *Transport) Stats() Stats {
	t.statMu.Lock()
	defer t.statMu.Unlock()
	s := t.stats
	s.PublishFailed, s.Settled = maps.Clone(t.stats.PublishFailed), maps.Clone(t.stats.Settled)
	return s
}

func (t *Transport) count(f func(*Stats)) {
	t.statMu.Lock()
	f(&t.stats)
	t.statMu.Unlock()
}

func (t *Transport) partition() string {
	switch {
	case strings.HasPrefix(t.o.Region, "cn-"):
		return "aws-cn"
	case strings.HasPrefix(t.o.Region, "us-gov-"):
		return "aws-us-gov"
	}
	return "aws"
}

// IsReady is false before Start, after Stop, when a poller has died, and for ten seconds after the last connection problem.
func (t *Transport) IsReady() bool {
	t.mu.Lock()
	ok := t.started && t.sns != nil && !t.stopping
	t.mu.Unlock()
	if !ok || t.pollerFailed.Load() {
		return false
	}
	for _, p := range []*atomic.Int64{&t.sendProblem, &t.recvProblem} {
		if at := p.Load(); at != 0 && time.Since(time.Unix(0, at)) <= ProblemWindow {
			return false
		}
	}
	return true
}

func (t *Transport) problem() { t.sendProblem.Store(time.Now().UnixNano()) }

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

// ---- errors -----------------------------------------------------------------------------------------------------------------

func codeOf(err error) string {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		return ae.ErrorCode()
	}
	return ""
}

func statusOf(err error) int {
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

// isAPIError: AWS answered (an error response), as opposed to a connection that failed.
func isAPIError(err error) bool {
	var ae smithy.APIError
	return errors.As(err, &ae) || statusOf(err) != 0
}

func isDenied(err error) bool {
	s := statusOf(err)
	return isAPIError(err) && (deniedCodes[codeOf(err)] || s == 401 || s == 403)
}

// isUnreachable reports whether a failure says AWS could not be reached right now (a startup may retry it).
func isUnreachable(err error) bool {
	if err == nil {
		return false
	}
	var ne net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ne) {
		return true // the SDK wraps connection failures in API-less operation errors: look at the network first
	}
	if isAPIError(err) {
		c := codeOf(err)
		return throttledCodes[c] || statusOf(err) >= 500 || c == "RequestCanceled"
	}
	s := err.Error()
	return strings.Contains(s, "failed to retrieve credentials") || strings.Contains(s, "connection refused") || strings.Contains(s, "no such host") || strings.Contains(s, "EOF")
}

func (t *Transport) unauthorized(resource, action string, err error) error {
	// Not a missing resource: a ResourceMissingError is "not sent, safe to retry" and a missing permission does not heal by retrying.
	return fmt.Errorf("%w: not authorized to %s '%s'. CreateIfMissing needs sns:CreateTopic, sqs:CreateQueue, sns:Subscribe and sqs:SetQueueAttributes; VerifyExisting needs sqs:GetQueueUrl, sqs:GetQueueAttributes, sns:GetTopicAttributes and sns:ListSubscriptionsByTopic (docs/aws-sns-sqs-go.md). (%v)", polytransit.ErrPublishRejected, action, resource, err)
}

func (t *Transport) opCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, t.o.OperationTimeout)
}

// ---- lifecycle --------------------------------------------------------------------------------------------------------------

// Start connects, verifies or creates the topics this application publishes to and the queues it consumes from, and starts consuming.
// A failure is a *polytransit.StartupError (Transient when AWS could not be reached) or a *polytransit.ResourceMissingError; nothing
// is left running after it.
func (t *Transport) Start(ctx context.Context) error {
	t.mu.Lock()
	if t.started {
		t.mu.Unlock()
		return nil
	}
	t.stopping = false
	t.pollerFailed.Store(false)
	t.sendProblem.Store(0)
	t.recvProblem.Store(0)
	t.mu.Unlock()
	if err := t.start(ctx); err != nil {
		t.teardown()
		var missing *polytransit.ResourceMissingError
		var startup *polytransit.StartupError
		var unsupported *polytransit.UnsupportedCapabilityError
		if errors.As(err, &missing) || errors.As(err, &startup) || errors.As(err, &unsupported) || errors.Is(err, polytransit.ErrPublishRejected) {
			return err
		}
		return &polytransit.StartupError{Message: "AWS SNS/SQS unavailable: " + err.Error(), Cause: err, Transient: isUnreachable(err) || errors.Is(err, polytransit.ErrTransportUnavailable)}
	}
	return nil
}

func (t *Transport) start(ctx context.Context) error {
	o := t.o
	opts := []func(*config.LoadOptions) error{config.WithRegion(o.Region), config.WithRetryMaxAttempts(o.MaxRetries + 1)}
	if o.Credentials != nil {
		opts = append(opts, config.WithCredentialsProvider(o.Credentials))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return &polytransit.StartupError{Message: "AWS configuration is not usable: " + err.Error(), Cause: err}
	}
	endpoint := func(set func(*string)) {
		if o.ServiceURL != "" {
			set(aws.String(o.ServiceURL))
		}
	}
	t.mu.Lock()
	t.sns = sns.NewFromConfig(cfg, func(x *sns.Options) { endpoint(func(u *string) { x.BaseEndpoint = u }) })
	t.sqs = sqs.NewFromConfig(cfg, func(x *sqs.Options) { endpoint(func(u *string) { x.BaseEndpoint = u }) })
	t.sts = sts.NewFromConfig(cfg, func(x *sts.Options) { endpoint(func(u *string) { x.BaseEndpoint = u }) })
	publishes := append([]polytransit.ContractIdentity(nil), t.publishes...)
	endpoints := append([]polytransit.ConsumerEndpoint(nil), t.endpoints...)
	t.mu.Unlock()
	for _, c := range publishes { // a publisher declares its topics when it starts
		if err := t.EnsureEventRoute(ctx, c); err != nil {
			return err
		}
	}
	type prepared struct {
		ep                  polytransit.ConsumerEndpoint
		queue, url, parkURL string
	}
	var ps []prepared
	for _, ep := range endpoints { // phase one verifies or creates every queue, so a missing one fails startup before any handler runs
		ensure := t.ensureQueues
		if ep.Command {
			ensure = t.ensureCommandQueues
		}
		queue, url, park, err := ensure(ctx, ep.Contract)
		if err != nil {
			return err
		}
		ps = append(ps, prepared{ep, queue, url, park})
	}
	t.mu.Lock()
	t.runCtx, t.runCancel = context.WithCancel(context.Background())
	t.started = true
	for _, p := range ps {
		l := &loop{t: t, sqs: t.sqs, ep: p.ep, queue: p.queue, url: p.url, parkURL: p.parkURL, done: make(chan struct{}), stop: make(chan struct{})}
		t.loops = append(t.loops, l)
		go l.run(t.runCtx)
		t.log.Info("Consumer started", "queue", p.queue, "contract", p.ep.Contract.String())
	}
	t.mu.Unlock()
	if err := t.startReplies(ctx); err != nil {
		return err
	}
	return t.startNotifications(ctx)
}

// teardown forgets every client (a failed start, and the end of Stop).
func (t *Transport) teardown() {
	t.stopReplies() // before the clients are forgotten: it deletes this process's reply queue
	t.mu.Lock()
	notifier := t.notifier
	t.notifier = nil
	t.mu.Unlock()
	if notifier != nil {
		notifier.stop() // before the clients are forgotten: it deletes its queue and subscription
	}
	t.mu.Lock()
	t.started = false
	cancel, loops := t.runCancel, t.loops
	t.loops, t.sns, t.sqs, t.sts, t.caller = nil, nil, nil, nil, ""
	t.topicARNs = map[string]string{}
	t.cmdURLs = map[string]string{}
	t.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	for _, l := range loops {
		<-l.done
	}
}

// Stop stops taking deliveries, lets running handlers finish (bounded by the shutdown timeout and ctx), gives the rest back to their queues
// (they are delivered again) and closes. Idempotent.
func (t *Transport) Stop(ctx context.Context) error {
	t.mu.Lock()
	if !t.started && t.sns == nil {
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
		l.stopReceiving() // ends a long poll in progress; a message that response held becomes visible again when its visibility timeout ends
	}
	drained := make(chan struct{})
	go func() {
		for _, l := range loops {
			<-l.done // after this no loop can add a handler, so the wait below sees every one
		}
		t.handlers.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(timeout):
		t.log.Warn("Shutdown timeout: handlers are still running; their messages are released to be delivered again")
		t.releaseInflight()
	case <-ctx.Done():
		t.releaseInflight()
	}
	t.teardown()
	return nil
}

func (t *Transport) releaseInflight() {
	t.mu.Lock()
	ds := make([]*delivery, 0, len(t.inflight))
	for d := range t.inflight {
		ds = append(ds, d)
	}
	t.mu.Unlock()
	for _, d := range ds {
		t.abandon(d)
	}
}

// ---- provisioning -----------------------------------------------------------------------------------------------------------

// callerAccount is the account of the credentials in use (STS, once): it owns the queues, whatever account owns the topics.
func (t *Transport) callerAccount(ctx context.Context) (string, error) {
	t.mu.Lock()
	acct, client := t.caller, t.sts
	t.mu.Unlock()
	if acct != "" {
		return acct, nil
	}
	if client == nil {
		return "", fmt.Errorf("%w: the transport is not started", polytransit.ErrTransportUnavailable)
	}
	c, cancel := t.opCtx(ctx)
	defer cancel()
	out, err := client.GetCallerIdentity(c, &sts.GetCallerIdentityInput{})
	if err != nil {
		return "", err
	}
	acct = aws.ToString(out.Account)
	t.mu.Lock()
	t.caller = acct
	t.mu.Unlock()
	return acct, nil
}

func (t *Transport) topicARN(ctx context.Context, topic string) (string, error) {
	acct := t.o.AccountID
	if acct == "" {
		var err error
		if acct, err = t.callerAccount(ctx); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("arn:%s:sns:%s:%s:%s", t.partition(), t.o.Region, acct, topic), nil
}

func (t *Transport) clients() (*sns.Client, *sqs.Client) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.sns, t.sqs
}

// wrapUnreachable turns "AWS could not be reached" into the not-sent error, so a startup retries it.
func wrapUnreachable(err error, what string) error {
	if isUnreachable(err) {
		return fmt.Errorf("%w: AWS could not be reached while preparing %s: %v", polytransit.ErrTransportUnavailable, what, err)
	}
	return err
}

// EnsureEventRoute creates (CreateIfMissing) or verifies (VerifyExisting, unless SkipTopicCheck) the SNS topic of an event contract. Idempotent.
func (t *Transport) EnsureEventRoute(ctx context.Context, contract polytransit.ContractIdentity) error {
	snsc, _ := t.clients()
	if snsc == nil {
		return fmt.Errorf("%w: the transport is not started", polytransit.ErrTransportUnavailable)
	}
	topic, err := TopicFor(t.o.NamePrefix, contract.Name)
	if err != nil {
		return err
	}
	t.mu.Lock()
	_, known := t.topicARNs[topic]
	t.mu.Unlock()
	if known {
		return nil
	}
	arn, err := t.ensureTopic(ctx, snsc, topic)
	if err != nil {
		var missing *polytransit.ResourceMissingError
		if errors.As(err, &missing) || errors.Is(err, polytransit.ErrPublishRejected) {
			return err
		}
		return wrapUnreachable(err, "topic '"+topic+"'")
	}
	t.mu.Lock()
	t.topicARNs[topic] = arn
	t.mu.Unlock()
	return nil
}

func (t *Transport) ensureTopic(ctx context.Context, snsc *sns.Client, topic string) (string, error) {
	c, cancel := t.opCtx(ctx)
	defer cancel()
	if t.o.ProvisioningMode == polytransit.CreateIfMissing {
		out, err := snsc.CreateTopic(c, &sns.CreateTopicInput{Name: aws.String(topic)}) // idempotent: returns the existing topic
		if err != nil {
			if isDenied(err) {
				return "", t.unauthorized(topic, "create", err)
			}
			return "", err
		}
		t.log.Info("Topology ensured", "topic", topic)
		return aws.ToString(out.TopicArn), nil
	}
	arn, err := t.topicARN(ctx, topic)
	if err != nil {
		return "", err
	}
	if !t.o.SkipTopicCheck {
		if _, err := snsc.GetTopicAttributes(c, &sns.GetTopicAttributesInput{TopicArn: aws.String(arn)}); err != nil {
			switch {
			case noTopicCodes[codeOf(err)]:
				return "", polytransit.NewResourceMissingError(topic, fmt.Sprintf("The SNS topic '%s' (%s) does not exist. Create it (and a queue and subscription per consuming application), or set ProvisioningMode to CreateIfMissing.", topic, arn), err)
			case isDenied(err):
				return "", t.unauthorized(topic, "check", err)
			}
			return "", err
		}
	}
	return arn, nil
}

// ensureQueues returns the queue, its URL and its parking queue's URL for one consumed event contract; created or verified according to the provisioning mode.
func (t *Transport) ensureQueues(ctx context.Context, contract polytransit.ContractIdentity) (queue, url, parkURL string, err error) {
	o := t.o
	topic, err := TopicFor(o.NamePrefix, contract.Name)
	if err != nil {
		return "", "", "", err
	}
	if queue, err = QueueFor(o.NamePrefix, t.app, contract.Name); err != nil {
		return "", "", "", err
	}
	snsc, sqsc := t.clients()
	if snsc == nil {
		return "", "", "", fmt.Errorf("%w: the transport is not started", polytransit.ErrTransportUnavailable)
	}
	parking := ParkingQueueFor(queue)
	fail := func(err error) (string, string, string, error) {
		var missing *polytransit.ResourceMissingError
		if errors.As(err, &missing) || errors.Is(err, polytransit.ErrPublishRejected) {
			return "", "", "", err
		}
		return "", "", "", wrapUnreachable(err, "the queue of '"+contract.Name+"'")
	}
	if o.ProvisioningMode == polytransit.CreateIfMissing {
		topicARN, err := func() (string, error) {
			c, cancel := t.opCtx(ctx)
			defer cancel()
			out, err := snsc.CreateTopic(c, &sns.CreateTopicInput{Name: aws.String(topic)})
			if err != nil {
				return "", err
			}
			return aws.ToString(out.TopicArn), nil
		}()
		if err != nil {
			if isDenied(err) {
				err = t.unauthorized(queue, "create", err)
			}
			return fail(err)
		}
		t.mu.Lock()
		t.topicARNs[topic] = topicARN
		t.mu.Unlock()
		parkURL, err = t.createQueue(ctx, sqsc, parking, map[string]string{"MessageRetentionPeriod": "1209600"}) // 14 days: time to look
		if err != nil {
			return fail(t.deny(err, queue, "create"))
		}
		parkARN, err := t.queueARN(ctx, sqsc, parkURL)
		if err != nil {
			return fail(t.deny(err, queue, "create"))
		}
		acct, err := t.callerAccount(ctx)
		if err != nil {
			return fail(err)
		}
		expected := fmt.Sprintf("arn:%s:sqs:%s:%s:%s", t.partition(), o.Region, acct, queue)
		redrive, _ := json.Marshal(map[string]any{"deadLetterTargetArn": parkARN, "maxReceiveCount": o.MaxReceiveCount})
		url, err = t.createQueue(ctx, sqsc, queue, map[string]string{
			"VisibilityTimeout": strconv.Itoa(int(o.VisibilityTimeout.Seconds())), "MessageRetentionPeriod": strconv.Itoa(int(o.MessageRetention.Seconds())),
			"RedrivePolicy": string(redrive), "Policy": queuePolicy(expected, topicARN),
		})
		if err != nil {
			return fail(t.deny(err, queue, "create"))
		}
		queueARN, err := t.queueARN(ctx, sqsc, url)
		if err != nil {
			return fail(t.deny(err, queue, "create"))
		}
		c, cancel := t.opCtx(ctx)
		defer cancel()
		// Subscribing again with the same settings returns the existing subscription.
		if _, err := snsc.Subscribe(c, &sns.SubscribeInput{TopicArn: aws.String(topicARN), Protocol: aws.String("sqs"), Endpoint: aws.String(queueARN),
			ReturnSubscriptionArn: true, Attributes: map[string]string{"RawMessageDelivery": "true"}}); err != nil {
			return fail(t.deny(err, queue, "create"))
		}
		t.log.Info("Topology ensured", "queue", queue, "topic", topic)
		return queue, url, parkURL, nil
	}
	// VerifyExisting: a read-only look; nothing is created.
	if url, err = t.queueURL(ctx, sqsc, queue, "queue"); err != nil {
		return fail(t.deny(err, queue, "check"))
	}
	if parkURL, err = t.queueURL(ctx, sqsc, parking, "parking queue"); err != nil {
		return fail(t.deny(err, queue, "check"))
	}
	queueARN, err := t.queueARN(ctx, sqsc, url)
	if err != nil {
		return fail(t.deny(err, queue, "check"))
	}
	topicARN, err := t.topicARN(ctx, topic)
	if err != nil {
		return fail(err)
	}
	if err := t.verifySubscription(ctx, snsc, topicARN, topic, queueARN, queue); err != nil {
		return fail(t.deny(err, queue, "check"))
	}
	t.mu.Lock()
	t.topicARNs[topic] = topicARN
	t.mu.Unlock()
	return queue, url, parkURL, nil
}

func (t *Transport) deny(err error, resource, action string) error {
	if isDenied(err) {
		return t.unauthorized(resource, action, err)
	}
	return err
}

func (t *Transport) createQueue(ctx context.Context, c *sqs.Client, name string, attrs map[string]string) (string, error) {
	oc, cancel := t.opCtx(ctx)
	defer cancel()
	out, err := c.CreateQueue(oc, &sqs.CreateQueueInput{QueueName: aws.String(name), Attributes: attrs})
	if err == nil {
		return aws.ToString(out.QueueUrl), nil
	}
	if code := codeOf(err); code != "QueueNameExists" && code != "QueueAlreadyExists" {
		return "", err
	}
	// Never altered afterwards: an existing queue with other settings is used as it is.
	t.log.Info("Queue already exists with other settings; using it as it is (its policy must allow the topic, or for a command queue the sending identity, to send to it; docs/aws-sns-sqs-go.md)", "queue", name)
	got, err := c.GetQueueUrl(oc, &sqs.GetQueueUrlInput{QueueName: aws.String(name)})
	if err != nil {
		return "", err
	}
	return aws.ToString(got.QueueUrl), nil
}

func (t *Transport) queueURL(ctx context.Context, c *sqs.Client, name, kind string) (string, error) {
	oc, cancel := t.opCtx(ctx)
	defer cancel()
	out, err := c.GetQueueUrl(oc, &sqs.GetQueueUrlInput{QueueName: aws.String(name)})
	if err != nil {
		if noQueueCodes[codeOf(err)] {
			return "", polytransit.NewResourceMissingError(name, fmt.Sprintf("The SQS %s '%s' does not exist. Create it (docs/aws-sns-sqs-go.md), or set ProvisioningMode to CreateIfMissing.", kind, name), err)
		}
		return "", err
	}
	return aws.ToString(out.QueueUrl), nil
}

func (t *Transport) queueARN(ctx context.Context, c *sqs.Client, url string) (string, error) {
	oc, cancel := t.opCtx(ctx)
	defer cancel()
	out, err := c.GetQueueAttributes(oc, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(url), AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
	if err != nil {
		return "", err
	}
	return out.Attributes[string(sqstypes.QueueAttributeNameQueueArn)], nil
}

func (t *Transport) verifySubscription(ctx context.Context, c *sns.Client, topicARN, topic, queueARN, queue string) error {
	oc, cancel := t.opCtx(ctx)
	defer cancel()
	var token *string
	for {
		page, err := c.ListSubscriptionsByTopic(oc, &sns.ListSubscriptionsByTopicInput{TopicArn: aws.String(topicARN), NextToken: token})
		if err != nil {
			if noTopicCodes[codeOf(err)] {
				return polytransit.NewResourceMissingError(topic, fmt.Sprintf("The SNS topic '%s' (%s) does not exist. Create it, or set ProvisioningMode to CreateIfMissing.", topic, topicARN), err)
			}
			return err
		}
		for _, s := range page.Subscriptions {
			if aws.ToString(s.Protocol) != "sqs" || aws.ToString(s.Endpoint) != queueARN {
				continue
			}
			attrs, err := c.GetSubscriptionAttributes(oc, &sns.GetSubscriptionAttributesInput{SubscriptionArn: s.SubscriptionArn})
			if err != nil {
				return err
			}
			if strings.EqualFold(attrs.Attributes["RawMessageDelivery"], "true") {
				return nil
			}
			return polytransit.NewResourceMissingError(queue, fmt.Sprintf("The SNS subscription of queue '%s' to topic '%s' does not use raw message delivery; PolyTransit needs RawMessageDelivery=true so the queue message is the canonical envelope.", queue, topic), nil)
		}
		if token = page.NextToken; token == nil {
			break
		}
	}
	return polytransit.NewResourceMissingError(queue, fmt.Sprintf("Queue '%s' is not subscribed to topic '%s'. Subscribe it with raw message delivery (docs/aws-sns-sqs-go.md), or set ProvisioningMode to CreateIfMissing.", queue, topic), nil)
}

func queuePolicy(queueARN, topicARN string) string {
	p, _ := json.Marshal(map[string]any{"Version": "2012-10-17", "Statement": []any{map[string]any{
		"Sid": "polytransit-sns-to-sqs", "Effect": "Allow", "Principal": map[string]any{"Service": "sns.amazonaws.com"}, "Action": "sqs:SendMessage", "Resource": queueARN,
		"Condition": map[string]any{"ArnEquals": map[string]any{"aws:SourceArn": topicARN}}}}})
	return string(p)
}

// ensureCommandQueues prepares the command queue of this application for a contract and its parking queue: no topic, no subscription,
// no SNS policy (a command never goes through SNS).
func (t *Transport) ensureCommandQueues(ctx context.Context, contract polytransit.ContractIdentity) (queue, url, parkURL string, err error) {
	o := t.o
	if queue, err = CommandQueueFor(o.NamePrefix, t.app, contract.Name); err != nil {
		return "", "", "", err
	}
	_, sqsc := t.clients()
	if sqsc == nil {
		return "", "", "", fmt.Errorf("%w: the transport is not started", polytransit.ErrTransportUnavailable)
	}
	parking := ParkingQueueFor(queue)
	fail := func(err error) (string, string, string, error) {
		var missing *polytransit.ResourceMissingError
		if errors.As(err, &missing) || errors.Is(err, polytransit.ErrPublishRejected) {
			return "", "", "", err
		}
		return "", "", "", wrapUnreachable(err, "the command queue of '"+contract.Name+"'")
	}
	if o.ProvisioningMode == polytransit.CreateIfMissing {
		if parkURL, err = t.createQueue(ctx, sqsc, parking, map[string]string{"MessageRetentionPeriod": "1209600"}); err != nil {
			return fail(t.deny(err, queue, "create"))
		}
		parkARN, err := t.queueARN(ctx, sqsc, parkURL)
		if err != nil {
			return fail(t.deny(err, queue, "create"))
		}
		redrive, _ := json.Marshal(map[string]any{"deadLetterTargetArn": parkARN, "maxReceiveCount": o.MaxReceiveCount})
		if url, err = t.createQueue(ctx, sqsc, queue, map[string]string{
			"VisibilityTimeout": strconv.Itoa(int(o.VisibilityTimeout.Seconds())), "MessageRetentionPeriod": strconv.Itoa(int(o.MessageRetention.Seconds())),
			"RedrivePolicy": string(redrive),
		}); err != nil {
			return fail(t.deny(err, queue, "create"))
		}
		t.log.Info("Topology ensured", "command-queue", queue)
		return queue, url, parkURL, nil
	}
	if url, err = t.queueURL(ctx, sqsc, queue, "command queue"); err != nil {
		return fail(t.deny(err, queue, "check"))
	}
	if parkURL, err = t.queueURL(ctx, sqsc, parking, "parking queue"); err != nil {
		return fail(t.deny(err, queue, "check"))
	}
	return queue, url, parkURL, nil
}

// sendCommand puts a command straight on its endpoint's SQS queue, never through SNS and never creating the queue: a queue that does not exist
// is *polytransit.EndpointNotFoundError (unroutable). Accepted by SQS is not handled by the consumer; delivery is at-least-once.
func (t *Transport) sendCommand(ctx context.Context, msg polytransit.OutboundMessage) error {
	endpoint := msg.Endpoint
	queue, err := CommandQueueFor(t.o.NamePrefix, endpoint, msg.Contract.Name)
	if err != nil { // no queue of that name can exist, so no such endpoint does
		return &polytransit.EndpointNotFoundError{Endpoint: endpoint, Message: err.Error()}
	}
	_, sqsc := t.clients()
	t.mu.Lock()
	started := t.started
	url, cached := t.cmdURLs[queue]
	t.mu.Unlock()
	if sqsc == nil || !started {
		return fmt.Errorf("%w: cannot publish: the transport is not started (or was stopped)", polytransit.ErrTransportUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	notFound := func(cause error) error {
		t.mu.Lock()
		delete(t.cmdURLs, queue) // a queue created later is found
		t.mu.Unlock()
		return &polytransit.EndpointNotFoundError{Endpoint: endpoint, Message: fmt.Sprintf("SQS has no queue '%s': the endpoint '%s' does not exist for this contract (no worker of it has provisioned it, or this identity may not see it), so the command was not sent. (%v)", queue, endpoint, cause)}
	}
	if !cached { // a failed lookup sent nothing: not "unknown"
		c, cancel := t.opCtx(ctx)
		in := &sqs.GetQueueUrlInput{QueueName: aws.String(queue)}
		if owner := t.o.CommandQueueOwnerAccountID; owner != "" {
			in.QueueOwnerAWSAccountId = aws.String(owner)
		}
		out, err := sqsc.GetQueueUrl(c, in)
		cancel()
		if err != nil {
			code, status := codeOf(err), statusOf(err)
			switch {
			case ctx.Err() != nil:
				return ctx.Err()
			case noQueueCodes[code]:
				return notFound(err)
			case isDenied(err):
				return fmt.Errorf("%w: not authorized to look up the command queue '%s': %v", polytransit.ErrPublishRejected, queue, err)
			case isAPIError(err) && status >= 400 && status < 500 && !throttledCodes[code] && !expiredCodes[code] && status != 408: // a definite answer, such as a malformed owner account
				return fmt.Errorf("%w: SQS refused the lookup of the command queue '%s': %v", polytransit.ErrPublishRejected, queue, err)
			}
			if isUnreachable(err) {
				t.problem()
			}
			return fmt.Errorf("%w: AWS could not look up the command queue '%s' (%v); nothing was sent", polytransit.ErrTransportUnavailable, queue, err)
		}
		url = aws.ToString(out.QueueUrl)
		t.mu.Lock()
		if t.started && t.sqs == sqsc { // not after a Stop and a new Start: that session may use other credentials or another account
			t.cmdURLs[queue] = url
		}
		t.mu.Unlock()
	}
	armed, err := t.armReply(ctx, msg) // a request of this process: its reply queue exists and is read before the request can be answered
	if err != nil {
		return err
	}
	headers, _ := json.Marshal(msg.Headers)
	c, cancel := t.opCtx(ctx)
	defer cancel()
	if _, err := sqsc.SendMessage(c, &sqs.SendMessageInput{QueueUrl: aws.String(url), MessageBody: aws.String(string(msg.Body)),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(headers))}}); err != nil {
		t.disarmReply(armed) // it never left: nothing can answer it
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if noQueueCodes[codeOf(err)] {
			return notFound(err)
		}
		return t.translate(queue, err, "SQS", "queue")
	}
	t.sendProblem.Store(0)
	t.count(func(s *Stats) { s.Published++ })
	return nil
}

// ---- publishing -------------------------------------------------------------------------------------------------------------

func stringAttr(v string) snstypes.MessageAttributeValue {
	return snstypes.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(v)}
}

func sqsStringAttr(v string) sqstypes.MessageAttributeValue {
	return sqstypes.MessageAttributeValue{DataType: aws.String("String"), StringValue: aws.String(v)}
}

// Publish sends an event to its contract's SNS topic and returns once SNS has taken it. Errors wrap the neutral sentinels
// (polytransit.ClassifyPublishOutcome): a missing topic is *polytransit.ResourceMissingError (not sent), a timeout or an unclear
// failure is ErrPublishOutcomeUnknown.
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
	if msg.Endpoint != "" {
		return t.sendCommand(ctx, msg)
	}
	snsc, _ := t.clients()
	t.mu.Lock()
	started := t.started
	t.mu.Unlock()
	if snsc == nil || !started {
		return fmt.Errorf("%w: cannot publish: the transport is not started (or was stopped)", polytransit.ErrTransportUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	topic, err := TopicFor(t.o.NamePrefix, msg.Contract.Name)
	if err != nil { // it can never be sent: refused at once, not retried as if a resource were missing
		return fmt.Errorf("%w: %v", polytransit.ErrPublishRejected, err)
	}
	t.mu.Lock()
	arn, ok := t.topicARNs[topic]
	t.mu.Unlock()
	if !ok {
		if arn, err = t.topicARN(ctx, topic); err != nil { // STS, once: nothing has been sent yet, so a failure here is "not sent"
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("%w: could not work out the ARN of topic '%s' (%v); nothing was sent", polytransit.ErrTransportUnavailable, topic, err)
		}
	}
	headers, _ := json.Marshal(msg.Headers)
	c, cancel := t.opCtx(ctx)
	defer cancel()
	if _, err := snsc.Publish(c, &sns.PublishInput{TopicArn: aws.String(arn), Message: aws.String(string(msg.Body)),
		MessageAttributes: map[string]snstypes.MessageAttributeValue{HeadersAttribute: stringAttr(string(headers))}}); err != nil {
		if ctx.Err() != nil { // the caller's own cancellation is not a neutral outcome
			return ctx.Err()
		}
		return t.translate(topic, err, "SNS", "topic")
	}
	t.sendProblem.Store(0)
	t.count(func(s *Stats) { s.Published++ }) // SNS's own MessageId is not the PolyTransit one (x-message-id in the headers), which consumers deduplicate on
	return nil
}

// translate puts an AWS failure into PolyTransit's publish-outcome vocabulary. A failure that leaves it unclear whether SNS took the message is unknown.
func (t *Transport) translate(topic string, err error, service, kind string) error {
	code, status := codeOf(err), statusOf(err)
	if isAPIError(err) {
		switch {
		case noTopicCodes[code] && service == "SNS":
			t.mu.Lock()
			delete(t.topicARNs, topic)
			t.mu.Unlock()
			return polytransit.NewResourceMissingError(topic, fmt.Sprintf("The SNS topic '%s' does not exist. Create it, or set ProvisioningMode to CreateIfMissing.", topic), err)
		case isDenied(err):
			return fmt.Errorf("%w: not authorized to publish to %s '%s': %v", polytransit.ErrPublishRejected, kind, topic, err)
		case refusedCodes[code]:
			return fmt.Errorf("%w: %s refused the message for %s '%s': %v", polytransit.ErrPublishRejected, service, kind, topic, err)
		case expiredCodes[code] || status == 408:
			return fmt.Errorf("%w: %s could not accept the message for %s '%s' (%v); expired credentials or a slow request: try again later", polytransit.ErrTransportUnavailable, service, kind, topic, err)
		case throttledCodes[code]: // transient: clears with the load
			return fmt.Errorf("%w: %s did not accept the message for %s '%s' (%v); try again later", polytransit.ErrTransportUnavailable, service, kind, topic, err)
		case status >= 400 && status < 500: // a definite answer: SNS did not take it
			return fmt.Errorf("%w: %s refused the message for %s '%s': %v", polytransit.ErrPublishRejected, service, kind, topic, err)
		}
	}
	if strings.Contains(err.Error(), "failed to retrieve credentials") {
		return fmt.Errorf("%w: could not get AWS credentials to send to %s '%s' (%v); try again later", polytransit.ErrTransportUnavailable, kind, topic, err)
	}
	t.problem() // a timeout, a connection failure or a server error: the message may or may not have been accepted
	return fmt.Errorf("%w: %s did not confirm the message for %s '%s' (%v). It may or may not have been accepted", polytransit.ErrPublishOutcomeUnknown, service, kind, topic, err)
}

// ---- consuming --------------------------------------------------------------------------------------------------------------

// delivery is one received message while its handler runs.
type delivery struct {
	sqs      *sqs.Client
	url      string
	msg      sqstypes.Message
	released atomic.Bool
}

type loop struct {
	t       *Transport
	sqs     *sqs.Client
	ep      polytransit.ConsumerEndpoint
	queue   string
	url     string
	parkURL string
	done    chan struct{}

	mu     sync.Mutex
	cancel context.CancelFunc
	halted bool
	stop   chan struct{}
}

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

// pause waits d, or until the transport stops.
func (l *loop) pause(d time.Duration) {
	select {
	case <-time.After(d):
	case <-l.stop:
	}
}

// run is one queue's poller. It lives until the transport stops: a failed receive is retried after a pause.
func (l *loop) run(run context.Context) {
	defer close(l.done)
	t, o := l.t, l.t.o
	waitSeconds := int32(o.WaitTime.Seconds())
	slots := make(chan struct{}, o.MaxConcurrentCalls)
	for !l.stopping() && run.Err() == nil {
		select { // wait for a free slot, then ask for as many messages as there are free slots (never more than can be handled now)
		case slots <- struct{}{}:
		case <-l.stop:
			return
		case <-run.Done():
			return
		}
		free := 1
		for free < cap(slots) && free < 10 {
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
		out, err := l.receive(rc, free)
		cancel()
		var batch []sqstypes.Message
		if err == nil {
			batch = out.Messages
		}
		for i := len(batch); i < free; i++ {
			<-slots
		}
		if err != nil {
			if l.stopping() || run.Err() != nil {
				return
			}
			t.recvProblem.Store(time.Now().UnixNano())
			if isDenied(err) || noQueueCodes[codeOf(err)] {
				t.pollerFailed.Store(true) // not a blip: the queue is gone or the permission revoked; ready again when a receive succeeds
				t.log.Error("Cannot receive", "queue", l.queue, "error", err)
			} else {
				t.log.Warn("Receiving from SQS failed; trying again shortly", "queue", l.queue, "error", err)
			}
			l.pause(2 * time.Second) // never a hot loop
			continue
		}
		if l.stopping() { // received as the stop began: give them back untouched rather than start new work
			for _, m := range batch {
				t.abandon(&delivery{sqs: l.sqs, url: l.url, msg: m})
			}
			return
		}
		t.recvProblem.Store(0)
		l.t.pollerFailed.Store(false)
		if len(batch) == 0 && waitSeconds == 0 {
			l.pause(time.Second) // short polling returns at once: never a tight request loop
		}
		for _, m := range batch {
			t.handlers.Add(1)
			go func() {
				defer t.handlers.Done()
				defer func() { <-slots }()
				l.onMessage(run, m)
			}()
		}
	}
}

func (l *loop) receive(ctx context.Context, n int) (*sqs.ReceiveMessageOutput, error) {
	o := l.t.o
	c, cancel := context.WithTimeout(ctx, o.WaitTime+o.OperationTimeout) // a receive long-polls: its timeout must outlast the wait
	defer cancel()
	return l.sqs.ReceiveMessage(c, &sqs.ReceiveMessageInput{
		QueueUrl: aws.String(l.url), MaxNumberOfMessages: int32(min(10, n)), WaitTimeSeconds: int32(o.WaitTime.Seconds()), VisibilityTimeout: int32(o.VisibilityTimeout.Seconds()),
		MessageAttributeNames: []string{"All"}, MessageSystemAttributeNames: []sqstypes.MessageSystemAttributeName{sqstypes.MessageSystemAttributeNameApproximateReceiveCount},
	})
}

func readHeaders(m sqstypes.Message) map[string]string {
	attr, ok := m.MessageAttributes[HeadersAttribute]
	if !ok || attr.StringValue == nil || *attr.StringValue == "" {
		return nil
	}
	var raw map[string]any
	if json.Unmarshal([]byte(*attr.StringValue), &raw) != nil || raw == nil {
		return nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		switch x := v.(type) {
		case nil:
		case string:
			out[k] = x
		default:
			out[k] = fmt.Sprint(x)
		}
	}
	return out
}

// bg runs an AWS call bounded by the operation timeout, independent of shutdown (a running handler still settles).
func (t *Transport) bg(f func(context.Context) error) error {
	c, cancel := context.WithTimeout(context.Background(), t.o.OperationTimeout)
	defer cancel()
	return f(c)
}

func (l *loop) onMessage(run context.Context, m sqstypes.Message) {
	t := l.t
	headers := readHeaders(m)
	if headers == nil || headers[polytransit.HeaderMessageID] == "" {
		// Not a PolyTransit message (raw delivery off, or someone wrote to the queue): never handled, never lost, never looped.
		t.count(func(s *Stats) { s.Unrecognized++ })
		t.log.Warn("SQS message has no PolyTransit headers; parking it", "queue", l.queue, "id", aws.ToString(m.MessageId))
		if err := l.park(m, nil, "unrecognized", "no polytransit-headers attribute (is RawMessageDelivery on?)"); err != nil {
			l.failed(&delivery{sqs: l.sqs, url: l.url, msg: m}, err)
		}
		return
	}
	d := &delivery{sqs: l.sqs, url: l.url, msg: m}
	t.mu.Lock()
	t.inflight[d] = struct{}{}
	t.mu.Unlock()
	finished := make(chan struct{})
	extended := make(chan struct{})
	extendCtx, stopExtend := context.WithCancel(context.Background())
	go func() { defer close(extended); l.extend(extendCtx, d, finished) }()
	end := func() {
		close(finished)
		stopExtend()
		<-extended
		t.mu.Lock()
		delete(t.inflight, d)
		t.mu.Unlock()
	}
	inbound := polytransit.InboundMessage{Body: []byte(aws.ToString(m.Body)), Headers: headers, MessageID: headers[polytransit.HeaderMessageID]}
	result := l.ep.Handler.Handle(run, inbound)
	if d.released.Load() { // the shutdown timeout gave this message back; another worker has it now
		end()
		return
	}
	err := l.settle(m, headers, result)
	end()
	if err != nil {
		l.failed(d, err)
		return
	}
	disp := string(result.Disposition)
	t.count(func(s *Stats) { s.Settled[disp]++ }) // only a settlement SQS accepted
	switch result.Disposition {
	case polytransit.DispositionInvalid, polytransit.DispositionFault, polytransit.DispositionDiscard:
		if n, ok := l.ep.Handler.(polytransit.FailureNotifier); ok {
			n.NotifyFailure(run, inbound, result)
		}
	}
}

// failed is a delivery that could not be settled (including a lost connection mid-flight): give it back, so SQS delivers it again, after a
// pause so a broken dependency cannot cause a hot redelivery loop.
func (l *loop) failed(d *delivery, err error) {
	l.t.log.Error("Failed to complete a delivery; it will be delivered again", "queue", l.queue, "error", err)
	if !d.released.Load() {
		l.t.abandon(d)
	}
	l.pause(time.Second)
}

// extend pushes the visibility forward at half its length while the handler runs (SQS has no lock renewal), up to MaxVisibilityExtension.
func (l *loop) extend(ctx context.Context, d *delivery, finished <-chan struct{}) {
	t, o := l.t, l.t.o
	if o.MaxVisibilityExtension < 0 {
		return
	}
	every := max(time.Second, o.VisibilityTimeout/2)
	startedAt := time.Now()
	for {
		select {
		case <-finished:
			return
		case <-time.After(every):
		}
		if d.released.Load() || time.Since(startedAt) >= o.MaxVisibilityExtension {
			return // the handler outlived the allowance: the message becomes visible and is delivered again
		}
		c, cancel := context.WithTimeout(ctx, o.OperationTimeout) // cancelled when the handler finishes: settling never waits for a slow extension
		_, err := d.sqs.ChangeMessageVisibility(c, &sqs.ChangeMessageVisibilityInput{QueueUrl: aws.String(d.url), ReceiptHandle: d.msg.ReceiptHandle, VisibilityTimeout: int32(o.VisibilityTimeout.Seconds())})
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			t.count(func(s *Stats) { s.VisibilityExtended++ })
			continue
		}
		switch codeOf(err) {
		case "ReceiptHandleIsInvalid", "MessageNotInflight", "InvalidParameterValue":
			t.log.Warn("The visibility of a message can no longer be extended (it was already released or deleted)", "queue", l.queue, "error", err)
			return
		}
		t.log.Warn("Could not extend the visibility of a message; trying again", "queue", l.queue, "error", err) // a throttle or a blip must not end the extension
	}
}

// abandon makes the message visible now, so another worker gets it now, not when the visibility timeout ends.
func (t *Transport) abandon(d *delivery) {
	d.released.Store(true)
	err := t.bg(func(c context.Context) error {
		_, err := d.sqs.ChangeMessageVisibility(c, &sqs.ChangeMessageVisibilityInput{QueueUrl: aws.String(d.url), ReceiptHandle: d.msg.ReceiptHandle, VisibilityTimeout: 0})
		return err
	})
	if err != nil {
		t.log.Info("Could not release a delivery (its visibility has probably ended); SQS delivers it again")
		return
	}
	t.count(func(s *Stats) { s.Abandoned++ })
}

func (l *loop) delete(m sqstypes.Message) error {
	return l.t.bg(func(c context.Context) error {
		_, err := l.sqs.DeleteMessage(c, &sqs.DeleteMessageInput{QueueUrl: aws.String(l.url), ReceiptHandle: m.ReceiptHandle})
		return err
	})
}

func (l *loop) settle(m sqstypes.Message, headers map[string]string, r polytransit.InboundResult) error {
	t := l.t
	retry := t.settings.Retry
	switch r.Disposition {
	case polytransit.DispositionAck, polytransit.DispositionDiscard:
		return l.delete(m)
	case polytransit.DispositionRetry:
		// Wait in SQS, not here: a copy with the new attempt count becomes visible after the delay, then the original is deleted.
		failed := polytransit.RetryCount(headers) + 1
		h := maps.Clone(headers)
		h[polytransit.HeaderRetryCount], h[polytransit.HeaderRetryReason], h[polytransit.HeaderRetryStamp] = strconv.Itoa(failed), orDefault(r.Reason, "consumer failed"), polytransit.UTCNow()
		if err := l.redeliver(m, h, time.Duration(retry.DelayMs(failed, 0))*time.Millisecond); err != nil {
			return err
		}
		return l.delete(m)
	case polytransit.DispositionDefer:
		// Look again later without spending an attempt: the same x-retry-count.
		delay := time.Duration(retry.DelayMs(max(1, polytransit.RetryCount(headers)), 0)) * time.Millisecond
		if delay <= 0 {
			delay = time.Second
		}
		h := maps.Clone(headers)
		h[polytransit.HeaderRetryReason] = orDefault(r.Reason, "deferred")
		if err := l.redeliver(m, h, delay); err != nil {
			return err
		}
		return l.delete(m)
	case polytransit.DispositionInvalid:
		errs, _ := json.Marshal(r.Errors)
		h := maps.Clone(headers)
		h[polytransit.HeaderInvalidErrors], h[polytransit.HeaderInvalidStamp], h[polytransit.HeaderInvalidConsumer] = string(errs), polytransit.UTCNow(), t.app
		if err := l.park(m, h, "invalid", orDefault(r.Reason, "invalid message")); err != nil {
			return err
		}
		t.log.Warn("Invalid message parked", "queue", l.queue, "reason", r.Reason)
		return nil
	case polytransit.DispositionFault:
		h := maps.Clone(headers)
		h[polytransit.HeaderErrorStamp], h[polytransit.HeaderErrorConsumer] = polytransit.UTCNow(), t.app
		if err := l.park(m, h, "fault", orDefault(r.Reason, "consumer failed")); err != nil {
			return err
		}
		t.log.Error("Message parked after repeated consumer failures", "queue", l.queue, "reason", r.Reason)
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

// redeliver sends a copy of the delivery that becomes visible after delay (SQS allows at most 15 minutes of delivery delay; a longer delay is shortened to it).
func (l *loop) redeliver(orig sqstypes.Message, headers map[string]string, delay time.Duration) error {
	h, _ := json.Marshal(headers)
	secs := int32(min(max(int((delay+time.Second-1)/time.Second), 0), 900))
	return l.t.bg(func(c context.Context) error {
		_, err := l.sqs.SendMessage(c, &sqs.SendMessageInput{QueueUrl: aws.String(l.url), MessageBody: orig.Body, DelaySeconds: secs,
			MessageAttributes: map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(h))}})
		return err
	})
}

// detail: SQS refuses an empty attribute and limits it: substitute a placeholder and cut (on a rune boundary).
func detail(text string) string {
	if strings.TrimSpace(text) == "" {
		return "(no detail)"
	}
	if len(text) <= 1024 {
		return text
	}
	cut := 1021
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	return text[:cut] + "..."
}

// park moves the message to the parking queue with the reason and diagnostics, then deletes it: written first, so a crash in between
// duplicates it rather than losing it.
func (l *loop) park(orig sqstypes.Message, headers map[string]string, reason, why string) error {
	attrs := map[string]sqstypes.MessageAttributeValue{ParkedReasonAttribute: sqsStringAttr(reason), ParkedDetailAttribute: sqsStringAttr(detail(why))}
	if len(headers) > 0 {
		h, _ := json.Marshal(headers)
		attrs[HeadersAttribute] = sqsStringAttr(string(h))
	} else if kept, ok := orig.MessageAttributes[HeadersAttribute]; ok && kept.StringValue != nil && *kept.StringValue != "" { // a foreign writer's binary or empty attribute is not carried over
		attrs[HeadersAttribute] = sqsStringAttr(*kept.StringValue)
	}
	if err := l.t.bg(func(c context.Context) error {
		_, err := l.sqs.SendMessage(c, &sqs.SendMessageInput{QueueUrl: aws.String(l.parkURL), MessageBody: orig.Body, MessageAttributes: attrs})
		return err
	}); err != nil {
		return err
	}
	return l.delete(orig)
}
