package awssnssqs

// Failed-message management on AWS SNS/SQS (docs/failed-messages-design.md, docs/aws-sns-sqs.md): the Go counterpart of the .NET
// AwsFailedMessageAdmin, the Python one and the TypeScript one.
//
// A queue's failed messages live in its parking queue <queue>__dlq: what PolyTransit parked (polytransit-parked-reason fault,
// invalid, unrecognized) and what SQS moved there itself at MaxReceiveCount (no reason). SQS has no peek, so inspecting receives
// the messages and gives them back at once: it is not strictly read-only, because each inspection raises SQS's
// ApproximateReceiveCount of the messages it shows (which is why that number is a diagnostic, never Attempts). A crash mid-call
// loses nothing: the messages reappear when the 30-second hold ends. Counts are SQS's approximations. Replay republishes each parked
// message to its source queue (never the topic: a topic would fan it out to every application) and deletes the parked copy only
// after the send succeeded; it is at-least-once and the inbox absorbs the duplicate an interrupted run can leave. Purge is not offered.
//
// Needs sqs:GetQueueUrl, sqs:ReceiveMessage, sqs:ChangeMessageVisibility (inspect), sqs:GetQueueAttributes (count), and for replay
// also sqs:DeleteMessage on the parking queue and sqs:SendMessage on the source queue.
//
// The replay loop guard compares each message's SentTimestamp with the start of the run on the local clock: keep the clock of the
// machine running the replay in sync (NTP).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

const holdSeconds = 30

var credentialCodes = set("InvalidClientTokenId", "SignatureDoesNotMatch", "ExpiredToken", "ExpiredTokenException", "UnrecognizedClientException", "InvalidSignatureException")

// InspectOptions bounds an inspection. Limit is 1 to 1000 (default 20); ShowPayload includes the body.
type InspectOptions struct {
	Limit       int
	ShowPayload bool
}

// ReplayOptions says what a replay run does. MessageIDs replays only those PolyTransit ids (empty: any parked messages); Limit is
// the most messages one run replays (1 to 1000, default 10) and is ignored when ids are named. DryRun lists what would be replayed
// and sends and deletes nothing (SQS has no peek, so the messages are received and released, which raises their receive count).
// MinInterval is the pause after each replayed message, to bound the rate.
type ReplayOptions struct {
	MessageIDs  []string
	Limit       int
	DryRun      bool
	MinInterval time.Duration
}

// ReplayReport is the outcome of a replay run. Failure is set when the run stopped early: treat that as a failed run. Unreplayable
// are ids left in the parking queue because they carry no readable polytransit-headers (an "unrecognized" message): replaying them
// would only park them again. Incomplete: more may remain than this run was allowed to take.
type ReplayReport struct {
	MessageIDs   []string
	Unreplayable []string
	Incomplete   bool
	Failure      string
	DryRun       bool
}

// sqsAPI is what the admin uses of the SQS client; *sqs.Client satisfies it, tests supply a fake.
type sqsAPI interface {
	GetQueueUrl(ctx context.Context, in *sqs.GetQueueUrlInput, o ...func(*sqs.Options)) (*sqs.GetQueueUrlOutput, error)
	ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, o ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	SendMessage(ctx context.Context, in *sqs.SendMessageInput, o ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
	DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, o ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	ChangeMessageVisibilityBatch(ctx context.Context, in *sqs.ChangeMessageVisibilityBatchInput, o ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error)
	GetQueueAttributes(ctx context.Context, in *sqs.GetQueueAttributesInput, o ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error)
}

// FailedMessageAdmin inspects, counts and replays the failed messages of SQS queues.
type FailedMessageAdmin struct {
	sqs     sqsAPI
	prefix  string
	timeout time.Duration
	audit   func(string)
}

// NewFailedMessageAdmin builds an admin from the transport's options (Region, ServiceURL, Credentials, NamePrefix, NoPrefix,
// OperationTimeout, MaxRetries). audit receives one line per replayed message and per stop; nil audits nothing.
func NewFailedMessageAdmin(ctx context.Context, o Options, audit func(string)) (*FailedMessageAdmin, error) {
	if o.Region == "" {
		o.Region = "us-east-1"
	}
	prefix := o.NamePrefix
	if o.NoPrefix {
		prefix = ""
	} else if prefix == "" {
		prefix = "pt-"
	}
	if err := validatePrefix(prefix); err != nil {
		return nil, fmt.Errorf("awssnssqs: %w", err)
	}
	if o.OperationTimeout < 0 {
		return nil, errors.New("awssnssqs: OperationTimeout must not be negative")
	}
	timeout := o.OperationTimeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	retries := o.MaxRetries
	switch {
	case retries == 0:
		retries = 3
	case retries < 0:
		retries = 0
	}
	opts := []func(*config.LoadOptions) error{config.WithRegion(o.Region), config.WithRetryMaxAttempts(retries + 1)}
	if o.Credentials != nil {
		opts = append(opts, config.WithCredentialsProvider(o.Credentials))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("awssnssqs: AWS configuration is not usable: %w", err)
	}
	client := sqs.NewFromConfig(cfg, func(x *sqs.Options) {
		if o.ServiceURL != "" {
			x.BaseEndpoint = aws.String(o.ServiceURL)
		}
	})
	return &FailedMessageAdmin{sqs: client, prefix: prefix, timeout: timeout, audit: audit}, nil
}

func (a *FailedMessageAdmin) say(line string) {
	if a.audit == nil {
		return
	}
	defer func() { _ = recover() }() // an audit sink that panics must not lose a replay that already happened
	a.audit(line)
}

func (a *FailedMessageAdmin) call(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, a.timeout)
}

// ---- errors ------------------------------------------------------------------------------------------------------------

// isRefused: access denied, but not a wrong or expired credential (that surfaces as itself).
func isRefused(err error) bool {
	return err != nil && isDenied(err) && !credentialCodes[codeOf(err)]
}

func isNoQueue(err error) bool { return err != nil && noQueueCodes[codeOf(err)] }

func refusal(capability polytransit.Capabilities, permission, queue string, inner error) error {
	return &polytransit.UnsupportedCapabilityError{Provider: Provider, Capability: capability,
		Detail: fmt.Sprintf("Not allowed to use '%s': the principal needs %s on it (%s).", queue, permission, codeOf(inner))}
}

func missingSource(queue string, inner error) error {
	return polytransit.NewResourceMissingError(queue, fmt.Sprintf("The SQS source queue '%s' does not exist, so there is nowhere to replay to; the parked messages are untouched. %v", queue, inner), inner)
}

func missingParking(queue string, inner error, subscription bool) error {
	if subscription {
		return polytransit.NewResourceMissingError(queue, fmt.Sprintf("The subscription dead-letter queue '%s' does not exist: SubscriptionDeadLetterQueue was never enabled for this queue, so messages SNS could not deliver are not captured at all (docs/aws-sns-sqs.md). %v", queue, inner), inner)
	}
	return polytransit.NewResourceMissingError(queue, fmt.Sprintf("The SQS parking queue '%s' does not exist, so it has no failed messages to show. %v", queue, inner), inner)
}

// ---- the record --------------------------------------------------------------------------------------------------------

func attribute(m sqstypes.Message, name string) string {
	if v, ok := m.MessageAttributes[name]; ok && v.StringValue != nil {
		return *v.StringValue
	}
	return ""
}

// parsedHeaders reads the polytransit-headers attribute as written (nil when it is missing or not a JSON object).
func parsedHeaders(m sqstypes.Message) map[string]string {
	raw := attribute(m, HeadersAttribute)
	if raw == "" {
		return nil
	}
	var parsed map[string]any
	if json.Unmarshal([]byte(raw), &parsed) != nil || parsed == nil {
		return nil
	}
	out := make(map[string]string, len(parsed))
	for k, v := range parsed {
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

// lowered is the headers with lower-cased keys, for lookups.
func lowered(h map[string]string) map[string]string {
	out := make(map[string]string, len(h))
	for k, v := range h {
		out[strings.ToLower(k)] = v
	}
	return out
}

// DescribeFailed maps one parked or redriven message to the normalized record. Nothing is invented: a value the message does not
// carry is nil. With subscription the message came from the subscription's dead-letter queue: SNS's ERROR_CODE and ERROR_MESSAGE
// are the reason and description when present (a real SNS sends neither), and the stage is publish-to-subscription.
func DescribeFailed(m sqstypes.Message, queue, consumer, address string, showPayload, subscription bool) polytransit.FailedMessageRecord {
	headers := lowered(parsedHeaders(m))
	var reason, description string
	if subscription {
		reason, description = attribute(m, "ERROR_CODE"), attribute(m, "ERROR_MESSAGE")
	} else {
		reason, description = attribute(m, ParkedReasonAttribute), attribute(m, ParkedDetailAttribute)
	}
	invalid := reason == "invalid"
	var stage polytransit.FailureStage
	switch {
	case subscription:
		stage = polytransit.StagePublishToSubscription
	case invalid:
		stage = polytransit.StageValidation
	case reason == "fault" || reason == "":
		stage = polytransit.StageConsumerProcessing // no reason: SQS moved it at MaxReceiveCount, which only a consumer that never finished can cause
	} // any other reason does not say where it failed
	stamp, who := polytransit.HeaderErrorStamp, polytransit.HeaderErrorConsumer
	if invalid {
		stamp, who = polytransit.HeaderInvalidStamp, polytransit.HeaderInvalidConsumer
	}
	consumerApp := headers[who]
	if subscription || (consumerApp == "" && (reason == "fault" || reason == "invalid")) {
		consumerApp = consumer
	}
	var parts []string
	if invalid {
		if d := polytransit.InvalidDiagnostics(headers[polytransit.HeaderInvalidErrors], showPayload); d != nil {
			parts = append(parts, *d)
		}
	}
	if receives, ok := m.Attributes["ApproximateReceiveCount"]; ok {
		parts = append(parts, fmt.Sprintf("sqs-approximate-receive-count=%s (includes inspections)", receives))
	}
	body := deref(m.Body)
	replays, _ := polytransit.ParseCount(headers[polytransit.HeaderReplayCount])
	id := headers[polytransit.HeaderMessageID]
	if id == "" {
		id = deref(m.MessageId)
	}
	rec := polytransit.FailedMessageRecord{
		MessageID: polytransit.Str(id), Contract: polytransit.Str(headers[polytransit.HeaderMessageType]), ContractVersion: polytransit.Str(headers[polytransit.HeaderContractVersion]),
		SourceApplication: polytransit.Str(headers[polytransit.HeaderSource]), ConsumerApplication: polytransit.Str(consumerApp),
		OriginalDestination: queue, Provider: Provider, NativeAddress: address,
		LastFailedAt: polytransit.UTCText(headers[stamp]), // a redriven message has none: SQS gives no move time
		Attempts:     nil,                                 // ApproximateReceiveCount counts every inspection too, so it is shown as a diagnostic instead
		NativeReason: polytransit.Str(reason), NativeDescription: polytransit.Str(description),
		Diagnostics: polytransit.Str(strings.Join(parts, "; ")), CorrelationID: polytransit.Str(headers[polytransit.HeaderCorrelationID]), CausationID: polytransit.Str(headers[polytransit.HeaderCausationID]),
		Traceparent: polytransit.Str(headers[polytransit.HeaderTraceparent]),
		ReplayCount: replays, LastReplayedAt: polytransit.UTCText(headers[polytransit.HeaderReplayedAt]), ReplayedFrom: polytransit.Str(headers[polytransit.HeaderReplayedFrom]),
		PayloadRetrievable: true, SizeBytes: len(body),
	}
	if stage != "" {
		rec.FailureStage = &stage
	}
	if showPayload {
		rec.Payload = &body
	}
	return rec
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// ReplayHeaders: the canonical identity, correlation, causation, trace and source are kept (every other header keeps its key as
// written); retry and failure state go, so the replay gets a full set of attempts; x-replay-* are added.
func ReplayHeaders(original map[string]string, replayedFrom string, now time.Time) map[string]string {
	dropped := map[string]bool{polytransit.HeaderRetryCount: true, polytransit.HeaderRetryReason: true, polytransit.HeaderRetryStamp: true,
		polytransit.HeaderReplayCount: true, polytransit.HeaderReplayedAt: true, polytransit.HeaderReplayedFrom: true}
	out := make(map[string]string, len(original)+3)
	for k, v := range original {
		key := strings.ToLower(k)
		if !dropped[key] && !strings.HasPrefix(key, "x-error-") && !strings.HasPrefix(key, "x-invalid-") {
			out[k] = v
		}
	}
	earlier, _ := polytransit.ParseCount(lowered(original)[polytransit.HeaderReplayCount])
	out[polytransit.HeaderReplayCount] = strconv.Itoa(earlier + 1)
	out[polytransit.HeaderReplayedAt] = now.UTC().Format("2006-01-02T15:04:05.000Z")
	out[polytransit.HeaderReplayedFrom] = replayedFrom
	return out
}

// ---- queues ------------------------------------------------------------------------------------------------------------

func (a *FailedMessageAdmin) eventQueue(contract, application string) (string, error) {
	if strings.TrimSpace(contract) == "" || strings.TrimSpace(application) == "" {
		return "", errors.New("contract and application are required")
	}
	return QueueFor(a.prefix, application, contract)
}

func (a *FailedMessageAdmin) commandQueue(endpoint, contract string) (string, error) {
	if strings.TrimSpace(endpoint) == "" || strings.TrimSpace(contract) == "" {
		return "", errors.New("endpoint and contract are required")
	}
	return CommandQueueFor(a.prefix, endpoint, contract)
}

func (a *FailedMessageAdmin) queueURL(ctx context.Context, name string, capability polytransit.Capabilities, subscription bool) (string, error) {
	c, cancel := a.call(ctx)
	defer cancel()
	out, err := a.sqs.GetQueueUrl(c, &sqs.GetQueueUrlInput{QueueName: aws.String(name)})
	switch {
	case isNoQueue(err):
		return "", missingParking(name, err, subscription)
	case isRefused(err):
		return "", refusal(capability, "sqs:GetQueueUrl", name, err)
	case err != nil:
		return "", err
	}
	return deref(out.QueueUrl), nil
}

// ---- inspect -----------------------------------------------------------------------------------------------------------

// InspectEvents lists the failed messages of application's queue for the event contract, in the order SQS returns them (not
// guaranteed). A list taken while another operator holds messages in flight can be incomplete: compare it with CountEvents.
func (a *FailedMessageAdmin) InspectEvents(ctx context.Context, contract, application string, o InspectOptions) ([]polytransit.FailedMessageRecord, error) {
	q, err := a.eventQueue(contract, application)
	if err != nil {
		return nil, err
	}
	return a.inspect(ctx, q, application, o, false)
}

// InspectCommands lists the failed commands of the queue of endpoint for contract.
func (a *FailedMessageAdmin) InspectCommands(ctx context.Context, endpoint, contract string, o InspectOptions) ([]polytransit.FailedMessageRecord, error) {
	q, err := a.commandQueue(endpoint, contract)
	if err != nil {
		return nil, err
	}
	return a.inspect(ctx, q, endpoint, o, false)
}

// InspectSubscriptionFailures lists the messages SNS could not deliver to application's queue for contract (the subscription's
// dead-letter queue <queue>__sdl), stage publish-to-subscription: a different place from the parking queue, which holds what the
// consumer failed. Replay is not offered for these: fix the cause (the queue, its policy, its key), then let the producer publish again.
func (a *FailedMessageAdmin) InspectSubscriptionFailures(ctx context.Context, contract, application string, o InspectOptions) ([]polytransit.FailedMessageRecord, error) {
	q, err := a.eventQueue(contract, application)
	if err != nil {
		return nil, err
	}
	return a.inspect(ctx, q, application, o, true)
}

func (a *FailedMessageAdmin) receive(ctx context.Context, url string, n int) (*sqs.ReceiveMessageOutput, error) {
	c, cancel := context.WithTimeout(ctx, a.timeout+2*time.Second)
	defer cancel()
	return a.sqs.ReceiveMessage(c, &sqs.ReceiveMessageInput{QueueUrl: aws.String(url), MaxNumberOfMessages: int32(n), WaitTimeSeconds: 1, VisibilityTimeout: holdSeconds,
		MessageSystemAttributeNames: []sqstypes.MessageSystemAttributeName{sqstypes.MessageSystemAttributeNameApproximateReceiveCount, sqstypes.MessageSystemAttributeNameSentTimestamp},
		MessageAttributeNames:       []string{"All"}})
}

func (a *FailedMessageAdmin) inspect(ctx context.Context, queue, consumer string, o InspectOptions, subscription bool) ([]polytransit.FailedMessageRecord, error) {
	limit := o.Limit
	if limit == 0 {
		limit = 20
	}
	if err := polytransit.CheckFailedMessageLimit(limit, "limit"); err != nil {
		return nil, err
	}
	parking := ParkingQueueFor(queue)
	if subscription {
		parking = SubscriptionDeadLetterQueueFor(queue)
	}
	url, err := a.queueURL(ctx, parking, polytransit.CapFailedMessageInspect, subscription)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var held []sqstypes.Message
	var result []polytransit.FailedMessageRecord
	defer func() { a.release(url, held) }()
	for idle := 0; len(result) < limit && idle < 2; {
		out, err := a.receive(ctx, url, min(10, limit-len(result)))
		switch {
		case isNoQueue(err):
			return nil, missingParking(parking, err, subscription)
		case isRefused(err):
			return nil, refusal(polytransit.CapFailedMessageInspect, "sqs:ReceiveMessage", parking, err)
		case err != nil:
			return nil, err
		}
		fresh := 0
		for _, m := range out.Messages {
			held = append(held, m)
			if seen[deref(m.MessageId)] {
				continue
			}
			seen[deref(m.MessageId)] = true
			fresh++
			result = append(result, DescribeFailed(m, queue, consumer, parking, o.ShowPayload, subscription))
		}
		if fresh == 0 {
			idle++
		} else {
			idle = 0
		}
	}
	return result, nil
}

// ---- count -------------------------------------------------------------------------------------------------------------

// CountEvents is an approximate count (SQS gives no exact one) of the parking queue of application's queue for contract.
func (a *FailedMessageAdmin) CountEvents(ctx context.Context, contract, application string) (polytransit.FailedMessageCount, error) {
	q, err := a.eventQueue(contract, application)
	if err != nil {
		return polytransit.FailedMessageCount{}, err
	}
	return a.count(ctx, q, false)
}

// CountCommands is an approximate count of the parking queue of the command queue of endpoint for contract.
func (a *FailedMessageAdmin) CountCommands(ctx context.Context, endpoint, contract string) (polytransit.FailedMessageCount, error) {
	q, err := a.commandQueue(endpoint, contract)
	if err != nil {
		return polytransit.FailedMessageCount{}, err
	}
	return a.count(ctx, q, false)
}

// CountSubscriptionFailures is an approximate count of the subscription's dead-letter queue (see InspectSubscriptionFailures).
func (a *FailedMessageAdmin) CountSubscriptionFailures(ctx context.Context, contract, application string) (polytransit.FailedMessageCount, error) {
	q, err := a.eventQueue(contract, application)
	if err != nil {
		return polytransit.FailedMessageCount{}, err
	}
	return a.count(ctx, q, true)
}

func (a *FailedMessageAdmin) count(ctx context.Context, queue string, subscription bool) (polytransit.FailedMessageCount, error) {
	none := polytransit.FailedMessageCount{}
	parking := ParkingQueueFor(queue)
	if subscription {
		parking = SubscriptionDeadLetterQueueFor(queue)
	}
	url, err := a.queueURL(ctx, parking, polytransit.CapFailedMessageCount, subscription)
	if err != nil {
		return none, err
	}
	c, cancel := a.call(ctx)
	defer cancel()
	names := []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameApproximateNumberOfMessages, sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible, sqstypes.QueueAttributeNameApproximateNumberOfMessagesDelayed}
	out, err := a.sqs.GetQueueAttributes(c, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(url), AttributeNames: names})
	switch {
	case isNoQueue(err):
		return none, missingParking(parking, err, subscription)
	case isRefused(err):
		return none, refusal(polytransit.CapFailedMessageCount, "sqs:GetQueueAttributes", parking, err)
	case err != nil:
		return none, err
	}
	total := 0
	for _, n := range names {
		v, _ := strconv.Atoi(out.Attributes[string(n)])
		total += v
	}
	return polytransit.FailedMessageCount{Count: total, Exact: false, Method: "sqs-approximate"}, nil
}

// ---- replay ------------------------------------------------------------------------------------------------------------

// ReplayEvents replays parked messages of application's queue for the event contract back into that queue (never the topic: a topic would fan them out to every application).
func (a *FailedMessageAdmin) ReplayEvents(ctx context.Context, contract, application string, o ReplayOptions) (ReplayReport, error) {
	q, err := a.eventQueue(contract, application)
	if err != nil {
		return ReplayReport{}, err
	}
	return a.replay(ctx, q, o)
}

// ReplayCommands replays parked commands of the queue of endpoint for contract back into that queue.
func (a *FailedMessageAdmin) ReplayCommands(ctx context.Context, endpoint, contract string, o ReplayOptions) (ReplayReport, error) {
	q, err := a.commandQueue(endpoint, contract)
	if err != nil {
		return ReplayReport{}, err
	}
	return a.replay(ctx, q, o)
}

func (a *FailedMessageAdmin) replay(ctx context.Context, queue string, o ReplayOptions) (ReplayReport, error) {
	var wanted map[string]bool
	if len(o.MessageIDs) > 0 {
		wanted = make(map[string]bool, len(o.MessageIDs))
		for _, id := range o.MessageIDs {
			wanted[id] = true
		}
	}
	limit := o.Limit
	switch {
	case wanted != nil:
		limit = len(wanted)
	case limit == 0:
		limit = 10
	}
	if err := polytransit.CheckFailedMessageLimit(limit, "limit (or the number of ids)"); err != nil {
		return ReplayReport{}, err
	}
	if o.MinInterval < 0 {
		return ReplayReport{}, errors.New("MinInterval must not be negative")
	}
	parking := ParkingQueueFor(queue)
	parkingURL, err := a.queueURL(ctx, parking, polytransit.CapFailedMessageReplay, false)
	if err != nil {
		return ReplayReport{}, err
	}
	sc, scancel := a.call(ctx)
	src, err := a.sqs.GetQueueUrl(sc, &sqs.GetQueueUrlInput{QueueName: aws.String(queue)})
	scancel()
	switch {
	case isNoQueue(err):
		return ReplayReport{}, missingSource(queue, err)
	case isRefused(err):
		return ReplayReport{}, refusal(polytransit.CapFailedMessageReplay, "sqs:GetQueueUrl", queue, err)
	case err != nil:
		return ReplayReport{}, err
	}
	sourceURL := deref(src.QueueUrl)

	var (
		replayed     = []string{}
		unreplayable = []string{}
		failure      string
		incomplete   bool
		seen         = map[string]bool{}
		held         []sqstypes.Message // received but not deleted (not selected, dry run, unreplayable, failed): released at the end
		unhandled    []sqstypes.Message // received in the current batch and not looked at yet: a refusal midway must not leave them hidden for the hold
		scanned      int
		started      = time.Now() // a message that fails again and is parked after the run began is not this run's to replay (it would loop)
	)
	runErr := func() error {
		for idle := 0; len(replayed) < limit && failure == "" && idle < 2; {
			if scanned >= polytransit.MaxFailedMessageLimit {
				incomplete = true
				break
			}
			n := 10
			if wanted == nil {
				n = min(10, limit-len(replayed))
			}
			out, err := a.receive(ctx, parkingURL, n)
			switch {
			case isNoQueue(err):
				return missingParking(parking, err, false)
			case isRefused(err):
				return refusal(polytransit.CapFailedMessageReplay, "sqs:ReceiveMessage", parking, err)
			case err != nil:
				return err
			}
			fresh := 0
			unhandled = append([]sqstypes.Message(nil), out.Messages...)
			for _, m := range out.Messages {
				unhandled = unhandled[1:]
				scanned++
				if seen[deref(m.MessageId)] {
					held = append(held, m)
					continue
				}
				seen[deref(m.MessageId)] = true
				fresh++
				if sent, err := strconv.ParseInt(m.Attributes["SentTimestamp"], 10, 64); err == nil && sent > started.UnixMilli() {
					held = append(held, m)
					continue
				}
				if o.MinInterval > 0 {
					a.renew(parkingURL, append([]sqstypes.Message{m}, unhandled...)) // the hold of this message and of the rest of the batch is renewed, so a long pause cannot expose them
				}
				headers := parsedHeaders(m)
				id := lowered(headers)[polytransit.HeaderMessageID]
				if id == "" {
					id = deref(m.MessageId)
				}
				if failure != "" || len(replayed) >= limit {
					held = append(held, m)
					incomplete = incomplete || wanted == nil
					continue
				}
				if wanted != nil && !wanted[id] {
					held = append(held, m)
					continue
				}
				if _, ok := lowered(headers)[polytransit.HeaderMessageID]; headers == nil || !ok || attribute(m, ParkedReasonAttribute) == "unrecognized" {
					held = append(held, m)
					unreplayable = append(unreplayable, id)
					a.say(fmt.Sprintf("replay skipped %s %s: not a PolyTransit message (no readable headers with x-message-id)", queue, id)) // the consumer would only park it again
					continue
				}
				if o.DryRun {
					held = append(held, m)
					replayed = append(replayed, id)
					a.say(fmt.Sprintf("replay dry-run %s %s", queue, id))
					continue
				}
				h, _ := json.Marshal(ReplayHeaders(headers, parking, time.Now()))
				c, cancel := a.call(ctx)
				_, sendErr := a.sqs.SendMessage(c, &sqs.SendMessageInput{QueueUrl: aws.String(sourceURL), MessageBody: m.Body,
					MessageAttributes: map[string]sqstypes.MessageAttributeValue{HeadersAttribute: sqsStringAttr(string(h))}})
				cancel()
				if sendErr != nil {
					held = append(held, m)
					switch {
					case isNoQueue(sendErr):
						return missingSource(queue, sendErr)
					case isRefused(sendErr):
						return refusal(polytransit.CapFailedMessageReplay, "sqs:SendMessage", queue, sendErr)
					}
					failure = fmt.Sprintf("The copy of %s was not accepted (%T: %v); the parked message stays and the replay stopped.", id, sendErr, sendErr)
					a.say(fmt.Sprintf("replay stopped %s %s: %s", queue, id, failure))
					continue
				}
				dc, dcancel := a.call(ctx)
				_, delErr := a.sqs.DeleteMessage(dc, &sqs.DeleteMessageInput{QueueUrl: aws.String(parkingURL), ReceiptHandle: m.ReceiptHandle})
				dcancel()
				if delErr != nil {
					// The copy is in the queue but the parked message could not be deleted: it reappears and a second run replays it again (a duplicate, which the inbox suppresses).
					failure = fmt.Sprintf("The copy of %s was accepted but the parked message could not be removed (%T); running the replay again replays it again.", id, delErr)
					a.say(fmt.Sprintf("replay stopped %s %s: %s", queue, id, failure))
					replayed = append(replayed, id)
					held = append(held, m)
					continue
				}
				replayed = append(replayed, id)
				a.say(fmt.Sprintf("replayed %s %s", queue, id))
				if o.MinInterval > 0 {
					select {
					case <-time.After(o.MinInterval):
					case <-ctx.Done():
					}
				}
			}
			if fresh == 0 {
				idle++
			} else {
				idle = 0
			}
		}
		return nil
	}()
	a.release(parkingURL, append(held, unhandled...))
	if runErr != nil {
		if len(replayed) == 0 || o.DryRun {
			return ReplayReport{}, runErr
		}
		// Some messages are already gone from the parking queue: the caller must learn which, so this is a report, not an error.
		failure = fmt.Sprintf("The replay stopped after %d message(s): %T: %v", len(replayed), runErr, runErr)
		a.say(fmt.Sprintf("replay stopped %s: %s", queue, failure))
	}
	if wanted == nil && len(replayed) >= limit && failure == "" {
		incomplete = true // the limit stopped the run: more may remain
	}
	return ReplayReport{MessageIDs: replayed, Unreplayable: unreplayable, Incomplete: incomplete, Failure: failure, DryRun: o.DryRun}, nil
}

// renew extends the hold of the given messages by another 30 seconds. A failure is harmless here: a message whose hold lapsed fails its own send or delete and the run reports it.
func (a *FailedMessageAdmin) renew(url string, msgs []sqstypes.Message) {
	a.changeVisibility(url, msgs, holdSeconds)
}

// release makes every message visible again at once. A failure here, or an entry the batch reports as failed because its hold already
// expired, is harmless: the visibility timeout frees the message within 30 seconds.
func (a *FailedMessageAdmin) release(url string, msgs []sqstypes.Message) {
	a.changeVisibility(url, msgs, 0)
}

func (a *FailedMessageAdmin) changeVisibility(url string, msgs []sqstypes.Message, seconds int32) {
	bg, cancel := context.WithTimeout(context.Background(), a.timeout)
	defer cancel()
	for i := 0; i < len(msgs); i += 10 {
		chunk := msgs[i:min(i+10, len(msgs))]
		entries := make([]sqstypes.ChangeMessageVisibilityBatchRequestEntry, len(chunk))
		for n, m := range chunk {
			entries[n] = sqstypes.ChangeMessageVisibilityBatchRequestEntry{Id: aws.String(strconv.Itoa(n)), ReceiptHandle: m.ReceiptHandle, VisibilityTimeout: seconds}
		}
		_, _ = a.sqs.ChangeMessageVisibilityBatch(bg, &sqs.ChangeMessageVisibilityBatchInput{QueueUrl: aws.String(url), Entries: entries})
	}
}
