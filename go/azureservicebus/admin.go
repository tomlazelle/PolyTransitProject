package azureservicebus

// Failed-message management on Azure Service Bus (docs/failed-messages-design.md, docs/azure-service-bus.md): the Go counterpart of
// the .NET AzureFailedMessageAdmin, the Python one and the TypeScript one.
//
// Inspect and Count are read-only: they peek the dead-letter queue of a subscription (events: topic = contract, subscription =
// application) or of a command queue (<endpoint>/<contract>._command), so nothing is locked, redelivered or removed. Replay sends
// each selected message back to the topic (addressed to the failing application only) or the command queue and settles the
// dead-letter original only after the broker accepted the copy; it is at-least-once, and the preserved x-message-id lets the inbox
// absorb the duplicate an interrupted replay can leave. Purge is reserved and not offered.
//
// Receiving needs the Azure Service Bus Data Receiver role, replay also Data Sender, an exact count from the management API
// Manage rights. The Azure SDK for Go cannot open a transfer dead-letter queue: peeking and replaying it are refused with an
// UnsupportedCapabilityError; only its count (management API) is offered.

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
	"github.com/google/uuid"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

// MaxCountScan is the most messages a count scans when it has to peek (no management API).
const MaxCountScan = 10_000

const adminPage = 250

// replayPage is how many messages a replay locks at once: they are sent one by one and nothing renews their locks, so a small batch keeps every lock far inside the 60 s default.
const replayPage = 10

// DeadLetterSource says which dead-letter sub-queue to look at: the entity's dead-letter queue (consumer faults, invalid messages,
// max delivery count) or its transfer dead-letter queue (messages the broker could not forward).
type DeadLetterSource string

const (
	DeadLetter         DeadLetterSource = "deadLetter"
	TransferDeadLetter DeadLetterSource = "transferDeadLetter"
)

// InspectOptions bounds an inspection. Limit is 1 to 1000 (default 20); ShowPayload includes the body.
type InspectOptions struct {
	Limit       int
	ShowPayload bool
	Source      DeadLetterSource // default DeadLetter
}

// ReplayOptions says what a replay run does. MessageIDs replays only those PolyTransit ids (empty: the oldest messages); Limit is
// the most messages one run replays (1 to 1000, default 10) and is ignored when ids are named. Messages that are not selected are
// released, which raises the broker's delivery count of a dead-lettered message by one. DryRun lists what would be replayed and
// sends and settles nothing.
type ReplayOptions struct {
	MessageIDs []string
	Limit      int
	DryRun     bool
}

// ReplayReport is the outcome of a replay run. Failure is set when the run stopped early: treat that as a failed run. Incomplete:
// more messages remain than this run was allowed to take.
type ReplayReport struct {
	MessageIDs []string
	Incomplete bool
	Failure    string
	DryRun     bool
}

// receiverAPI, senderAPI and connection are the parts of the SDK the admin uses; the SDK's types satisfy the first two, tests supply fakes.
type receiverAPI interface {
	PeekMessages(ctx context.Context, n int, o *azservicebus.PeekMessagesOptions) ([]*azservicebus.ReceivedMessage, error)
	ReceiveMessages(ctx context.Context, n int, o *azservicebus.ReceiveMessagesOptions) ([]*azservicebus.ReceivedMessage, error)
	CompleteMessage(ctx context.Context, m *azservicebus.ReceivedMessage, o *azservicebus.CompleteMessageOptions) error
	AbandonMessage(ctx context.Context, m *azservicebus.ReceivedMessage, o *azservicebus.AbandonMessageOptions) error
	Close(ctx context.Context) error
}

type senderAPI interface {
	SendMessage(ctx context.Context, m *azservicebus.Message, o *azservicebus.SendMessageOptions) error
	Close(ctx context.Context) error
}

// connection is one client (fresh per operation: the SDK remembers the last peeked sequence number per receiver and the admin never wants to continue an earlier look).
type connection interface {
	deadLetterReceiver(topic, subscription string) (receiverAPI, error)
	sender(entity string) (senderAPI, error)
	// counts is the management API's dead-letter and transfer dead-letter counts; found is false when the entity does not exist.
	counts(ctx context.Context, topic, subscription string) (deadLetter, transfer int, found bool, err error)
	close(ctx context.Context)
}

// FailedMessageAdmin inspects, counts and replays the failed messages of Azure Service Bus entities. It holds no connection between operations.
type FailedMessageAdmin struct {
	open    func() (connection, error)
	useAPI  bool
	timeout time.Duration
	audit   func(string)
}

// NewFailedMessageAdmin builds an admin from the transport's options (connection, DisableManagementAPI, OperationTimeout). audit
// receives one line per replayed message and per replay stop (who and when are the host's to add); nil audits nothing. It connects to nothing.
func NewFailedMessageAdmin(o Options, audit func(string)) (*FailedMessageAdmin, error) {
	hasCS, hasNS := strings.TrimSpace(o.ConnectionString) != "", strings.TrimSpace(o.FullyQualifiedNamespace) != ""
	switch {
	case hasCS == hasNS:
		return nil, errors.New("azureservicebus: set either ConnectionString or FullyQualifiedNamespace with a Credential (exactly one)")
	case hasNS && o.Credential == nil:
		return nil, errors.New("azureservicebus: FullyQualifiedNamespace needs a Credential (for example azidentity.NewDefaultAzureCredential())")
	case hasCS && o.Credential != nil:
		return nil, errors.New("azureservicebus: Credential is only used with FullyQualifiedNamespace; do not set it together with ConnectionString")
	case o.OperationTimeout < 0:
		return nil, errors.New("azureservicebus: OperationTimeout must not be negative")
	}
	timeout := o.OperationTimeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	a := &FailedMessageAdmin{useAPI: !o.DisableManagementAPI, timeout: timeout, audit: audit}
	a.open = func() (connection, error) { return openConnection(o, a.useAPI) }
	return a, nil
}

type sdkConnection struct {
	client *azservicebus.Client
	admin  *admin.Client
}

func openConnection(o Options, useAPI bool) (connection, error) {
	var c sdkConnection
	var err error
	if o.ConnectionString != "" {
		if c.client, err = azservicebus.NewClientFromConnectionString(o.ConnectionString, nil); err != nil {
			return nil, err
		}
		if useAPI {
			if c.admin, err = admin.NewClientFromConnectionString(o.ConnectionString, nil); err != nil {
				return nil, err
			}
		}
		return &c, nil
	}
	if c.client, err = azservicebus.NewClient(o.FullyQualifiedNamespace, o.Credential, nil); err != nil {
		return nil, err
	}
	if useAPI {
		if c.admin, err = admin.NewClient(o.FullyQualifiedNamespace, o.Credential, nil); err != nil {
			return nil, err
		}
	}
	return &c, nil
}

func (c *sdkConnection) deadLetterReceiver(topic, subscription string) (receiverAPI, error) {
	opts := &azservicebus.ReceiverOptions{SubQueue: azservicebus.SubQueueDeadLetter, ReceiveMode: azservicebus.ReceiveModePeekLock}
	if subscription == "" {
		return c.client.NewReceiverForQueue(topic, opts)
	}
	return c.client.NewReceiverForSubscription(topic, subscription, opts)
}

func (c *sdkConnection) sender(entity string) (senderAPI, error) {
	return c.client.NewSender(entity, nil)
}

func (c *sdkConnection) counts(ctx context.Context, topic, subscription string) (int, int, bool, error) {
	if subscription == "" {
		r, err := c.admin.GetQueueRuntimeProperties(ctx, topic, nil)
		if err != nil || r == nil {
			return 0, 0, false, err
		}
		return int(r.DeadLetterMessageCount), int(r.TransferDeadLetterMessageCount), true, nil
	}
	r, err := c.admin.GetSubscriptionRuntimeProperties(ctx, topic, subscription, nil)
	if err != nil || r == nil {
		return 0, 0, false, err
	}
	return int(r.DeadLetterMessageCount), int(r.TransferDeadLetterMessageCount), true, nil
}

func (c *sdkConnection) close(ctx context.Context) { _ = c.client.Close(ctx) }

func (a *FailedMessageAdmin) say(line string) {
	if a.audit == nil {
		return
	}
	defer func() { _ = recover() }() // an audit sink that panics must not lose a replay that already happened
	a.audit(line)
}

// ---- errors ------------------------------------------------------------------------------------------------------------

// isBadCredential: a credential that is wrong or expired is not a missing role; it surfaces as itself so nobody goes looking for a role assignment that is not the problem.
func isBadCredential(err error) bool {
	s := strings.ToLower(err.Error())
	return isCredentialFailure(err) || strings.Contains(s, "invalidsignature") || strings.Contains(s, "expiredtoken") || strings.Contains(s, "invalid signature") || strings.Contains(s, "token has expired")
}

func isRefused(err error) bool { return err != nil && !isBadCredential(err) && isDenied(err) }

func refusal(capability polytransit.Capabilities, message string, inner error) error {
	return &polytransit.UnsupportedCapabilityError{Provider: Provider, Capability: capability, Detail: fmt.Sprintf("%s (%v)", message, inner)}
}

func missingEntity(entity string, inner error) error {
	return polytransit.NewResourceMissingError(entity, fmt.Sprintf("The Service Bus entity '%s' does not exist, so it has no failed messages to show. %v", entity, inner), inner)
}

func missingDestination(destination string, inner error) error {
	return polytransit.NewResourceMissingError(destination, fmt.Sprintf("The Service Bus destination '%s' does not exist, so there is nowhere to replay to; the dead-lettered messages are untouched. %v", destination, inner), inner)
}

func checkSource(source DeadLetterSource) error {
	if source != DeadLetter && source != TransferDeadLetter {
		return fmt.Errorf("source must be %q or %q, not %q", DeadLetter, TransferDeadLetter, source)
	}
	return nil
}

func refuseTransfer(capability polytransit.Capabilities) error {
	return &polytransit.UnsupportedCapabilityError{Provider: Provider, Capability: capability,
		Detail: "the Azure SDK for Go cannot open a transfer dead-letter queue; only its count (management API) is offered"}
}

// ---- the record --------------------------------------------------------------------------------------------------------

var describedKeys = regexp.MustCompile(`;\s*(x-invalid-errors|x-invalid-timestamp|x-invalid-consumer|x-error-timestamp|x-error-consumer)=`)

// pairsFromDescription reads what the Python adapter appends to the dead-letter description (`reason; key=value; key=value`).
func pairsFromDescription(description string) map[string]string {
	out := map[string]string{}
	marks := describedKeys.FindAllStringSubmatchIndex(description, -1)
	for i, m := range marks {
		end := len(description)
		if i+1 < len(marks) {
			end = marks[i+1][0]
		}
		out[description[m[2]:m[3]]] = description[m[1]:end]
	}
	return out
}

func idOf(m *azservicebus.ReceivedMessage) string {
	if id := headersOf(m.ApplicationProperties)[polytransit.HeaderMessageID]; id != "" {
		return id
	}
	return m.MessageID
}

func seqOf(m *azservicebus.ReceivedMessage) int64 {
	if m.SequenceNumber == nil {
		return 0
	}
	return *m.SequenceNumber
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func nativeAddress(entity string) string { return entity + "/$deadletterqueue" }

// DescribeFailed maps one dead-lettered message to the normalized record. Nothing is invented: a value the message does not carry is nil.
// Diagnostics the .NET, Go and TypeScript adapters write as properties and the Python adapter writes into the description are both read.
func DescribeFailed(m *azservicebus.ReceivedMessage, originalDestination, address string, showPayload bool) polytransit.FailedMessageRecord {
	props := headersOf(m.ApplicationProperties)
	described := pairsFromDescription(deref(m.DeadLetterErrorDescription))
	text := func(key string) string {
		if v, ok := props[key]; ok {
			return v
		}
		return described[key]
	}
	reason := deref(m.DeadLetterReason)
	invalid, fault := reason == "invalid", reason == "fault"
	var stage *polytransit.FailureStage
	switch {
	case invalid:
		s := polytransit.StageValidation
		stage = &s
	case fault:
		s := polytransit.StageConsumerProcessing
		stage = &s
	} // the broker's own reasons do not say where it failed
	stamp, consumer := polytransit.HeaderErrorStamp, polytransit.HeaderErrorConsumer
	if invalid {
		stamp, consumer = polytransit.HeaderInvalidStamp, polytransit.HeaderInvalidConsumer
	}
	var attempts *int
	if retry, ok := polytransit.ParseCount(text(polytransit.HeaderRetryCount)); (invalid || fault) && ok {
		n := retry + 1 // PolyTransit's own retries only explain its own dead-letters
		attempts = &n
	} else if m.DeliveryCount > 0 {
		n := int(m.DeliveryCount)
		attempts = &n
	}
	replays, _ := polytransit.ParseCount(props[polytransit.HeaderReplayCount])
	id := idOf(m)
	rec := polytransit.FailedMessageRecord{
		MessageID: polytransit.Str(id), Contract: polytransit.Str(props[polytransit.HeaderMessageType]), ContractVersion: polytransit.Str(props[polytransit.HeaderContractVersion]),
		SourceApplication: polytransit.Str(props[polytransit.HeaderSource]), ConsumerApplication: polytransit.Str(text(consumer)),
		OriginalDestination: originalDestination, FailureStage: stage, Provider: Provider, NativeAddress: address,
		FirstFailedAt: nil,                              // retries rewrite x-retry-timestamp, and Service Bus gives no first-failure time
		LastFailedAt:  polytransit.UTCText(text(stamp)), // the broker gives no dead-letter time
		Attempts:      attempts, NativeReason: polytransit.Str(reason), NativeDescription: polytransit.Str(deref(m.DeadLetterErrorDescription)),
		CorrelationID: polytransit.Str(props[polytransit.HeaderCorrelationID]), CausationID: polytransit.Str(props[polytransit.HeaderCausationID]), Traceparent: polytransit.Str(props[polytransit.HeaderTraceparent]),
		ReplayCount: replays, LastReplayedAt: polytransit.UTCText(props[polytransit.HeaderReplayedAt]), ReplayedFrom: polytransit.Str(props[polytransit.HeaderReplayedFrom]),
		PayloadRetrievable: true, SizeBytes: len(m.Body),
	}
	if invalid {
		rec.Diagnostics = polytransit.InvalidDiagnostics(text(polytransit.HeaderInvalidErrors), showPayload)
	}
	if showPayload {
		p := string(m.Body)
		rec.Payload = &p
	}
	return rec
}

// BuildCopy is the replacement of a dead-lettered message: the canonical id, correlation, causation and trace headers stay; failure,
// retry and routing headers go; x-replay-* are added; the broker message id is fresh (duplicate detection must not drop the copy);
// events carry x-target-application so only the failing application receives it.
func BuildCopy(original *azservicebus.ReceivedMessage, targetApplication, entity string, now time.Time) *azservicebus.Message {
	drop := map[string]bool{polytransit.HeaderRetryCount: true, polytransit.HeaderRetryReason: true, polytransit.HeaderRetryStamp: true,
		polytransit.HeaderReplayCount: true, "deadletterreason": true, "deadlettererrordescription": true, TargetApplicationProperty: true}
	props := map[string]any{}
	earlier := 0
	for k, v := range headersOf(original.ApplicationProperties) {
		key := strings.ToLower(k)
		if key == polytransit.HeaderReplayCount {
			earlier, _ = polytransit.ParseCount(v)
		}
		if !drop[key] && !strings.HasPrefix(key, "x-error-") && !strings.HasPrefix(key, "x-invalid-") {
			props[k] = v
		}
	}
	if targetApplication != "" {
		props[TargetApplicationProperty] = targetApplication
	}
	props[polytransit.HeaderReplayCount] = fmt.Sprint(earlier + 1)
	props[polytransit.HeaderReplayedAt] = now.UTC().Format("2006-01-02T15:04:05.000Z")
	props[polytransit.HeaderReplayedFrom] = nativeAddress(entity)
	id := strings.ReplaceAll(uuid.NewString(), "-", "")
	return &azservicebus.Message{Body: original.Body, ContentType: original.ContentType, MessageID: &id, CorrelationID: original.CorrelationID, ApplicationProperties: props}
}

// ---- inspect -----------------------------------------------------------------------------------------------------------

// InspectEvents lists the failed messages of application's subscription to the event contract, oldest first.
func (a *FailedMessageAdmin) InspectEvents(ctx context.Context, contract, application string, o InspectOptions) ([]polytransit.FailedMessageRecord, error) {
	topic, err := TopicFor(contract)
	if err != nil {
		return nil, err
	}
	sub, err := SubscriptionFor(application)
	if err != nil {
		return nil, err
	}
	return a.peek(ctx, topic, sub, topic+"/Subscriptions/"+sub, o)
}

// InspectCommands lists the failed messages of the command queue of endpoint for contract, oldest first.
func (a *FailedMessageAdmin) InspectCommands(ctx context.Context, endpoint, contract string, o InspectOptions) ([]polytransit.FailedMessageRecord, error) {
	queue, err := CommandQueueFor(endpoint, contract)
	if err != nil {
		return nil, err
	}
	return a.peek(ctx, queue, "", queue, o)
}

func (a *FailedMessageAdmin) peek(ctx context.Context, topic, subscription, entity string, o InspectOptions) ([]polytransit.FailedMessageRecord, error) {
	limit := o.Limit
	if limit == 0 {
		limit = 20
	}
	if err := polytransit.CheckFailedMessageLimit(limit, "limit"); err != nil {
		return nil, err
	}
	source := o.Source
	if source == "" {
		source = DeadLetter
	}
	if err := checkSource(source); err != nil {
		return nil, err
	}
	if source == TransferDeadLetter {
		return nil, refuseTransfer(polytransit.CapFailedMessageInspect)
	}
	conn, err := a.open()
	if err != nil {
		return nil, err
	}
	defer conn.close(context.Background())
	receiver, err := conn.deadLetterReceiver(topic, subscription)
	if err != nil {
		return nil, a.mapInspect(err, entity)
	}
	defer receiver.Close(context.Background())
	var records []polytransit.FailedMessageRecord
	for len(records) < limit {
		c, cancel := context.WithTimeout(ctx, a.timeout)
		batch, err := receiver.PeekMessages(c, min(adminPage, limit-len(records)), nil)
		cancel()
		if err != nil {
			return nil, a.mapInspect(err, entity)
		}
		if len(batch) == 0 {
			break
		}
		for _, m := range batch {
			records = append(records, DescribeFailed(m, entity, nativeAddress(entity), o.ShowPayload))
		}
	}
	return records, nil
}

func (a *FailedMessageAdmin) mapInspect(err error, entity string) error {
	switch {
	case isRefused(err):
		return refusal(polytransit.CapFailedMessageInspect, "Inspecting needs receive rights (the Azure Service Bus Data Receiver role) on the entity.", err)
	case isNotFound(err):
		return missingEntity(entity, err)
	}
	return err
}

// ---- count -------------------------------------------------------------------------------------------------------------

// CountEvents says how many failed messages application's subscription to contract holds: exact from the management API, else counted by peeking.
func (a *FailedMessageAdmin) CountEvents(ctx context.Context, contract, application string, source DeadLetterSource) (polytransit.FailedMessageCount, error) {
	topic, err := TopicFor(contract)
	if err != nil {
		return polytransit.FailedMessageCount{}, err
	}
	sub, err := SubscriptionFor(application)
	if err != nil {
		return polytransit.FailedMessageCount{}, err
	}
	return a.count(ctx, topic, sub, topic+"/Subscriptions/"+sub, source)
}

// CountCommands says how many failed messages the command queue of endpoint for contract holds.
func (a *FailedMessageAdmin) CountCommands(ctx context.Context, endpoint, contract string, source DeadLetterSource) (polytransit.FailedMessageCount, error) {
	queue, err := CommandQueueFor(endpoint, contract)
	if err != nil {
		return polytransit.FailedMessageCount{}, err
	}
	return a.count(ctx, queue, "", queue, source)
}

func (a *FailedMessageAdmin) count(ctx context.Context, topic, subscription, entity string, source DeadLetterSource) (polytransit.FailedMessageCount, error) {
	none := polytransit.FailedMessageCount{}
	if source == "" {
		source = DeadLetter
	}
	if err := checkSource(source); err != nil {
		return none, err
	}
	conn, err := a.open()
	if err != nil {
		return none, err
	}
	defer conn.close(context.Background())
	if a.useAPI {
		c, cancel := context.WithTimeout(ctx, a.timeout)
		dead, transfer, found, err := conn.counts(c, topic, subscription)
		cancel()
		switch {
		case err != nil && isRefused(err):
			return none, refusal(polytransit.CapFailedMessageCount, "Counting with the management API needs Manage rights on the namespace; set DisableManagementAPI to count by peeking.", err)
		case err != nil && isNotFound(err), err == nil && !found:
			return none, missingEntity(entity, errors.New("not found"))
		case err != nil:
			return none, err
		}
		n := dead
		if source == TransferDeadLetter {
			n = transfer
		}
		return polytransit.FailedMessageCount{Count: n, Exact: true, Method: "management-api"}, nil
	}
	if source == TransferDeadLetter {
		return none, refuseTransfer(polytransit.CapFailedMessageCount)
	}
	receiver, err := conn.deadLetterReceiver(topic, subscription)
	if err != nil {
		return none, a.mapCount(err, entity)
	}
	defer receiver.Close(context.Background())
	total := 0
	for total < MaxCountScan {
		c, cancel := context.WithTimeout(ctx, a.timeout)
		batch, err := receiver.PeekMessages(c, min(adminPage, MaxCountScan-total), nil)
		cancel()
		if err != nil {
			return none, a.mapCount(err, entity)
		}
		if len(batch) == 0 {
			return polytransit.FailedMessageCount{Count: total, Exact: true, Method: "peek"}, nil
		}
		total += len(batch)
	}
	c, cancel := context.WithTimeout(ctx, a.timeout)
	defer cancel()
	more, err := receiver.PeekMessages(c, 1, nil) // the scan limit was reached: exact only if nothing follows
	if err != nil {
		return none, a.mapCount(err, entity)
	}
	return polytransit.FailedMessageCount{Count: total, Exact: len(more) == 0, Method: "peek"}, nil
}

func (a *FailedMessageAdmin) mapCount(err error, entity string) error {
	switch {
	case isRefused(err):
		return refusal(polytransit.CapFailedMessageCount, "Counting by peeking needs receive rights (the Azure Service Bus Data Receiver role) on the entity.", err)
	case isNotFound(err):
		return missingEntity(entity, err)
	}
	return err
}

// ---- replay ------------------------------------------------------------------------------------------------------------

// ReplayEvents replays dead-lettered messages of application's subscription to the event contract: each goes back to the topic addressed to that application only.
func (a *FailedMessageAdmin) ReplayEvents(ctx context.Context, contract, application string, o ReplayOptions) (ReplayReport, error) {
	if strings.TrimSpace(contract) == "" || strings.TrimSpace(application) == "" {
		return ReplayReport{}, errors.New("contract and application are required")
	}
	topic, err := TopicFor(contract)
	if err != nil {
		return ReplayReport{}, err
	}
	sub, err := SubscriptionFor(application)
	if err != nil {
		return ReplayReport{}, err
	}
	return a.replay(ctx, topic, sub, topic, application, topic+"/Subscriptions/"+sub, o)
}

// ReplayCommands replays dead-lettered commands of the queue of endpoint for contract back into that queue.
func (a *FailedMessageAdmin) ReplayCommands(ctx context.Context, endpoint, contract string, o ReplayOptions) (ReplayReport, error) {
	if strings.TrimSpace(endpoint) == "" || strings.TrimSpace(contract) == "" {
		return ReplayReport{}, errors.New("endpoint and contract are required")
	}
	queue, err := CommandQueueFor(endpoint, contract)
	if err != nil {
		return ReplayReport{}, err
	}
	return a.replay(ctx, queue, "", queue, "", queue, o)
}

func (a *FailedMessageAdmin) replay(ctx context.Context, topic, subscription, sendTo, targetApplication, entity string, o ReplayOptions) (ReplayReport, error) {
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
		limit = len(wanted) // naming ids takes exactly those, whatever Limit says
	case limit == 0:
		limit = 10
	}
	if err := polytransit.CheckFailedMessageLimit(limit, "limit (or the number of ids)"); err != nil {
		return ReplayReport{}, err
	}
	conn, err := a.open()
	if err != nil {
		return ReplayReport{}, err
	}
	defer conn.close(context.Background())
	receiver, err := conn.deadLetterReceiver(topic, subscription)
	if err != nil {
		return ReplayReport{}, a.mapReplay(err, entity)
	}
	defer receiver.Close(context.Background())

	var (
		replayed   = []string{}
		failure    string
		incomplete bool
		held       []*azservicebus.ReceivedMessage // locked but not replayed: kept locked so the next receive moves on, released at the end
		unhandled  []*azservicebus.ReceivedMessage // received in the current batch and not looked at yet: a refusal midway must not leave them locked
	)
	release := func() {
		bg, cancel := context.WithTimeout(context.Background(), a.timeout)
		defer cancel()
		for _, m := range append(held, unhandled...) {
			_ = receiver.AbandonMessage(bg, m, nil) // the lock expired or the link closed: the message is free again
		}
	}
	report := func() ReplayReport {
		if wanted == nil && len(replayed) >= limit && failure == "" {
			incomplete = true // the limit stopped the run: more may remain (naming ids is complete when they were handled)
		}
		return ReplayReport{MessageIDs: replayed, Incomplete: incomplete, Failure: failure, DryRun: o.DryRun}
	}

	runErr := func() error {
		if o.DryRun {
			// Peek: a dry run takes no lock and changes no delivery count. It reaches as far as a real run would (the scan cap) and reports incomplete by the same rule.
			peeked := 0
			for len(replayed) < limit && !incomplete {
				if peeked >= polytransit.MaxFailedMessageLimit {
					incomplete = true
					break
				}
				c, cancel := context.WithTimeout(ctx, a.timeout)
				batch, err := receiver.PeekMessages(c, min(adminPage, polytransit.MaxFailedMessageLimit-peeked), nil)
				cancel()
				if err != nil {
					return err
				}
				if len(batch) == 0 {
					break
				}
				peeked += len(batch)
				for _, m := range batch {
					id := idOf(m)
					if wanted != nil && !wanted[id] {
						continue
					}
					if len(replayed) >= limit {
						incomplete = incomplete || wanted == nil // naming ids is complete when they were handled, as in a real run
						break
					}
					replayed = append(replayed, id)
					a.say(fmt.Sprintf("replay dry-run %s %s", entity, id))
				}
			}
			return nil
		}

		sender, err := conn.sender(sendTo)
		if err != nil {
			return err
		}
		defer sender.Close(context.Background())
		// Peek first: it shows whether anything is parked without waiting on the receiver link, so an empty queue ends at once and a first receive on a slow connection may take the full timeout.
		pc, pcancel := context.WithTimeout(ctx, a.timeout)
		first, err := receiver.PeekMessages(pc, 1, nil)
		pcancel()
		if err != nil {
			return err
		}
		if len(first) == 0 {
			return nil
		}
		wait := a.timeout
		scanned := 0
		seen := map[int64]bool{}
		for len(replayed) < limit && failure == "" {
			if scanned >= polytransit.MaxFailedMessageLimit {
				incomplete = true
				break
			}
			// Never receive more than the run may still take, so nothing is locked only to be put back (selecting by id is the exception: the others are released).
			take := min(replayPage, polytransit.MaxFailedMessageLimit-scanned)
			if wanted == nil {
				take = min(take, limit-len(replayed))
			}
			c, cancel := context.WithTimeout(ctx, wait)
			batch, err := receiver.ReceiveMessages(c, take, nil)
			cancel()
			wait = 2 * time.Second // the link is open now: a quiet queue is drained after two seconds
			if err != nil && len(batch) == 0 {
				if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
					break // nothing more is available; messages locked by another operator are not returned, so they are skipped
				}
				return err
			}
			if len(batch) == 0 {
				break
			}
			scanned += len(batch)
			repeated := false
			unhandled = append([]*azservicebus.ReceivedMessage(nil), batch...)
			for _, original := range batch {
				unhandled = unhandled[1:]
				seq := seqOf(original)
				if seen[seq] {
					repeated = true
					held = append(held, original)
					continue
				}
				seen[seq] = true
				id := idOf(original)
				if failure != "" || len(replayed) >= limit || (wanted != nil && !wanted[id]) {
					held = append(held, original)
					continue
				}
				sc, scancel := context.WithTimeout(ctx, a.timeout)
				sendErr := sender.SendMessage(sc, BuildCopy(original, targetApplication, entity, time.Now()), nil)
				scancel()
				if sendErr != nil {
					held = append(held, original)
					switch {
					case isNotFound(sendErr):
						return missingDestination(sendTo, sendErr)
					case isRefused(sendErr):
						return sendErr
					}
					failure = fmt.Sprintf("The copy of %s was not accepted (%T: %v); the original stays in the dead-letter queue and the replay stopped.", id, sendErr, sendErr)
					a.say(fmt.Sprintf("replay stopped %s %s: %s", entity, id, failure))
					continue
				}
				cc, ccancel := context.WithTimeout(ctx, a.timeout)
				completeErr := receiver.CompleteMessage(cc, original, nil)
				ccancel()
				if completeErr != nil {
					// The copy was accepted but the original could not be settled (lock lost): a duplicate is possible, which at-least-once delivery and the inbox tolerate. Stop so an operator looks.
					failure = fmt.Sprintf("The copy of %s was accepted but the original could not be removed (%T); running the replay again replays it again.", id, completeErr)
					a.say(fmt.Sprintf("replay stopped %s %s: %s", entity, id, failure))
					replayed = append(replayed, id)
					held = append(held, original)
					continue
				}
				replayed = append(replayed, id)
				a.say(fmt.Sprintf("replayed %s %s", entity, id))
			}
			if repeated {
				break
			}
		}
		return nil
	}()
	release()
	if runErr != nil {
		if len(replayed) > 0 && !o.DryRun {
			// Some messages are already gone from the dead-letter queue: the caller must learn which, so this is a report, not an error.
			failure = fmt.Sprintf("The replay stopped after %d message(s): %T: %v", len(replayed), runErr, runErr)
			a.say(fmt.Sprintf("replay stopped %s: %s", entity, failure))
			return ReplayReport{MessageIDs: replayed, Failure: failure}, nil
		}
		return ReplayReport{}, a.mapReplay(runErr, entity)
	}
	return report(), nil
}

func (a *FailedMessageAdmin) mapReplay(err error, entity string) error {
	var missing *polytransit.ResourceMissingError
	switch {
	case errors.As(err, &missing):
		return err
	case isRefused(err):
		return refusal(polytransit.CapFailedMessageReplay, "Replaying needs receive rights on the dead-letter queue and send rights on the destination (the Azure Service Bus Data Receiver and Data Sender roles).", err)
	case isNotFound(err):
		return missingEntity(entity, err)
	}
	return err
}
