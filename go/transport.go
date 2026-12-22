package polytransit

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// The provider-neutral transport contract (docs/transports.md, ADR 015). Messaging owns validation, the canonical envelope, retry
// policy, the inbox and handler dispatch; a Transport owns the connection, topology, publishing, consuming, settlement, reply
// queues and recovery. A transport implements Transport plus the optional interfaces for what it can do, and declares them in
// Capabilities.

// Capabilities is a set of flags describing what a transport can do.
type Capabilities uint32

const (
	CapEvents                  Capabilities = 1 << iota // publish / subscribe events
	CapConsuming                                        // consume events
	CapCommands                                         // point-to-point commands to a named endpoint
	CapRequestReply                                     // request / response
	CapEventRouteProvisioning                           // can create an event's route on demand
	CapUnroutableDetection                              // reports an event nobody receives
	CapCreatesResources                                 // creates queues / topics / subscriptions
	CapPreprovisionedResources                          // can run against resources an administrator created
	CapDelayedDelivery                                  // native scheduled delivery (not used for retry delays)
	CapNotifications                                    // receives registry contract notifications
	CapFailedMessageInspect                             // the failed messages of an entity can be listed (docs/failed-messages-design.md)
	CapFailedMessageCount                               // the failed messages of an entity can be counted
	CapFailedMessageReplay                              // the failed messages of an entity can be replayed (purge is reserved and never offered)
)

var capabilityNames = map[Capabilities]string{
	CapEvents: "Events", CapConsuming: "Consuming", CapCommands: "Commands", CapRequestReply: "RequestReply",
	CapEventRouteProvisioning: "EventRouteProvisioning", CapUnroutableDetection: "UnroutableDetection", CapCreatesResources: "CreatesResources",
	CapPreprovisionedResources: "PreprovisionedResources", CapDelayedDelivery: "DelayedDelivery", CapNotifications: "Notifications",
	CapFailedMessageInspect: "FailedMessageInspect", CapFailedMessageCount: "FailedMessageCount", CapFailedMessageReplay: "FailedMessageReplay",
}

// Has reports whether every flag of c is set.
func (cs Capabilities) Has(c Capabilities) bool { return cs&c == c }

func (cs Capabilities) String() string {
	var names []string
	for bit := Capabilities(1); bit != 0 && bit <= CapFailedMessageReplay; bit <<= 1 {
		if cs&bit != 0 {
			names = append(names, capabilityNames[bit])
		}
	}
	if len(names) == 0 {
		return "None"
	}
	return strings.Join(names, "|")
}

// ErrUnsupportedCapability is matched (errors.Is) by every UnsupportedCapabilityError.
var ErrUnsupportedCapability = errors.New("polytransit: the transport does not support this capability")

// UnsupportedCapabilityError is returned when a feature needs a capability the configured transport does not declare. It is
// returned when the contract is declared, not at publish time.
type UnsupportedCapabilityError struct {
	Provider   string
	Capability Capabilities
	Detail     string
}

func (e *UnsupportedCapabilityError) Error() string {
	s := fmt.Sprintf("the '%s' transport does not support %s.", e.Provider, e.Capability)
	if e.Detail != "" {
		s += " " + e.Detail
	}
	return s
}

func (e *UnsupportedCapabilityError) Is(target error) bool { return target == ErrUnsupportedCapability }

// PublishOutcome is the neutral meaning of a publish result, the same for every provider.
type PublishOutcome string

const (
	OutcomeAccepted   PublishOutcome = "accepted"   // the broker took responsibility; not that anyone processed it
	OutcomeNotSent    PublishOutcome = "not-sent"   // nothing left this process: safe to retry
	OutcomeRejected   PublishOutcome = "rejected"   // the broker refused it
	OutcomeUnroutable PublishOutcome = "unroutable" // accepted but nowhere to deliver (only where detectable)
	OutcomeUnknown    PublishOutcome = "unknown"    // no answer arrived; it may exist, so a retry may duplicate
)

// ClassifyPublishOutcome maps what Transport.Publish returned (nil for success) onto the neutral outcome. An error that is none of
// the documented ones (a bug, a validation failure) is reported as ok=false.
func ClassifyPublishOutcome(err error) (outcome PublishOutcome, ok bool) {
	switch {
	case err == nil:
		return OutcomeAccepted, true
	case errors.Is(err, ErrPublishOutcomeUnknown): // also matches ErrTransportUnavailable: test it first
		return OutcomeUnknown, true
	case errors.Is(err, ErrUnroutable):
		return OutcomeUnroutable, true
	case errors.Is(err, ErrPublishRejected):
		return OutcomeRejected, true
	case errors.Is(err, ErrTransportUnavailable):
		return OutcomeNotSent, true
	}
	return "", false
}

// OutboundMessage is a prepared message: the canonical envelope bytes and its headers. The transport never rewrites either.
type OutboundMessage struct {
	Contract ContractIdentity
	Body     []byte
	Headers  map[string]string
	// Endpoint is set for a command (the receiving application's name); events leave it empty.
	Endpoint string
	// TTL bounds how long the broker may keep the message (requests); zero means no limit.
	TTL time.Duration
	// Transient marks a reply, which is worthless once its caller is gone. Default false: persistent.
	Transient bool
}

// MessageID is the message's canonical identity (its x-message-id header).
func (m OutboundMessage) MessageID() string { return m.Headers[hMessageID] }

// InboundMessage is what the transport hands the core: the body and the headers as text. Settling is the transport's business.
type InboundMessage struct {
	Body      []byte
	Headers   map[string]string
	MessageID string
}

// InboundHandler is the core's side of a delivery: decide what happened to it. The transport settles according to the result.
type InboundHandler interface {
	Handle(ctx context.Context, msg InboundMessage) InboundResult
}

// FailureNotifier is optionally implemented by an InboundHandler: it is told after a delivery was settled as invalid, faulted or
// discarded (used to answer a failed request).
type FailureNotifier interface {
	NotifyFailure(ctx context.Context, msg InboundMessage, result InboundResult)
}

// ConsumerEndpoint is one consumer: an event consumer (Command false) or a command handler (Command true).
type ConsumerEndpoint struct {
	Contract ContractIdentity
	Command  bool
	Handler  InboundHandler
}

// ConsumeSettings is how consuming behaves, independent of the broker: the retry policy and the bounded shutdown.
type ConsumeSettings struct {
	Retry           *RetrySchedule
	ShutdownTimeout time.Duration
}

// DestinationTransport is optional: an adapter that knows the broker entity names. A span's messaging.destination.name is then the real topic or
// queue; a transport without it reports the RabbitMQ names (message.<contract>, <endpoint>.<contract>._command).
type DestinationTransport interface {
	// EventDestination is the entity an event of the contract is published to (a topic).
	EventDestination(contractName string) (string, error)
	// CommandDestination is the queue a command of the contract for the endpoint is sent to.
	CommandDestination(endpoint, contractName string) (string, error)
}

// Transport is the lifecycle and publishing every adapter has.
type Transport interface {
	// Provider is the adapter's name for diagnostics and the unsupported-capability error ("rabbitmq", ...).
	Provider() string
	Capabilities() Capabilities
	// IsReady reports whether the connection is usable right now (false before Start and while recovering).
	IsReady() bool
	// DeclarePublisher is called before Start for each event contract this application publishes.
	DeclarePublisher(contract ContractIdentity)
	// Start connects, prepares publishing and starts any configured consumers. A failure is a *StartupError (Transient says whether
	// the startup retry window applies) or a *TopologyConflictError; nothing is left running after it. After a successful Start the
	// transport recovers lost connections itself.
	Start(ctx context.Context) error
	// Stop stops taking deliveries, lets running handlers finish (bounded by the shutdown timeout and ctx), then closes. Idempotent.
	Stop(ctx context.Context) error
	// Publish sends the message and returns once the broker took responsibility for it. Errors wrap the sentinels of errors.go
	// (see ClassifyPublishOutcome): ErrTransportUnavailable, ErrPublishRejected, ErrUnroutable / *EndpointNotFoundError, ErrPublishOutcomeUnknown.
	Publish(ctx context.Context, msg OutboundMessage) error
}

// ConsumerTransport is implemented by transports that can consume events and commands.
type ConsumerTransport interface {
	// ConsumerName is the consumer's identity on this broker (a queue or subscription name); the inbox keys duplicates on it.
	ConsumerName(contract ContractIdentity, command bool) string
	// Consume configures the consumers; call it before Start. The transport declares everything first, then starts consuming, and
	// restores both after a reconnect.
	Consume(endpoints []ConsumerEndpoint, settings ConsumeSettings)
}

// EventRouteTransport is implemented by transports that can create or verify an event's route on demand and idempotently (the outbox
// dispatcher learns its contracts from the rows it claims). It declares CapEventRouteProvisioning.
type EventRouteTransport interface {
	EnsureEventRoute(ctx context.Context, contract ContractIdentity) error
}

// RequestTransport is implemented by transports that can carry request / response.
type RequestTransport interface {
	// ValidateReplyOwner returns an error when applicationName cannot own a reply address on this broker.
	ValidateReplyOwner(applicationName string) error
	IsValidReplyAddress(address string) bool
	// ReplyAddress is this instance's reply address; empty until Start ran.
	ReplyAddress() string
	// ConfigureReplies registers where replies are delivered and a callback for a lost connection (pending requests cannot be answered
	// any more); call it before Start.
	ConfigureReplies(onReply func(InboundMessage), onConnectionLost func(reason string))
	PublishReply(ctx context.Context, replyTo string, msg OutboundMessage) error
}

// NotificationTransport is implemented by transports that can receive registry contract notifications.
type NotificationTransport interface {
	// ConsumeNotifications configures the notification listener; call it before Start. onNotification gets each raw body (best
	// effort: nothing is redelivered). onReconnect runs after every reconnect, because notifications may have been missed meanwhile.
	ConsumeNotifications(onNotification func(ctx context.Context, body []byte), onReconnect func(ctx context.Context))
}

// requireCapability returns an UnsupportedCapabilityError unless t declares c.
func requireCapability(t Transport, c Capabilities, detail string) error {
	if t.Capabilities().Has(c) {
		return nil
	}
	return &UnsupportedCapabilityError{Provider: t.Provider(), Capability: c, Detail: detail}
}
