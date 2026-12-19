package polytransit

import (
	"errors"
	"fmt"
	"time"
)

// What an adapter living in its own Go module needs from the core (PT-936, docs/transports.md): the protocol's header names, the
// retry counter, the provisioning mode and the resource-missing error. RabbitMQ, which lives in this module, uses the unexported
// spellings of the same names.

// Protocol header names an adapter reads or writes (protocol sections 2.2 and 6).
const (
	HeaderMessageID       = hMessageID
	HeaderCorrelationID   = hCorrelationID
	HeaderRetryCount      = hRetryCount
	HeaderRetryReason     = hRetryReason
	HeaderRetryStamp      = hRetryTimestamp
	HeaderErrorStamp      = hErrorTimestamp
	HeaderErrorConsumer   = hErrorConsumer
	HeaderInvalidErrors   = hInvalidErrors
	HeaderInvalidStamp    = hInvalidStamp
	HeaderInvalidConsumer = hInvalidConsumer

	// Read by the failed-message admin of an adapter (docs/failed-messages-design.md).
	HeaderMessageType     = hMessageType
	HeaderContractVersion = hContractVersion
	HeaderSource          = hSource
	HeaderCausationID     = hCausationID
	HeaderTraceparent     = "traceparent"
	HeaderReplayCount     = hReplayCount
	HeaderReplayedAt      = hReplayedAt
	HeaderReplayedFrom    = hReplayedFrom

	// Read or written by an adapter that carries request/response (docs/request-response-cloud-design.md).
	HeaderExpiresAt = hExpiresAt
	HeaderInReplyTo = hInReplyTo
)

// ReplyQueueName is the reply address of one process of an application: <application>._reply.<instance>.
func ReplyQueueName(application, instance string) string {
	return replyQueueName(application, instance)
}

// ValidReplyAddress reports whether address is a reply address a responder may publish to (conformance/requests/reply-address.json).
func ValidReplyAddress(address string) bool { return validReplyAddress(address) }

// RetryCount is the delivery's x-retry-count (0 when absent or unusable).
func RetryCount(headers map[string]string) int { return readRetryCount(headers) }

// UTCNow is the timestamp format an adapter writes into x-retry-timestamp and the failure headers (UTC, RFC 3339).
func UTCNow() string { return time.Now().UTC().Format(time.RFC3339Nano) }

// ProvisioningMode is whether a transport may create the broker resources it needs.
type ProvisioningMode int

const (
	// VerifyExisting creates nothing and fails at startup naming anything missing; it needs data-plane rights only.
	VerifyExisting ProvisioningMode = iota
	// CreateIfMissing creates what is missing (it needs management rights) and never alters what exists.
	CreateIfMissing
)

func (m ProvisioningMode) String() string {
	if m == CreateIfMissing {
		return "create-if-missing"
	}
	return "verify-existing"
}

// ErrResourceMissing is matched (errors.Is) by every ResourceMissingError.
var ErrResourceMissing = errors.New("polytransit: a broker resource is missing")

// ResourceMissingError means a topic, subscription or queue the operation needs does not exist (or cannot be checked). At publish
// time it is "not sent" (it matches ErrTransportUnavailable, so ClassifyPublishOutcome says OutcomeNotSent); at startup it is
// returned as it is, not retried.
type ResourceMissingError struct {
	Resource string
	Message  string
	Cause    error
}

func (e *ResourceMissingError) Error() string { return e.Message }
func (e *ResourceMissingError) Unwrap() error { return e.Cause }
func (e *ResourceMissingError) Is(target error) bool {
	return target == ErrResourceMissing || target == ErrTransportUnavailable
}

// NewResourceMissingError builds one; a blank message is filled in.
func NewResourceMissingError(resource, message string, cause error) *ResourceMissingError {
	if message == "" {
		message = fmt.Sprintf("The broker resource '%s' does not exist.", resource)
	}
	return &ResourceMissingError{Resource: resource, Message: message, Cause: cause}
}
