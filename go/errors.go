package polytransit

import (
	"errors"
	"fmt"
	"strings"
)

// ValidationError is one problem found in a payload or envelope. Path is a JSONPath-like location such as "$.orderId".
type ValidationError struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

// ErrNotReady is wrapped by errors returned when messaging is not started or the broker connection is down.
var ErrNotReady = errors.New("polytransit: messaging is not ready")

// ContractValidationError means a payload did not satisfy its contract; nothing was published.
type ContractValidationError struct {
	Contract string
	Errors   []ValidationError
}

func (e *ContractValidationError) Error() string {
	parts := make([]string, len(e.Errors))
	for i, v := range e.Errors {
		parts[i] = v.Path + ": " + v.Message
	}
	return fmt.Sprintf("payload failed validation against %s: %s", e.Contract, strings.Join(parts, "; "))
}

// StartupError means startup failed (missing contract, registry or broker unavailable, invalid schema).
type StartupError struct {
	Message   string
	Cause     error
	Transient bool // a dependency was unreachable: worth retrying within StartupRetryTimeout
	NotFound  bool // the registry has no such contract
	Rejected  bool // the registry answered with something unusable (malformed body, unsupported schema)
}

func (e *StartupError) Error() string { return e.Message }
func (e *StartupError) Unwrap() error { return e.Cause }

// TopologyConflictError means a queue already exists with settings that differ from what the SDK declares. The SDK never
// deletes or alters a queue (docs/topology.md).
type TopologyConflictError struct {
	Queue     string
	Requested string
	Detail    string
	WaitQueue bool
}

func (e *TopologyConflictError) Error() string {
	suffix := ""
	if e.Detail != "" {
		suffix = " (" + e.Detail + ")"
	}
	if e.WaitQueue {
		return fmt.Sprintf("retry wait queue '%s' already exists with different settings than PolyTransit declares%s. PolyTransit never deletes or "+
			"changes an existing queue; once the wait queue is empty, delete it yourself and restart (see docs/topology.md)", e.Queue, suffix)
	}
	return fmt.Sprintf("queue '%s' already exists with settings that differ from what the configured '%s' queue policy declares (a different queue type or "+
		"other arguments)%s. PolyTransit never deletes or changes an existing queue. Either configure the queue type it already has, or migrate the queue "+
		"yourself (create a new queue, shovel the messages across, then delete the old one); see docs/topology.md", e.Queue, e.Requested, suffix)
}

// What Publish can tell you (docs/delivery-semantics.md). A nil error means the broker CONFIRMED the message.
//
//	nil                              confirmed
//	*ContractValidationError         not sent (payload failed the contract)
//	ErrTransportUnavailable          not sent (broker connection is down); safe to retry, no duplicate risk
//	ErrPublishRejected               sent, broker refused it (nack); not confirmed
//	ErrUnroutable                    confirmed, but no queue was bound (only with FailOnUnroutable)
//	ErrPublishOutcomeUnknown         sent, but no confirm arrived (timeout, connection lost); may or may not exist
//
// Use errors.Is. ErrPublishOutcomeUnknown also matches ErrTransportUnavailable.
var (
	ErrTransportUnavailable  = errors.New("polytransit: broker unavailable")
	ErrPublishRejected       = errors.New("polytransit: broker rejected the message")
	ErrUnroutable            = errors.New("polytransit: message was not routed to any queue")
	ErrEndpointNotFound      = fmt.Errorf("%w: endpoint does not exist", ErrUnroutable)
	ErrPublishOutcomeUnknown = fmt.Errorf("%w: outcome unknown", ErrTransportUnavailable)
	ErrRequestTimeout        = errors.New("polytransit: no response within the timeout")
	ErrInvalidResponse       = errors.New("polytransit: invalid response")
)

// EndpointNotFoundError is returned by Send and Request when the endpoint's command queue does not exist. It matches
// ErrEndpointNotFound and ErrUnroutable with errors.Is.
type EndpointNotFoundError struct{ Endpoint, Message string }

func (e *EndpointNotFoundError) Error() string { return e.Message }
func (e *EndpointNotFoundError) Is(target error) bool {
	return target == ErrEndpointNotFound || target == ErrUnroutable
}

// ErrInvalidMessage can be returned (wrapped) by a handler when the message itself is unusable and would fail identically on
// every attempt: it goes straight to the invalid queue instead of through the retry schedule.
var ErrInvalidMessage = errors.New("polytransit: invalid message")

// RequestFailedError means the responder answered with an error: Code is "handler-failed", "invalid-request" or an application code.
type RequestFailedError struct{ Code, Reason string }

func (e *RequestFailedError) Error() string {
	return fmt.Sprintf("request failed (%s): %s", e.Code, e.Reason)
}

// RequestFailure is returned from a Responds handler to reject the request on purpose: the caller gets a failed response with
// this code and message at once, and nothing is retried. Build it with NewRequestFailure.
type RequestFailure struct{ Code, Reason string }

func (e *RequestFailure) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Reason) }

// NewRequestFailure checks the code (lower-case words joined by '-', "handler-failed" and "invalid-request" are reserved) and
// the message (at most 1024 Unicode code points). An empty message becomes the code.
func NewRequestFailure(code, message string) (*RequestFailure, error) {
	if !validFailureCode(code) || code == "handler-failed" || code == "invalid-request" {
		return nil, fmt.Errorf("'%s' is not a usable failure code: lower-case letters, digits and '-', starting with a letter, up to 64; "+
			"handler-failed and invalid-request are reserved", code)
	}
	if len([]rune(message)) > 1024 {
		return nil, errors.New("message is longer than 1024 characters")
	}
	if message == "" {
		message = code
	}
	return &RequestFailure{Code: code, Reason: message}, nil
}
