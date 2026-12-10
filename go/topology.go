package polytransit

import (
	"regexp"
	"strconv"
	"strings"
)

// Broker naming conventions: protocol section 4. This file is the single home of every name.

var (
	endpointRE     = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	replyAddressRE = regexp.MustCompile(`^(.+)\._reply\.[0-9a-f]{32}$`)
	failureCodeRE  = regexp.MustCompile(`^[a-z][a-z0-9-]{0,63}$`)
)

func exchangeName(contract string) string   { return "message." + contract }
func queueName(app, contract string) string { return app + "." + contract }
func invalidQueueName(queue string) string  { return queue + "._invalid" }
func errorQueueName(queue string) string    { return queue + "._error" }
func retryQueueName(queue string, delayMs int) string {
	return queue + "._retry." + strconv.Itoa(delayMs)
}

// ValidEndpoint reports whether name is a logical endpoint name (conformance/commands/addressing.json): 1-128 ASCII letters,
// digits, '.', '_' or '-', not starting with a symbol, and not "amq." prefixed.
func ValidEndpoint(name string) bool {
	return endpointRE.MatchString(name) && !strings.HasPrefix(strings.ToLower(name), "amq.")
}

// CommandQueueName is where commands for endpoint wait; bound to no exchange, reached through the default exchange (ADR 002).
func CommandQueueName(endpoint, contract string) string {
	return endpoint + "." + contract + "._command"
}

func replyQueueName(app, instanceID string) string { return app + "._reply." + instanceID }

// validReplyAddress reports whether a responder may publish a reply to address (conformance/requests/reply-address.json).
func validReplyAddress(address string) bool {
	m := replyAddressRE.FindStringSubmatch(address)
	return m != nil && ValidEndpoint(m[1]) && !strings.HasPrefix(strings.ToLower(address), "amq.")
}

func validFailureCode(code string) bool { return failureCodeRE.MatchString(code) }

func validQueueType(t string) bool { return t == "classic" || t == "quorum" }

// ValidPrefetch reports whether n is usable: AMQP's prefetch is 1-65535 here, 0 means unlimited in AMQP and is refused.
func validPrefetch(n int) bool { return n >= 1 && n <= 65535 }

// queueArguments are the x-arguments of a consumer, invalid or error queue. Classic declares none, so an existing deployment
// is untouched by upgrading.
func queueArguments(queueType string) map[string]any {
	if queueType == "quorum" {
		return map[string]any{"x-queue-type": "quorum"}
	}
	return nil
}
