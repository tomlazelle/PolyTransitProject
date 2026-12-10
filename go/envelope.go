package polytransit

import (
	"encoding/json"
	"regexp"
	"strings"
	"time"
)

// ProtocolVersion is written to, and required from, x-messaging-protocol-version.
const ProtocolVersion = "1"

// Transport header names (protocol section 2.2 and 6).
const (
	hMessageID       = "x-message-id"
	hMessageType     = "x-message-type"
	hContractVersion = "x-contract-version"
	hProtocol        = "x-messaging-protocol-version"
	hCorrelationID   = "x-correlation-id"
	hCausationID     = "x-causation-id"
	hSource          = "x-source"
	hMessageKind     = "x-message-kind"
	hEndpoint        = "x-endpoint"
	hReplyTo         = "x-reply-to"
	hExpiresAt       = "x-expires-at"
	hInReplyTo       = "x-in-reply-to"
	hReplyStatus     = "x-reply-status"
	hRetryCount      = "x-retry-count"
	hRetryReason     = "x-retry-reason"
	hRetryTimestamp  = "x-retry-timestamp"
	hOriginalQueue   = "x-original-queue"
	hErrorReason     = "x-error-reason"
	hErrorTimestamp  = "x-error-timestamp"
	hErrorConsumer   = "x-error-consumer"
	hInvalidReason   = "x-invalid-reason"
	hInvalidErrors   = "x-invalid-errors"
	hInvalidStamp    = "x-invalid-timestamp"
	hInvalidConsumer = "x-invalid-consumer"

	errorResponseType = "polytransit.error-response"
)

var uuidRE = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// envelope is a parsed protocol-v1 envelope.
type envelope struct {
	MessageID     string // canonical lower-case
	Contract      ContractIdentity
	Timestamp     time.Time
	CorrelationID string
	CausationID   string
	Source        string
	Payload       json.RawMessage
}

type envelopeResult struct {
	Envelope *envelope
	Reason   string
	Errors   []ValidationError
}

func fail(reason, path, message string) envelopeResult {
	return envelopeResult{Reason: reason, Errors: []ValidationError{{path, message}}}
}

// readEnvelope reads protocol v1 tolerantly: unknown extra fields are ignored (protocol section 2.1).
func readEnvelope(body []byte, headers map[string]string) envelopeResult {
	protocol, ok := headers[hProtocol]
	if !ok {
		return fail("Protocol failure: missing protocol version header.", hProtocol, "header is required")
	}
	if protocol != ProtocolVersion {
		return fail("Protocol failure: unsupported messaging protocol version '"+protocol+"'.", hProtocol, "expected "+ProtocolVersion)
	}
	if !json.Valid(body) {
		return fail("Protocol failure: body is not valid JSON.", "$", "not valid JSON")
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(body, &root); err != nil || root == nil {
		return fail("Protocol failure: envelope must be a JSON object.", "$", "expected object")
	}

	var errs []ValidationError
	required := func(name string) string {
		raw, present := root[name]
		if !present {
			errs = append(errs, ValidationError{"$." + name, "required property missing"})
			return ""
		}
		var s string
		if json.Unmarshal(raw, &s) != nil || strings.TrimSpace(s) == "" {
			errs = append(errs, ValidationError{"$." + name, "expected non-empty string"})
			return ""
		}
		return s
	}
	optional := func(name string) string {
		raw, present := root[name]
		if !present || string(raw) == "null" {
			return ""
		}
		var s string
		if json.Unmarshal(raw, &s) != nil {
			errs = append(errs, ValidationError{"$." + name, "expected string or null"})
			return ""
		}
		return s
	}

	rawID := required("messageId")
	if rawID != "" && !uuidRE.MatchString(rawID) {
		errs = append(errs, ValidationError{"$.messageId", "expected UUID"})
		rawID = ""
	}
	mtype, version := required("messageType"), required("contractVersion")
	var ts time.Time
	if rawTS := required("timestamp"); rawTS != "" {
		var err error
		if ts, err = time.Parse(time.RFC3339Nano, rawTS); err != nil {
			errs = append(errs, ValidationError{"$.timestamp", "expected ISO-8601 date-time"})
		}
	}
	source := required("source")
	correlation, causation := optional("correlationId"), optional("causationId")
	payload, hasPayload := root["payload"]
	if !hasPayload {
		errs = append(errs, ValidationError{"$.payload", "required property missing"})
	}
	var identity ContractIdentity
	if mtype != "" && version != "" {
		var err error
		if identity, err = NewContractIdentity(mtype, version); err != nil {
			errs = append(errs, ValidationError{"$.messageType", err.Error()})
		}
	}
	if len(errs) > 0 || rawID == "" || ts.IsZero() || identity.Name == "" || source == "" {
		return envelopeResult{Reason: "Protocol failure: malformed envelope.", Errors: errs}
	}
	return envelopeResult{Envelope: &envelope{strings.ToLower(rawID), identity, ts, correlation, causation, source, payload}}
}
