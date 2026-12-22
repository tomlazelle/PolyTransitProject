package polytransit

import (
	"context"
	"regexp"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Correlation, causation and OpenTelemetry spans (docs/observability.md). Spans carry identifiers and outcomes only: never
// the payload, never exception messages, never validation messages. Without a configured tracer provider everything here is
// a cheap no-op.

const instrumentationName = "polytransit"

// Attribute names (stable across SDKs).
const (
	attrSystem        = "messaging.system"
	attrOperation     = "messaging.operation.type"
	attrDestination   = "messaging.destination.name"
	attrMessageID     = "messaging.message.id"
	attrConversation  = "messaging.message.conversation_id"
	attrContractName  = "polytransit.contract.name"
	attrContractVer   = "polytransit.contract.version"
	attrCausation     = "polytransit.message.causation_id"
	attrAttempt       = "polytransit.delivery.attempt"
	attrOutcome       = "polytransit.outcome"
	attrErrorType     = "error.type"
	headerTraceparent = "traceparent"
	headerTracestate  = "tracestate"
)

type currentMessage struct{ MessageID, CorrelationID, CausationID string }

type messageKey struct{}

func withMessage(ctx context.Context, m currentMessage) context.Context {
	return context.WithValue(ctx, messageKey{}, &m)
}

// resolveCorrelation chooses correlationId and causationId for a publish: explicit values win; inside a handler the inbound
// message supplies the rest; empty strings mean "not set" (conformance/tracing/correlation.json).
func resolveCorrelation(inbound *currentMessage, correlation, causation string) (string, string) {
	if inbound == nil {
		return correlation, causation
	}
	id := strings.ToLower(inbound.MessageID)
	if correlation == "" {
		correlation = inbound.CorrelationID
	}
	if correlation == "" {
		correlation = id
	}
	if causation == "" {
		causation = id
	}
	return correlation, causation
}

var traceparentRE = regexp.MustCompile(`(?s)^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?$`)

// validTraceparent applies the W3C grammar. Version 00 is exactly four fields; a later version may add fields after the flags.
func validTraceparent(value string) bool {
	m := traceparentRE.FindStringSubmatch(value)
	if m == nil {
		return false
	}
	version, traceID, parentID, extra := m[1], m[2], m[3], m[5]
	if version == "ff" || strings.Trim(traceID, "0") == "" || strings.Trim(parentID, "0") == "" {
		return false
	}
	return !(version == "00" && extra != "")
}

type telemetry struct {
	enabled  bool
	provider trace.TracerProvider
	// system is the OpenTelemetry messaging.system value (see messagingSystem); empty means "rabbitmq".
	system string
}

// destinationFor is the messaging.destination.name of a publish: the entity the transport really uses, else the RabbitMQ name (also when the transport
// refuses the name: the publish reports that itself).
func destinationFor(t Transport, contract, endpoint string) string {
	if d, ok := t.(DestinationTransport); ok {
		var name string
		var err error
		if endpoint == "" {
			name, err = d.EventDestination(contract)
		} else {
			name, err = d.CommandDestination(endpoint, contract)
		}
		if err == nil && name != "" {
			return name
		}
	}
	if endpoint == "" {
		return exchangeName(contract)
	}
	return CommandQueueName(endpoint, contract)
}

// messagingSystem is the OpenTelemetry messaging.system value for a transport's Provider(): "rabbitmq", "servicebus" or "aws_sqs".
// Another provider reports its own name; one that has none, "_OTHER".
func messagingSystem(provider string) string {
	switch provider {
	case "rabbitmq":
		return "rabbitmq"
	case "azure-service-bus":
		return "servicebus"
	case "aws-sns-sqs":
		return "aws_sqs"
	case "", "unknown":
		return "_OTHER"
	}
	return provider
}

func (t telemetry) systemName() string {
	if t.system == "" {
		return "rabbitmq"
	}
	return t.system
}

// publishSystem: on AWS an event goes to an SNS topic and a command straight to an SQS queue.
func (t telemetry) publishSystem(command bool) string {
	if s := t.systemName(); s == "aws_sqs" && !command {
		return "aws_sns"
	} else {
		return s
	}
}

func (t telemetry) tracer() trace.Tracer {
	p := t.provider
	if p == nil {
		p = otel.GetTracerProvider()
	}
	return p.Tracer(instrumentationName)
}

func failSpan(span trace.Span, errorType string) {
	span.SetAttributes(attribute.String(attrErrorType, errorType))
	span.SetStatus(codes.Error, "")
}

func optionalAttr(span trace.Span, key, value string) {
	if value != "" {
		span.SetAttributes(attribute.String(key, value))
	}
}

// startPublish starts the producer span and returns the context to inject the trace context from.
func (t telemetry) startPublish(ctx context.Context, id ContractIdentity, destination string, command bool) (context.Context, trace.Span) {
	if !t.enabled {
		return ctx, trace.SpanFromContext(context.Background())
	}
	verb := "publish"
	if command {
		verb = "send"
	}
	ctx, span := t.tracer().Start(ctx, id.Name+" "+verb, trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(
		attribute.String(attrSystem, t.publishSystem(command)), attribute.String(attrOperation, "send"), attribute.String(attrDestination, destination),
		attribute.String(attrContractName, id.Name), attribute.String(attrContractVer, id.Version)))
	return ctx, span
}

func describePublish(span trace.Span, messageID, correlation, causation string) {
	span.SetAttributes(attribute.String(attrMessageID, messageID))
	optionalAttr(span, attrConversation, correlation)
	optionalAttr(span, attrCausation, causation)
}

// inject writes the current span context as traceparent (and tracestate), or nothing when there is none.
func (t telemetry) inject(ctx context.Context, headers map[string]any) {
	if !t.enabled {
		return
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	for _, k := range []string{headerTraceparent, headerTracestate} {
		if v := carrier.Get(k); v != "" {
			headers[k] = v
		}
	}
}

// startProcess starts the consumer span. An absent or unreadable traceparent starts a new trace and never inherits what is ambient.
func (t telemetry) startProcess(base context.Context, headers map[string]string) (context.Context, trace.Span) {
	if !t.enabled {
		return base, trace.SpanFromContext(context.Background())
	}
	if validTraceparent(headers[headerTraceparent]) {
		carrier := propagation.MapCarrier{headerTraceparent: headers[headerTraceparent]}
		if ts := headers[headerTracestate]; ts != "" {
			carrier[headerTracestate] = ts
		}
		if sc := trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), carrier)); sc.IsValid() {
			base = trace.ContextWithRemoteSpanContext(base, sc)
		}
	}
	return t.tracer().Start(base, "process", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
		attribute.String(attrSystem, t.systemName()), attribute.String(attrOperation, "process")))
}

func describeProcess(span trace.Span, id ContractIdentity, queue, messageID, correlation, causation string, attempt int) {
	span.SetName(id.Name + " process")
	optionalAttr(span, attrDestination, queue)
	span.SetAttributes(attribute.String(attrContractName, id.Name), attribute.String(attrContractVer, id.Version),
		attribute.String(attrMessageID, messageID), attribute.Int(attrAttempt, attempt))
	optionalAttr(span, attrConversation, correlation)
	optionalAttr(span, attrCausation, causation)
}

func setOutcome(span trace.Span, disposition string) {
	span.SetAttributes(attribute.String(attrOutcome, disposition))
	if disposition != "ack" && disposition != "defer" {
		failSpan(span, disposition)
	}
}

func (t telemetry) startHandler(ctx context.Context, id ContractIdentity) (context.Context, trace.Span) {
	if !t.enabled {
		return ctx, trace.SpanFromContext(context.Background())
	}
	return t.tracer().Start(ctx, id.Name+" handle", trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(
		attribute.String(attrContractName, id.Name), attribute.String(attrContractVer, id.Version)))
}
