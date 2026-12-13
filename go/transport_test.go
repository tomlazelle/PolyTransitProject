package polytransit

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestClassifyPublishOutcome(t *testing.T) {
	cases := []struct {
		err  error
		want PublishOutcome
		ok   bool
	}{
		{nil, OutcomeAccepted, true},
		{ErrTransportUnavailable, OutcomeNotSent, true},
		{ErrPublishOutcomeUnknown, OutcomeUnknown, true}, // matches ErrTransportUnavailable too: must not be "not-sent"
		{ErrPublishRejected, OutcomeRejected, true},
		{ErrUnroutable, OutcomeUnroutable, true},
		{&EndpointNotFoundError{Endpoint: "e", Message: "x"}, OutcomeUnroutable, true},
		{errors.New("a bug is not an outcome"), "", false},
	}
	for _, c := range cases {
		got, ok := ClassifyPublishOutcome(c.err)
		if got != c.want || ok != c.ok {
			t.Errorf("ClassifyPublishOutcome(%v) = %q,%v; want %q,%v", c.err, got, ok, c.want, c.ok)
		}
	}
}

func TestConfigTakesAMQPURLOrTransportNotBoth(t *testing.T) {
	if _, err := New(Config{ApplicationName: "app", AMQPURL: "amqp://x", Transport: NewInMemoryTransport("app")}); err == nil {
		t.Error("both AMQPURL and Transport were accepted")
	}
	if _, err := New(Config{ApplicationName: "app"}); err == nil {
		t.Error("neither AMQPURL nor Transport was accepted")
	}
	if _, err := New(Config{ApplicationName: "app", Transport: NewInMemoryTransport("app"), FailOnUnroutable: true}); err == nil {
		t.Error("a RabbitMQ option next to a custom transport was accepted")
	}
	if _, err := New(Config{ApplicationName: "orders", Transport: NewInMemoryTransport("billing")}); err == nil {
		t.Error("a transport serving another application was accepted")
	}
}

func TestAMQPURLBuildsTheRabbitMQAdapter(t *testing.T) {
	m, err := New(Config{ApplicationName: "app", AMQPURL: "amqp://x"})
	if err != nil {
		t.Fatal(err)
	}
	tr := m.Transport()
	if tr.Provider() != "rabbitmq" {
		t.Fatalf("provider = %q", tr.Provider())
	}
	for _, c := range []Capabilities{CapEvents, CapCommands, CapRequestReply} {
		if !tr.Capabilities().Has(c) {
			t.Errorf("rabbitmq lacks %s", c)
		}
	}
}

func TestAnUnsupportedCapabilityFailsWhenDeclared(t *testing.T) {
	m, err := New(Config{ApplicationName: "app", Transport: NewInMemoryTransport("app")})
	if err != nil {
		t.Fatal(err)
	}
	err = m.Requests("a.ask:1.0", "a.answer:1.0", Unvalidated())
	var ue *UnsupportedCapabilityError
	if !errors.Is(err, ErrUnsupportedCapability) || !errors.As(err, &ue) || ue.Provider != "memory" || ue.Capability != CapRequestReply {
		t.Fatalf("got %v", err)
	}
}

func TestEventsRoundTripThroughACustomTransport(t *testing.T) {
	tr := NewInMemoryTransport("app")
	m, err := New(Config{ApplicationName: "app", Transport: tr})
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan json.RawMessage, 1)
	must(t, m.Publishes("scratch.note:1.0", Unvalidated()))
	must(t, m.Consumes("scratch.note:1.0", func(_ context.Context, msg *Message) error { got <- msg.Payload; return nil }, Unvalidated()))
	ctx := context.Background()
	must(t, m.Start(ctx))
	defer m.Stop(ctx)
	id, err := m.Publish(ctx, "scratch.note", map[string]string{"text": "hi"})
	must(t, err)
	select {
	case p := <-got:
		if string(p) != `{"text":"hi"}` {
			t.Fatalf("payload %s", p)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no delivery")
	}
	if pub := tr.Published(); len(pub) != 1 || pub[0].MessageID() != id {
		t.Fatalf("published %+v, id %s", pub, id)
	}
}

func TestUnroutableAndMissingEndpointOutcomes(t *testing.T) {
	m, err := New(Config{ApplicationName: "app", Transport: NewInMemoryTransport("app")})
	if err != nil {
		t.Fatal(err)
	}
	must(t, m.Sends("scratch.do:1.0", Unvalidated()))
	must(t, m.Publishes("scratch.note:1.0", Unvalidated()))
	ctx := context.Background()
	must(t, m.Start(ctx))
	defer m.Stop(ctx)
	if _, err := m.Send(ctx, "scratch.do", "nobody", map[string]int{"x": 1}); !errors.Is(err, ErrEndpointNotFound) {
		t.Errorf("send to unknown endpoint: %v", err)
	}
	if _, err := m.Publish(ctx, "scratch.note", map[string]int{"x": 1}); !errors.Is(err, ErrUnroutable) {
		t.Errorf("publish with no consumer: %v", err)
	}
}

func TestPublishBeforeStartIsNotSent(t *testing.T) {
	m, err := New(Config{ApplicationName: "app", Transport: NewInMemoryTransport("app")})
	if err != nil {
		t.Fatal(err)
	}
	must(t, m.Publishes("scratch.note:1.0", Unvalidated()))
	if _, err := m.Publish(context.Background(), "scratch.note", map[string]int{"x": 1}); !errors.Is(err, ErrTransportUnavailable) {
		t.Errorf("got %v", err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestAnUnnamedInMemoryTransportServesAnyApplicationAndRecordsUnroutablePublishes(t *testing.T) {
	tr := NewInMemoryTransport("")
	m, err := New(Config{ApplicationName: "orders", Transport: tr})
	must(t, err)
	must(t, m.Publishes("scratch.note:1.0", Unvalidated()))
	ctx := context.Background()
	must(t, m.Start(ctx))
	defer m.Stop(ctx)
	if _, err := m.Publish(ctx, "scratch.note", map[string]int{"x": 1}); !errors.Is(err, ErrUnroutable) {
		t.Fatalf("got %v", err)
	}
	if len(tr.Published()) != 1 {
		t.Fatal("the unroutable publish was not recorded")
	}
}
