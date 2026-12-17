// First-use sample: a validated publish and consume with the published PolyTransit Go module.
// Needs the shared first-use fixture (RabbitMQ and the Contract Registry); REGISTRY_URL and AMQP_URL point at it.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

type OrderSubmitted struct {
	OrderID     string    `json:"orderId"`
	Total       float64   `json:"total"`
	SubmittedAt time.Time `json:"submittedAt"`
}

func uuid() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6], b[8] = (b[6]&0x0f)|0x40, (b[8]&0x3f)|0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func must(err error) {
	if err != nil {
		fmt.Println("ERROR", err)
		os.Exit(1) // before anything is running, so there is nothing to shut down
	}
}

func main() { os.Exit(run()) }

func run() int {
	ctx := context.Background()
	registry := env("REGISTRY_URL", "http://127.0.0.1:5050")
	amqp := env("AMQP_URL", "amqp://guest:guest@127.0.0.1:5672/")

	var mu sync.Mutex
	consumed := map[string]bool{}
	consumer, err := polytransit.New(polytransit.Config{ApplicationName: "first-use-go-consumer", RegistryURL: registry, AMQPURL: amqp})
	must(err)
	must(consumer.Consumes("orders.order-submitted:1.0", func(ctx context.Context, msg *polytransit.Message) error {
		var o OrderSubmitted
		if err := msg.Decode(&o); err != nil {
			return err
		}
		mu.Lock()
		consumed[o.OrderID] = true
		mu.Unlock()
		return nil
	}))
	producer, err := polytransit.New(polytransit.Config{ApplicationName: "first-use-go-producer", RegistryURL: registry, AMQPURL: amqp})
	must(err)
	must(producer.Publishes("orders.order-submitted:1.0"))
	must(consumer.Start(ctx))
	must(producer.Start(ctx))
	defer func() { _ = producer.Stop(ctx); _ = consumer.Stop(ctx) }()

	failed := false

	// 1. A valid message. Publish returns once the BROKER has confirmed it, which is not the same as "a consumer processed it".
	id := uuid()
	_, err = producer.Publish(ctx, "orders.order-submitted", OrderSubmitted{OrderID: id, Total: 42.5, SubmittedAt: time.Now().UTC()})
	must(err)
	fmt.Printf("PUBLISHED order %s (the broker confirmed the publish)\n", id)

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ok := consumed[id]
		mu.Unlock()
		if ok {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	mu.Lock()
	ok := consumed[id]
	mu.Unlock()
	if ok {
		fmt.Printf("CONSUMED order %s (the consumer processed it)\n", id)
	} else {
		fmt.Println("FAIL: the consumer did not process the message")
		failed = true
	}

	// 2. A message that breaks the contract is refused BEFORE anything is sent. Only the contract refusal counts; a transport error fails the run.
	_, err = producer.Publish(ctx, "orders.order-submitted", map[string]any{"orderId": "not-a-uuid", "total": -5, "submittedAt": "nope"})
	var contractErr *polytransit.ContractValidationError
	switch {
	case err == nil:
		fmt.Println("FAIL: an invalid message was accepted")
		failed = true
	case errors.As(err, &contractErr):
		fmt.Printf("REFUSED invalid message before sending: %d contract error(s)\n", len(contractErr.Errors))
	default:
		fmt.Println("FAIL: the publish failed for another reason:", err)
		failed = true
	}
	if failed {
		return 1 // returned (not os.Exit) so the deferred Stop calls run
	}
	return 0
}
