// Command unvalidated publishes and consumes a message whose contract was never registered, with NO validation.
//
// Validation needs a contract in the registry; this is the explicit opt-in for when there is none yet. Only RabbitMQ is needed
// (no registry, no RegistryURL):
//
//	docker compose up -d --wait rabbitmq   # from the repository root
//	cd go && go run ./examples/unvalidated
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	m, err := polytransit.New(polytransit.Config{
		ApplicationName: "go-unvalidated",
		AMQPURL:         envOr("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost:5672/"),
		// No RegistryURL: every contract below is declared Unvalidated().
	})
	check(err)

	received := make(chan struct{})
	check(m.Publishes("scratch.note:1.0", polytransit.Unvalidated()))
	check(m.Consumes("scratch.note:1.0", func(ctx context.Context, msg *polytransit.Message) error {
		fmt.Printf("received (not validated): %s\n", msg.Payload)
		close(received)
		return nil
	}, polytransit.Unvalidated()))
	check(m.Start(ctx)) // logs a warning that scratch.note:1.0 is used without validation
	defer m.Stop(context.Background())

	// Any JSON object goes through. With a registered contract, a payload that broke it would be refused here.
	_, err = m.Publish(ctx, "scratch.note", map[string]any{"text": "hello", "anything": []int{1, 2, 3}})
	check(err)

	select {
	case <-received:
	case <-ctx.Done():
		log.Fatal("timed out waiting for the message")
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
