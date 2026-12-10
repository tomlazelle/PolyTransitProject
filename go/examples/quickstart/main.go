// Command quickstart publishes an order and consumes it in the same process. Validation needs a registered contract: the Compose
// registry seeds orders.order-submitted:1.0 for development (examples/unvalidated shows the explicit opt-out).
//
//	docker compose up -d --wait rabbitmq contract-registry   # from the repository root
//	cd go && go run ./examples/quickstart
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/google/uuid"
	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	m, err := polytransit.New(polytransit.Config{
		ApplicationName: "go-quickstart",
		RegistryURL:     envOr("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050"),
		AMQPURL:         envOr("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost:5672/"),
	})
	check(err)

	// Declare what this application publishes and consumes before Start; the contracts are fetched from the registry once, at startup.
	check(m.Publishes("orders.order-submitted:1.0"))
	received := make(chan struct{})
	check(m.Consumes("orders.order-submitted:1.0", func(ctx context.Context, msg *polytransit.Message) error {
		var order struct {
			OrderID string  `json:"orderId"`
			Total   float64 `json:"total"`
		}
		if err := msg.Decode(&order); err != nil {
			return err // a failing handler is retried, then moved to the error queue
		}
		fmt.Printf("received order %s (%.2f) from %s\n", order.OrderID, order.Total, msg.Source)
		close(received)
		return nil
	}))
	check(m.Start(ctx))
	defer m.Stop(context.Background())

	// The payload is validated against the contract before anything is sent; nil means the broker confirmed the message.
	id, err := m.Publish(ctx, "orders.order-submitted", map[string]any{
		"orderId": uuid.NewString(), "total": 19.99, "submittedAt": time.Now().UTC().Format(time.RFC3339),
	})
	check(err)
	fmt.Println("published message", id)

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
