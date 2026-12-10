// Command loyalty is the Go service of the coffee-shop sample: it awards a loyalty point for every delivered drink.
//
// Consumes coffee.drink-delivered. It publishes nothing, so adding it changes none of the other services; it only
// shows that a new consumer gets its own queue and sees every delivery (fan-out).
//
//	docker compose --profile coffee up -d --build --wait   # runs it with the rest of the shop
//	cd go && go run ./examples/loyalty                      # or on its own, with the base stack up
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	m, err := polytransit.New(polytransit.Config{
		ApplicationName:     "loyalty-service",
		RegistryURL:         envOr("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050"),
		AMQPURL:             envOr("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost:5672/"),
		StartupRetryTimeout: 60 * time.Second, // wait for the registry and broker when started by Compose
	})
	if err != nil {
		slog.Error("configuration", "error", err)
		os.Exit(1)
	}

	var mu sync.Mutex
	points := 0
	if err := m.Consumes("coffee.drink-delivered:1.0", func(_ context.Context, msg *polytransit.Message) error {
		var d struct {
			OrderID string `json:"orderId"`
		}
		if err := msg.Decode(&d); err != nil {
			return err
		}
		mu.Lock()
		points++
		total := points
		mu.Unlock()
		slog.Info("point awarded", "order", d.OrderID, "totalPoints", total)
		return nil
	}); err != nil {
		slog.Error("declaring consumer", "error", err)
		os.Exit(1)
	}

	if err := m.Start(ctx); err != nil {
		slog.Error("start", "error", err)
		os.Exit(1)
	}
	slog.Info("loyalty-service ready")
	<-ctx.Done()
	_ = m.Stop(context.Background())
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
