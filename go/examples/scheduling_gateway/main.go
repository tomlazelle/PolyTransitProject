// Command scheduling_gateway schedules an event through the PolyTransit scheduling gateway and receives it when it is due (PT-641: the native PostgreSQL
// scheduler; the same client serves Hangfire and Quartz).
//
//	POLYTRANSIT_GATEWAY_BACKEND=postgres docker compose --profile gateway up -d --build --wait   # from the repository root
//	cd go && go run ./examples/scheduling_gateway
//
// The gateway listens on http://localhost:5052 (auth disabled in the compose file; a real deployment sets POLYTRANSIT_SCHEDULING_TOKEN). 202 means durable,
// not delivered: the message is published, once the due time passes, by the gateway's dispatcher, at-least-once with the message id returned here.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	registry := envOr("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050")

	var delivered atomic.Bool
	m, err := polytransit.New(polytransit.Config{ApplicationName: "go-sched-demo", RegistryURL: registry, AMQPURL: envOr("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost/")})
	check(err)
	check(m.Consumes("orders.order-cancelled:1.0", func(ctx context.Context, msg *polytransit.Message) error {
		fmt.Println("delivered: message", msg.MessageID)
		delivered.Store(true)
		return nil
	}))
	check(m.Start(ctx))
	defer m.Stop(context.Background())

	provider, err := polytransit.CreateProvider("native", map[string]any{"baseUrl": envOr("POLYTRANSIT_SCHEDULING_GATEWAY_URL", "http://localhost:5052"), "token": os.Getenv("POLYTRANSIT_SCHEDULING_TOKEN")})
	check(err)
	s, err := polytransit.NewScheduler(polytransit.SchedulerConfig{Provider: provider, RegistryURL: registry})
	check(err)
	check(s.Events("orders.order-cancelled:1.0"))
	check(s.Start(ctx))
	defer s.Close(context.Background())

	orderID := uuid.NewString()
	payload := map[string]string{"orderId": orderID, "reason": "payment window expired", "cancelledAt": "2030-01-01T00:00:00Z"}
	r, err := s.ScheduleEvent(ctx, "orders.order-cancelled", payload, time.Now().Add(5*time.Second), polytransit.WithIdempotencyKey("expire:"+orderID))
	check(err)
	fmt.Println("scheduled:", r.ID, r.Outcome, "message", r.MessageID)
	for i := 0; i < 60 && !delivered.Load(); i++ {
		time.Sleep(500 * time.Millisecond)
	}
	info, err := s.GetStatus(ctx, string(r.ID))
	check(err)
	fmt.Println("status:", info.Status)
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
