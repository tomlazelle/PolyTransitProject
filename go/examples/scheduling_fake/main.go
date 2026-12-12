// Command scheduling_fake shows the whole scheduling API and every outcome with the in-memory provider: no broker, registry or database (PT-640).
//
//	cd go && go run ./examples/scheduling_fake
//
// Swap FakeScheduleProvider for a real provider (the HTTP scheduling gateway, PT-641..643) and the application code below does not change.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

const schema = `{"type":"object","required":["orderId"],"properties":{"orderId":{"type":"string"}},"additionalProperties":false}`

func main() {
	ctx := context.Background()
	provider := polytransit.NewFakeScheduleProvider()
	s, err := polytransit.NewScheduler(polytransit.SchedulerConfig{
		Provider: provider,
		Schemas:  map[string][]byte{"orders.order-cancelled:1.0": []byte(schema)}, // real apps: RegistryURL: "http://registry:5050"
	})
	check(err)
	check(s.Events("orders.order-cancelled:1.0"))
	check(s.Start(ctx))
	defer s.Close(ctx)

	due := time.Now().Add(30 * time.Minute) // a time.Time is an absolute instant: there is no "local time" to get wrong
	payload := map[string]string{"orderId": "o-1"}
	first, err := s.ScheduleEvent(ctx, "orders.order-cancelled", payload, due, polytransit.WithIdempotencyKey("cancel-o-1"))
	check(err)
	again, err := s.ScheduleEvent(ctx, "orders.order-cancelled", payload, due, polytransit.WithIdempotencyKey("cancel-o-1"))
	check(err)
	fmt.Println("create:", first.Outcome, "| retry with the same key:", again.Outcome, "| same schedule:", first.ID == again.ID)

	moved, err := s.Reschedule(ctx, string(first.ID), due.Add(5*time.Minute))
	check(err)
	fmt.Println("reschedule:", moved.Outcome, moved.DueAtUTC.Format(time.RFC3339Nano))

	check(provider.BeginDispatch(string(first.ID))) // what a backend worker does when the time comes
	outcome, err := s.Cancel(ctx, string(first.ID))
	check(err)
	fmt.Println("cancel while dispatching:", outcome) // tooLate: it may already be delivered
	check(provider.CompleteDispatch(string(first.ID)))
	info, err := s.GetStatus(ctx, string(first.ID))
	check(err)
	fmt.Println("status:", info.Status) // dispatched = the broker confirmed the publish
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
