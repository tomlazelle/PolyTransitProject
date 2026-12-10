// Command interop is the tiny CLI used by the cross-language interop matrix (interop/run.py).
//
//	interop consume <application-name>   prints READY, then one 'RECEIVED <contract> <orderId> <source>' per event and
//	                                     'COMMAND <orderId> <source>' per command
//	interop produce <source-name>        publishes one order-submitted and one order-cancelled, prints {"orderId": ...}
//	interop send <source-name> <endpoint> <order-id>   sends one orders.cancel-order command, prints {"orderId"} or {"error"}
//	interop respond <application-name>   env REQ_CONTRACT/RESP_CONTRACT (name:version); prints READY, answers {"n":N} with {"doubled":2N}
//	interop request <source-name> <endpoint>   sends {"n":21}; prints RESPONSE <json> | FAILED <code> | TIMEOUT | ENDPOINT-NOT-FOUND
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

const (
	submitted = "orders.order-submitted:1.0"
	cancelled = "orders.order-cancelled:1.0"
	cancelCmd = "orders.cancel-order:1.0"
)

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func newMessaging(app string) *polytransit.Messaging {
	m, err := polytransit.New(polytransit.Config{
		ApplicationName: app,
		RegistryURL:     getenv("POLYTRANSIT_REGISTRY_URL", "http://localhost:5050"),
		AMQPURL:         getenv("POLYTRANSIT_AMQP_URL", "amqp://guest:guest@localhost:5672/"),
		Logger:          slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})
	must(err)
	return m
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: interop consume|produce|send|respond|request <name> [args]")
		os.Exit(2)
	}
	mode, name := os.Args[1], os.Args[2]
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch mode {
	case "consume":
		consume(ctx, name)
	case "produce":
		produce(ctx, name)
	case "send":
		send(ctx, name, os.Args[3], os.Args[4])
	case "respond":
		respond(ctx, name)
	case "request":
		request(ctx, name, os.Args[3])
	default:
		fmt.Fprintln(os.Stderr, "unknown mode", mode)
		os.Exit(2)
	}
}

func orderID(msg *polytransit.Message) string {
	var p struct {
		OrderID string `json:"orderId"`
	}
	_ = msg.Decode(&p)
	return p.OrderID
}

func consume(ctx context.Context, app string) {
	m := newMessaging(app)
	on := func(_ context.Context, msg *polytransit.Message) error {
		fmt.Println("RECEIVED", msg.Contract.Name, orderID(msg), msg.Source)
		return nil
	}
	must(m.Consumes(submitted, on))
	must(m.Consumes(cancelled, on))
	must(m.Handles(cancelCmd, func(_ context.Context, msg *polytransit.Message) error {
		fmt.Println("COMMAND", orderID(msg), msg.Source)
		return nil
	}))
	must(m.Start(ctx))
	fmt.Println("READY")
	<-ctx.Done()
	_ = m.Stop(context.Background())
}

func produce(ctx context.Context, source string) {
	m := newMessaging(source)
	must(m.Publishes(submitted))
	must(m.Publishes(cancelled))
	must(m.Start(ctx))
	defer m.Stop(context.Background())
	id := uuid.NewString()
	_, err := m.Publish(ctx, "orders.order-submitted", map[string]any{"orderId": id, "total": 19.99, "submittedAt": "2026-10-02T20:30:00Z"})
	must(err)
	_, err = m.Publish(ctx, "orders.order-cancelled", map[string]any{"orderId": id, "reason": "interop", "cancelledAt": "2026-10-02T21:00:00Z"})
	must(err)
	out, _ := json.Marshal(map[string]string{"orderId": id})
	fmt.Println(string(out))
}

func send(ctx context.Context, source, endpoint, orderID string) {
	m := newMessaging(source)
	must(m.Sends(cancelCmd))
	must(m.Start(ctx))
	defer m.Stop(context.Background())
	_, err := m.Send(ctx, "orders.cancel-order", endpoint, map[string]any{"orderId": orderID, "reason": "interop"})
	switch {
	case err == nil:
		fmt.Printf("{\"orderId\": %q}\n", orderID)
	case errors.Is(err, polytransit.ErrEndpointNotFound):
		fmt.Println(`{"error": "EndpointNotFound"}`)
	default:
		must(err)
	}
}

func respond(ctx context.Context, app string) {
	m := newMessaging(app)
	must(m.Responds(os.Getenv("REQ_CONTRACT"), os.Getenv("RESP_CONTRACT"), func(_ context.Context, msg *polytransit.Message) (any, error) {
		var in struct {
			N int `json:"n"`
		}
		if err := msg.Decode(&in); err != nil {
			return nil, err
		}
		return map[string]any{"doubled": in.N * 2}, nil
	}))
	must(m.Start(ctx))
	fmt.Println("READY")
	<-ctx.Done()
	_ = m.Stop(context.Background())
}

func request(ctx context.Context, source, endpoint string) {
	m := newMessaging(source)
	req := os.Getenv("REQ_CONTRACT")
	must(m.Requests(req, os.Getenv("RESP_CONTRACT")))
	must(m.Start(ctx))
	defer m.Stop(context.Background())
	out, err := m.Request(ctx, strings.SplitN(req, ":", 2)[0], endpoint, map[string]any{"n": 21}, 20*time.Second)
	var failed *polytransit.RequestFailedError
	switch {
	case err == nil:
		fmt.Println("RESPONSE", string(out))
	case errors.Is(err, polytransit.ErrRequestTimeout):
		fmt.Println("TIMEOUT")
	case errors.As(err, &failed):
		fmt.Println("FAILED", failed.Code)
	case errors.Is(err, polytransit.ErrEndpointNotFound):
		fmt.Println("ENDPOINT-NOT-FOUND")
	default:
		must(err)
	}
}
