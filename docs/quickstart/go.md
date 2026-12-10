# Quickstart: Go

Needs Go 1.26+, and a broker and registry running ([overview](README.md#before-you-start-the-contract-and-a-local-broker)).

```bash
mkdir order-app && cd order-app && go mod init order-app
go get github.com/tomlazelle/PolyTransitProject/go
```

## Define

The contract is the JSON Schema file in [`contracts/orders/order-submitted/1.0.json`](../../contracts/orders/order-submitted/1.0.json); the
registry serves it. In Go the payload is any value that marshals to JSON that satisfies it, such as a struct:

```go
type OrderSubmitted struct {
	OrderID     string    `json:"orderId"`
	Total       float64   `json:"total"`
	SubmittedAt time.Time `json:"submittedAt"`
}
```

## Publish and consume

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	polytransit "github.com/tomlazelle/PolyTransitProject/go"
)

func main() {
	ctx := context.Background()
	m, _ := polytransit.New(polytransit.Config{
		ApplicationName: "go-orders",
		RegistryURL:     "http://localhost:5050",
		AMQPURL:         "amqp://guest:guest@localhost/",
	})

	m.Publishes("orders.order-submitted:1.0")
	m.Consumes("orders.order-submitted:1.0", func(ctx context.Context, msg *polytransit.Message) error {
		var order OrderSubmitted
		if err := msg.Decode(&order); err != nil {
			return err // retried, then moved to the error queue
		}
		fmt.Println("order", order.OrderID, "total", order.Total, "from", msg.Source)
		return nil
	})

	if err := m.Start(ctx); err != nil { // fetches the contract, connects, declares topology
		panic(err)
	}
	defer m.Stop(ctx)

	_, err := m.Publish(ctx, "orders.order-submitted", OrderSubmitted{
		OrderID: uuid.NewString(), Total: 19.99, SubmittedAt: time.Now().UTC(),
	})
	if err != nil { // a payload that breaks the contract is refused before anything is sent
		panic(err)
	}
	time.Sleep(time.Second)
}
```

`Publish` returns only after the broker confirmed the message. The same message is consumed by the .NET, Python and TypeScript
SDKs, and theirs by yours. A runnable copy lives in [`go/examples/quickstart`](../../go/examples/quickstart/main.go); the full
feature list is in [`go/README.md`](../../go/README.md).
