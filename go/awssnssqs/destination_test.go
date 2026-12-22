package awssnssqs

import "testing"

// The span's messaging.destination.name is the real SNS topic or SQS queue (the prefix is configurable).
func TestDestinationsAreTheRealEntities(t *testing.T) {
	tr, err := New("shop", Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := tr.EventDestination("orders.order-submitted"); err != nil || got != "pt-orders_porder-submitted" {
		t.Fatalf("event = %q, %v", got, err)
	}
	if got, err := tr.CommandDestination("billing", "orders.pay"); err != nil || got != "pt-billing__orders_ppay__cmd" {
		t.Fatalf("command = %q, %v", got, err)
	}
	custom, _ := New("shop", Options{NamePrefix: "dev-"})
	if got, _ := custom.EventDestination("orders"); got != "dev-orders" {
		t.Fatalf("prefixed event = %q", got)
	}
}
