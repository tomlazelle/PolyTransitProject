package azureservicebus

import "testing"

// The span's messaging.destination.name is the real topic or queue.
func TestDestinationsAreTheRealEntities(t *testing.T) {
	tr, err := New("shop", Options{ConnectionString: "Endpoint=sb://x/;SharedAccessKeyName=a;SharedAccessKey=b"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := tr.EventDestination("orders.order-submitted"); err != nil || got != "orders.order-submitted" {
		t.Fatalf("event = %q, %v", got, err)
	}
	if got, err := tr.CommandDestination("billing", "orders.pay"); err != nil || got != "billing/orders.pay._command" {
		t.Fatalf("command = %q, %v", got, err)
	}
}
