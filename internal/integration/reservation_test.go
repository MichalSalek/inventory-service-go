package integration

import (
	"context"
	"sync"
	"testing"
	"uuid"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/reservation"
)

func stock(t *testing.T, sku string, available int) {
	t.Helper()
	if _, err := pool.Exec(t.Context(), `INSERT INTO stock (sku, available) VALUES ($1, $2)`, sku, available); err != nil {
		t.Fatal(err)
	}
}

func available(t *testing.T, sku string) (level int) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), `SELECT available FROM stock WHERE sku = $1`, sku).Scan(&level); err != nil {
		t.Fatal(err)
	}
	return level
}

func status(t *testing.T, orderID string) (value string) {
	t.Helper()
	if err := pool.QueryRow(t.Context(), `SELECT status::text FROM reservation WHERE order_id = $1::uuid`, orderID).Scan(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func newOrder(lines ...contract.Item) contract.OrderPlacedPayload {
	return contract.OrderPlacedPayload{OrderID: uuid.NewV4().String(), CustomerID: "customer", Items: lines, TotalCents: 100}
}

// race runs the orders at the same moment and counts the outcomes.
func race(t *testing.T, orders []contract.OrderPlacedPayload) map[reservation.Outcome]int {
	t.Helper()
	service := reservation.New(pool, func() {})
	outcomes := make([]reservation.Outcome, len(orders))
	start := make(chan struct{})
	var group sync.WaitGroup
	for i, order := range orders {
		group.Go(func() {
			<-start
			outcome, err := service.Reserve(context.Background(), uuid.NewV4().String(), order)
			if err != nil {
				t.Errorf("order %d: %v", i, err)
			}
			outcomes[i] = outcome
		})
	}
	close(start)
	group.Wait()
	counts := map[reservation.Outcome]int{}
	for _, outcome := range outcomes {
		counts[outcome]++
	}
	return counts
}

func TestSellsExactlyTheStockWhen200OrdersRaceFor10Units(t *testing.T) {
	stock(t, "flash-item", 10)
	orders := make([]contract.OrderPlacedPayload, 200)
	for i := range orders {
		orders[i] = newOrder(contract.Item{SKU: "flash-item", Quantity: 1})
	}
	counts := race(t, orders)
	if counts[reservation.Reserved] != 10 || counts[reservation.Rejected] != 190 || available(t, "flash-item") != 0 {
		t.Errorf("got %v and %d units left", counts, available(t, "flash-item"))
	}
}

func TestTakesAllLinesOfAnOrderOrNone(t *testing.T) {
	stock(t, "line-a", 5)
	stock(t, "line-b", 1)
	order := newOrder(contract.Item{SKU: "line-a", Quantity: 2}, contract.Item{SKU: "line-b", Quantity: 2})
	outcome, err := reservation.New(pool, func() {}).Reserve(t.Context(), uuid.NewV4().String(), order)
	if err != nil || outcome != reservation.Rejected {
		t.Fatalf("got %s, %v", outcome, err)
	}
	if left := available(t, "line-a"); left != 5 {
		t.Errorf("%d units of line-a left, want 5", left)
	}
	if got := status(t, order.OrderID); got != "REJECTED" {
		t.Errorf("status %s", got)
	}
}

func TestDoesNotDeadlockOnOrdersThatListProductsInOppositeOrder(t *testing.T) {
	stock(t, "pair-a", 1000)
	stock(t, "pair-b", 1000)
	a, b := contract.Item{SKU: "pair-a", Quantity: 1}, contract.Item{SKU: "pair-b", Quantity: 1}
	orders := make([]contract.OrderPlacedPayload, 100)
	for i := range orders {
		orders[i] = newOrder(a, b)
		if i%2 == 1 {
			orders[i] = newOrder(b, a)
		}
	}
	if counts := race(t, orders); counts[reservation.Reserved] != 100 {
		t.Errorf("got %v", counts)
	}
	if a, b := available(t, "pair-a"), available(t, "pair-b"); a != 900 || b != 900 {
		t.Errorf("%d and %d units left, want 900 of each", a, b)
	}
}

func TestAppliesEveryMessageOnce(t *testing.T) {
	stock(t, "redelivered", 3)
	service := reservation.New(pool, func() {})
	order := newOrder(contract.Item{SKU: "redelivered", Quantity: 2})
	placed := uuid.NewV4().String()
	for i, want := range []reservation.Outcome{reservation.Reserved, reservation.Duplicate} {
		if outcome, err := service.Reserve(t.Context(), placed, order); err != nil || outcome != want {
			t.Fatalf("delivery %d: got %s, %v, want %s", i+1, outcome, err, want)
		}
	}
	if left := available(t, "redelivered"); left != 1 {
		t.Errorf("%d units left after the reservation, want 1", left)
	}
	cancelled := uuid.NewV4().String()
	for _, message := range []string{cancelled, cancelled, uuid.NewV4().String()} {
		if _, err := service.Release(t.Context(), message, order.OrderID); err != nil {
			t.Fatal(err)
		}
	}
	if left := available(t, "redelivered"); left != 3 {
		t.Errorf("%d units left after three cancellations, want 3", left)
	}
	if err := service.Commit(t.Context(), uuid.NewV4().String(), order.OrderID); err != nil {
		t.Fatal(err)
	}
	if got := status(t, order.OrderID); got != "RELEASED" {
		t.Errorf("a late confirmation changed the status to %s", got)
	}
}

func TestSaysWhyAnOrderWasRejected(t *testing.T) {
	stock(t, "sold-out", 0)
	for sku, want := range map[string]contract.Reason{"sold-out": contract.OutOfStock, "never-heard-of": contract.UnknownSKU} {
		order := newOrder(contract.Item{SKU: sku, Quantity: 1})
		if _, err := reservation.New(pool, func() {}).Reserve(t.Context(), uuid.NewV4().String(), order); err != nil {
			t.Fatal(err)
		}
		var got string
		err := pool.QueryRow(t.Context(), `SELECT payload->'payload'->>'reason' FROM outbox_event
			WHERE payload->>'key' = $1`, order.OrderID).Scan(&got)
		if err != nil || got != string(want) {
			t.Errorf("%s: got %q, %v, want %s", sku, got, err, want)
		}
	}
}

func TestWakesTheRelayOnlyAfterACommittedEvent(t *testing.T) {
	stock(t, "woken", 1)
	calls := 0
	service := reservation.New(pool, func() { calls++ })
	order := newOrder(contract.Item{SKU: "woken", Quantity: 1})
	event := func(data any) contract.Event {
		return contract.Event{Envelope: contract.Envelope{ID: uuid.NewV4().String()}, Data: data}
	}
	placed := event(order)
	for _, step := range []struct {
		name  string
		event contract.Event
		want  int
	}{
		{"an order", placed, 1},
		{"the same order again", placed, 1},
		{"an order that is refused", event(newOrder(contract.Item{SKU: "woken", Quantity: 1})), 2},
		{"a confirmation, which has no answer", event(contract.OrderConfirmedPayload{OrderID: order.OrderID}), 2},
		{"a cancellation that comes too late", event(contract.OrderCancelledPayload{OrderID: order.OrderID}), 2},
	} {
		if err := service.Handle(t.Context(), step.event); err != nil {
			t.Fatal(err)
		}
		if calls != step.want {
			t.Errorf("after %s: woken %d times, want %d", step.name, calls, step.want)
		}
	}
}
