package integration

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/MichalSalek/inventory-service-go/internal/config"
	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/service"
)

// start runs the whole service and returns its address and a function that stops it.
func start(t *testing.T) (address string, stop func() error) {
	t.Helper()
	port := freePort()
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() {
		stopped <- service.Run(ctx, config.Config{Port: port, DatabaseURL: databaseURL, DatabasePool: 10, Kafka: kafka, CreateTopics: true}, quiet)
	}()
	address = fmt.Sprintf("http://127.0.0.1:%d", port)
	eventually(t, "the service to be ready", func() bool {
		response, err := http.Get(address + "/health")
		if err != nil {
			return false
		}
		defer response.Body.Close()
		return response.StatusCode == http.StatusOK
	})
	return address, func() error { cancel(); return <-stopped }
}

func call(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, string(answer)
}

func TestServesAnswersAndStopsWithNothingLeftBehind(t *testing.T) {
	address, stop := start(t)
	for _, c := range []struct {
		method, path, body string
		status             int
		answer             string
	}{
		{"PUT", "/stock/service-item", `{"available":7}`, 200, `{"sku":"service-item","available":7}`},
		{"GET", "/stock/service-item", ``, 200, `{"sku":"service-item","available":7}`},
		{"GET", "/stock/nothing-here", ``, 404, `{"message":"sku nothing-here not found","error":"Not Found","statusCode":404}`},
		{"PUT", "/stock/service-item", `{"available":-1}`, 400, `"statusCode":400`},
		{"PUT", "/stock/service-item", `{"available":1.5}`, 400, `"statusCode":400`},
		{"PUT", "/stock/service-item", `{"Available":1}`, 400, `"statusCode":400`},
		{"PUT", "/stock/service-item", `{`, 400, `"statusCode":400`},
		{"PUT", "/stock/service-item", `{"available":1,"x":"` + strings.Repeat("x", 101<<10) + `"}`, 413, `"statusCode":413`},
		{"PUT", "/stock/" + strings.Repeat("x", 65), `{"available":1}`, 400, `"statusCode":400`},
		{"DELETE", "/stock/service-item", ``, 404, `"message":"Cannot DELETE /stock/service-item"`},
		{"GET", "/health/live", ``, 200, `{"status":"ok"}`},
		{"GET", "/docs-json", ``, 200, `"openapi"`},
		{"GET", "/metrics", ``, 200, `http_server_request_duration_seconds_count{method="GET",route="/stock/:sku",status_code="404"} 1`},
	} {
		status, answer := call(t, c.method, address+c.path, c.body)
		if status != c.status || !strings.Contains(answer, c.answer) {
			t.Errorf("%s %s: got %d %.300s", c.method, c.path, status, answer)
		}
	}

	// Orders are still arriving when the service is told to stop. Whatever it has accepted must
	// leave the outbox before the process ends, or stay unread for the next instance.
	const orders = 40
	mine := map[string]bool{}
	for range orders {
		order := newOrder(contract.Item{SKU: "service-item", Quantity: 1})
		mine[order.OrderID] = true
		payload, err := json.Marshal(order)
		if err != nil {
			t.Fatal(err)
		}
		send(t, record(t, contract.OrdersTopic, 0, contract.Envelope{
			ID: uuid.NewV4().String(), Type: "OrderPlaced", Version: 1, Key: order.OrderID, Source: "orders",
			OccurredAt: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"), Payload: payload,
		}))
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if n := pending(t, contract.InventoryTopic); n != 0 {
		t.Errorf("%d events left in the outbox", n)
	}
	_, stop = start(t)
	eventually(t, "the next instance to finish the orders", func() bool {
		var handled int
		err := pool.QueryRow(t.Context(), `SELECT count(*) FROM reservation WHERE items->0->>'sku' = 'service-item'`).Scan(&handled)
		return err == nil && handled == orders
	})
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if left := available(t, "service-item"); left != 0 {
		t.Errorf("%d units left, want 0", left)
	}
	var published int64
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox_event WHERE topic = $1 AND published_at IS NOT NULL`,
		contract.InventoryTopic).Scan(&published); err != nil {
		t.Fatal(err)
	}
	outcomes := map[string]int{}
	for _, r := range read(t, contract.InventoryTopic, int(published)) {
		if mine[string(r.Key)] {
			outcomes[header(r, "event-type")]++
		}
	}
	if outcomes["InventoryReserved@1"] != 7 || outcomes["InventoryRejected@1"] != orders-7 {
		t.Errorf("published %v", outcomes)
	}
}
