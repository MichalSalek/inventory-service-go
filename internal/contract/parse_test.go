package contract

import (
	"encoding/json/v2"
	"errors"
	"reflect"
	"strings"
	"testing"
)

const (
	id    = "0b9f7c3e-5a53-4f0e-9d0e-0a4c5b8f1a11"
	order = "7d1f6b52-8f6e-4a0e-8a53-3c1d2e4f5a66"
	valid = `{"id":"` + id + `","type":"OrderPlaced","version":1,"key":"` + order + `","source":"orders",` +
		`"occurredAt":"2026-12-23T10:00:00.000Z","payload":{"orderId":"` + order + `","customerId":"c-1",` +
		`"items":[{"sku":"brass-lamp","quantity":2,"unitPriceCents":4900}],"totalCents":9800}}`
)

func TestParseReadsAnOrder(t *testing.T) {
	event, err := Parse([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	want := OrderPlacedPayload{
		OrderID: order, CustomerID: "c-1", TotalCents: 9800,
		Items: []Item{{SKU: "brass-lamp", Quantity: 2, UnitPriceCents: 4900}},
	}
	if event.ID != id || event.Kind() != OrderPlaced || !reflect.DeepEqual(event.Data, want) {
		t.Errorf("got %+v", event)
	}
}

// The accepted and refused messages are the ones the TypeScript parser accepts and refuses.
func TestParseDrawsTheLineWhereTheOtherServicesDo(t *testing.T) {
	edit := func(old, new string) string {
		if !strings.Contains(valid, old) {
			t.Fatalf("%q is not in the message", old)
		}
		return strings.Replace(valid, old, new, 1)
	}
	for name, message := range map[string]string{
		"whole number with a fraction part": edit(`"quantity":2`, `"quantity":2.0`),
		"whole number with an exponent":     edit(`"totalCents":9800`, `"totalCents":98e2`),
		"unknown field":                     edit(`"key"`, `"colour":"red","key"`),
		"malformed trace context":           edit(`"key"`, `"traceparent":7,"key"`),
		"timestamp without a fraction":      edit(`10:00:00.000Z`, `10:00:00Z`),
		"the same field twice":              edit(`"key"`, `"key":"x","key"`),
		"an earlier copy of another type":   edit(`"key"`, `"key":7,"key"`),
		"zero price":                        edit(`"unitPriceCents":4900`, `"unitPriceCents":0`),
		"nil UUID":                          edit(id, "00000000-0000-0000-0000-000000000000"),
		"field of another event":            edit(`"payload":{`, `"payload":{"reason":5,`),
		"broken text in an unknown field":   edit(`"key"`, `"colour":"\ud800","key"`),
		"customer of 64 emoji":              edit(`"c-1"`, `"`+strings.Repeat("\U0001F4A1", 64)+`"`),
	} {
		if _, err := Parse([]byte(message)); err != nil {
			t.Errorf("%s: refused: %v", name, err)
		}
	}
	for name, message := range map[string]string{
		"not JSON":                      `{not json`,
		"empty":                         ``,
		"field name in another case":    edit(`"orderId"`, `"OrderId"`),
		"unknown type":                  edit(`OrderPlaced`, `OrderShipped`),
		"unknown version":               edit(`"version":1`, `"version":2`),
		"UUID without hyphens":          edit(id, strings.ReplaceAll(id, "-", "")),
		"UUID with braces":              edit(id, "{"+id+"}"),
		"timestamp without seconds":     edit(`10:00:00.000Z`, `10:00Z`),
		"timestamp with a short hour":   edit(`T10:00:00.000Z`, `T9:00:00Z`),
		"timestamp with a comma":        edit(`10:00:00.000Z`, `10:00:00,5Z`),
		"timestamp on 30 February":      edit(`2026-12-23`, `2026-02-30`),
		"customer of 65 emoji":          edit(`"c-1"`, `"`+strings.Repeat("\U0001F4A1", 65)+`"`),
		"timestamp with an offset":      edit(`10:00:00.000Z`, `10:00:00.000+01:00`),
		"quantity of zero":              edit(`"quantity":2`, `"quantity":0`),
		"quantity above the limit":      edit(`"quantity":2`, `"quantity":11`),
		"half a product":                edit(`"quantity":2`, `"quantity":1.5`),
		"number as text":                edit(`"totalCents":9800`, `"totalCents":"9800"`),
		"missing price":                 edit(`,"unitPriceCents":4900`, ``),
		"null price":                    edit(`"unitPriceCents":4900`, `"unitPriceCents":null`),
		"no lines":                      edit(`[{"sku":"brass-lamp","quantity":2,"unitPriceCents":4900}]`, `[]`),
		"empty customer":                edit(`"c-1"`, `""`),
		"SKU above the limit":           edit(`brass-lamp`, strings.Repeat("x", 65)),
		"amount beyond a safe integer":  edit(`"totalCents":9800`, `"totalCents":9007199254740993`),
		"payload that is not an object": edit(`"payload":{`, `"payload":7,"other":{`),
	} {
		if _, err := Parse([]byte(message)); !errors.Is(err, ErrContract) {
			t.Errorf("%s: accepted, or refused with another error: %v", name, err)
		}
	}
}

func TestNewWritesWhatTheOtherServicesRead(t *testing.T) {
	event, err := New(InventoryRejected, order, InventoryRejectedPayload{OrderID: order, SKU: "candle", Reason: OutOfStock})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	for _, part := range []string{
		`"type":"InventoryRejected"`, `"version":1`, `"key":"` + order + `"`, `"source":"inventory"`,
		`"payload":{"orderId":"` + order + `","sku":"candle","reason":"out_of_stock"}`,
	} {
		if !strings.Contains(string(encoded), part) {
			t.Errorf("%s is missing in %s", part, encoded)
		}
	}
	if strings.Contains(string(encoded), "traceparent") {
		t.Errorf("an event without a trace must not carry an empty one: %s", encoded)
	}
	if !uuidForm.MatchString(event.ID) {
		t.Errorf("id %q is not a UUID the other services accept", event.ID)
	}
}
