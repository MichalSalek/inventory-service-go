// Package contract holds the events this service exchanges with the rest of the platform, and the
// rules that decide whether a message is one of them. The rules are the same as in the TypeScript
// packages/contracts of ecommerce-order-platform: a message one side accepts and the other sends to
// the dead-letter topic would split the system in two.
package contract

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
	"uuid"
)

// Kind is the type and version of an event. A new version is added next to the old one, which stays
// for as long as a message of that version can still be read from a topic.
type Kind struct {
	Type    string
	Version int
}

func (k Kind) String() string { return fmt.Sprintf("%s@%d", k.Type, k.Version) }

var (
	OrderPlaced       = Kind{"OrderPlaced", 1}
	OrderConfirmed    = Kind{"OrderConfirmed", 1}
	OrderCancelled    = Kind{"OrderCancelled", 1}
	InventoryReserved = Kind{"InventoryReserved", 1}
	InventoryRejected = Kind{"InventoryRejected", 1}
	InventoryReleased = Kind{"InventoryReleased", 1}
)

// ErrContract marks a message that no retry can fix. The consumer sends it straight to the
// dead-letter topic.
var ErrContract = errors.New("contract violation")

// Envelope is what travels in the value of a Kafka message and in outbox_event.payload.
type Envelope struct {
	ID         string         `json:"id"`
	Type       string         `json:"type"`
	Version    int            `json:"version"`
	Key        string         `json:"key"`
	Source     string         `json:"source"`
	OccurredAt string         `json:"occurredAt"`
	Payload    jsontext.Value `json:"payload"`
	// W3C trace context of the transaction that wrote the event.
	Traceparent string `json:"traceparent,omitempty"`
}

func (e Envelope) Kind() Kind { return Kind{e.Type, e.Version} }

// Event is a message that passed Parse: the envelope and its payload, which is one of
// OrderPlacedPayload, OrderConfirmedPayload, OrderCancelledPayload, or nil for an event of the
// platform this service has no use for.
type Event struct {
	Envelope
	Data any
}

type Item struct {
	SKU            string `json:"sku"`
	Quantity       int    `json:"quantity"`
	UnitPriceCents int64  `json:"unitPriceCents"`
}

type OrderPlacedPayload struct {
	OrderID    string `json:"orderId"`
	CustomerID string `json:"customerId"`
	Items      []Item `json:"items"`
	TotalCents int64  `json:"totalCents"`
}

type OrderConfirmedPayload struct {
	OrderID string `json:"orderId"`
}

type OrderCancelledPayload struct {
	OrderID string `json:"orderId"`
	Reason  string `json:"reason"`
}

type InventoryReservedPayload struct {
	OrderID    string `json:"orderId"`
	CustomerID string `json:"customerId"`
	TotalCents int64  `json:"totalCents"`
}

type InventoryRejectedPayload struct {
	OrderID string `json:"orderId"`
	SKU     string `json:"sku"`
	Reason  Reason `json:"reason"`
}

type InventoryReleasedPayload struct {
	OrderID string `json:"orderId"`
}

// Reason says why an order was not reserved.
type Reason string

const (
	OutOfStock Reason = "out_of_stock"
	UnknownSKU Reason = "unknown_sku"
)

const source = "inventory"

// New wraps a payload of this service in an envelope. Every event is keyed by the order id, so the
// events of one order share a partition and keep their order there.
func New(kind Kind, orderID string, payload any) (Envelope, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, fmt.Errorf("encode %s: %w", kind, err)
	}
	return Envelope{
		ID:         uuid.NewV4().String(),
		Type:       kind.Type,
		Version:    kind.Version,
		Key:        orderID,
		Source:     source,
		OccurredAt: time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		Payload:    raw,
	}, nil
}
