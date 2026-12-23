package contract

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"time"
	"unicode/utf8"
)

// Parse reads the value of a Kafka message. Everything it refuses is an ErrContract.
//
// The package uses encoding/json/v2 on purpose: version 1 matches field names without regard to
// case, so it would accept {"OrderId": ...}, which the TypeScript services refuse.
func Parse(value []byte) (Event, error) {
	if !jsontext.Value(value).IsValid(repeatedNames) {
		return Event{}, fmt.Errorf("%w: message value is not JSON", ErrContract)
	}
	var raw struct {
		ID          *string        `json:"id"`
		Type        *string        `json:"type"`
		Version     *integer       `json:"version"`
		Key         *string        `json:"key"`
		Source      *string        `json:"source"`
		OccurredAt  *string        `json:"occurredAt"`
		Payload     jsontext.Value `json:"payload"`
		Traceparent jsontext.Value `json:"traceparent"`
	}
	if err := json.Unmarshal(value, &raw, repeatedNames); err != nil {
		return Event{}, fmt.Errorf("%w: invalid envelope: %v", ErrContract, err)
	}
	c := checker{}
	envelope := Envelope{
		ID:         c.uuid("id", raw.ID),
		Type:       c.text("type", raw.Type, math.MaxInt),
		Version:    int(c.number("version", raw.Version, 1, maxSafeInteger)),
		Key:        c.text("key", raw.Key, math.MaxInt),
		Source:     c.text("source", raw.Source, math.MaxInt),
		OccurredAt: c.timestamp("occurredAt", raw.OccurredAt),
		Payload:    raw.Payload,
	}
	if c.err != nil {
		return Event{}, fmt.Errorf("%w: invalid envelope: %v", ErrContract, c.err)
	}
	// A malformed trace context is dropped, never a reason to refuse the message.
	var traceparent string
	if json.Unmarshal(raw.Traceparent, &traceparent) == nil && utf8.RuneCountInString(traceparent) <= 256 {
		envelope.Traceparent = traceparent
	}
	data, err := parsePayload(envelope.Kind(), raw.Payload)
	if err != nil {
		return Event{}, fmt.Errorf("%w: %v", ErrContract, err)
	}
	return Event{Envelope: envelope, Data: data}, nil
}

func parsePayload(kind Kind, value jsontext.Value) (any, error) {
	var raw struct {
		OrderID    *string  `json:"orderId"`
		CustomerID *string  `json:"customerId"`
		TotalCents *integer `json:"totalCents"`
		Reason     *string  `json:"reason"`
		Items      []struct {
			SKU            *string  `json:"sku"`
			Quantity       *integer `json:"quantity"`
			UnitPriceCents *integer `json:"unitPriceCents"`
		} `json:"items"`
	}
	switch kind {
	case OrderPlaced, OrderConfirmed, OrderCancelled:
	default:
		return nil, fmt.Errorf("unknown event %s", kind)
	}
	if err := json.Unmarshal(value, &raw, repeatedNames); err != nil {
		return nil, fmt.Errorf("invalid %s payload: %v", kind, err)
	}
	c := checker{}
	var data any
	orderID := c.uuid("orderId", raw.OrderID)
	switch kind {
	case OrderPlaced:
		placed := OrderPlacedPayload{
			OrderID:    orderID,
			CustomerID: c.text("customerId", raw.CustomerID, 64),
			TotalCents: c.number("totalCents", raw.TotalCents, 0, maxSafeInteger),
		}
		if len(raw.Items) < 1 || len(raw.Items) > 20 {
			c.fail("items", "must have 1 to 20 lines")
		}
		for i, item := range raw.Items {
			at := "items[" + strconv.Itoa(i) + "]."
			placed.Items = append(placed.Items, Item{
				SKU:            c.text(at+"sku", item.SKU, 64),
				Quantity:       int(c.number(at+"quantity", item.Quantity, 1, 10)),
				UnitPriceCents: c.number(at+"unitPriceCents", item.UnitPriceCents, 0, maxSafeInteger),
			})
		}
		data = placed
	case OrderConfirmed:
		data = OrderConfirmedPayload{OrderID: orderID}
	case OrderCancelled:
		reason := c.text("reason", raw.Reason, 64)
		if reason != "payment_failed" && reason != "payment_timeout" {
			c.fail("reason", "must be payment_failed or payment_timeout")
		}
		data = OrderCancelledPayload{OrderID: orderID, Reason: reason}
	}
	if c.err != nil {
		return nil, fmt.Errorf("invalid %s payload: %v", kind, c.err)
	}
	return data, nil
}

// JSON.parse keeps the last of two members with the same name; the default here is to refuse them.
var repeatedNames = jsontext.AllowDuplicateNames(true)

// integer accepts every spelling of a whole number that JavaScript reads as one, such as 2.0 and
// 2e3. Decoding into an int would refuse them.
type integer int64

const maxSafeInteger = 1<<53 - 1

func (n *integer) UnmarshalJSON(value []byte) error {
	f, err := strconv.ParseFloat(string(value), 64)
	if err != nil || f != math.Trunc(f) || math.Abs(f) > maxSafeInteger {
		return fmt.Errorf("%s is not a whole number", value)
	}
	*n = integer(f)
	return nil
}

// The forms accepted by the TypeScript services: RFC 9562 with hyphens. uuid.Parse also takes
// braces, a urn: prefix and 32 bare digits.
var uuidForm = regexp.MustCompile(
	`^(?:[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}` +
		`|00000000-0000-0000-0000-000000000000|ffffffff-ffff-ffff-ffff-ffffffffffff)$`)

// checker keeps the first thing that is wrong, so the callers read as a list of fields.
type checker struct{ err error }

func (c *checker) fail(field, problem string) {
	if c.err == nil {
		c.err = fmt.Errorf("%s %s", field, problem)
	}
}

func (c *checker) text(field string, value *string, limit int) string {
	if value == nil {
		c.fail(field, "is missing")
		return ""
	}
	if n := utf8.RuneCountInString(*value); n < 1 || n > limit {
		c.fail(field, "has a wrong length")
	}
	return *value
}

func (c *checker) uuid(field string, value *string) string {
	if value == nil || !uuidForm.MatchString(*value) {
		c.fail(field, "is not a UUID")
		return ""
	}
	return *value
}

func (c *checker) number(field string, value *integer, low, high int64) int64 {
	if value == nil {
		c.fail(field, "is missing")
		return 0
	}
	if n := int64(*value); n < low || n > high {
		c.fail(field, "is out of range")
	}
	return int64(*value)
}

func (c *checker) timestamp(field string, value *string) string {
	if value == nil {
		c.fail(field, "is missing")
		return ""
	}
	if _, err := time.Parse("2006-01-02T15:04:05Z", *value); err != nil {
		c.fail(field, "is not a UTC timestamp")
	}
	return *value
}
