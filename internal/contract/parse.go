package contract

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"time"
	"unicode/utf16"
)

// Parse reads the value of a Kafka message. Everything it refuses is an ErrContract.
//
// The package uses encoding/json/v2 on purpose: version 1 matches field names without regard to
// case, so it would accept {"OrderId": ...}, which the TypeScript services refuse.
func Parse(value []byte) (Event, error) {
	if !jsontext.Value(value).IsValid(Lenient) {
		return Event{}, fmt.Errorf("%w: message value is not JSON", ErrContract)
	}
	var raw struct {
		ID          *string        `json:"id"`
		Type        *string        `json:"type"`
		Version     *Integer       `json:"version"`
		Key         *string        `json:"key"`
		Source      *string        `json:"source"`
		OccurredAt  *string        `json:"occurredAt"`
		Payload     jsontext.Value `json:"payload"`
		Traceparent jsontext.Value `json:"traceparent"`
	}
	if err := json.Unmarshal(value, &raw, Lenient); err != nil {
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
	if json.Unmarshal(raw.Traceparent, &traceparent) == nil && Length(traceparent) <= 256 {
		envelope.Traceparent = traceparent
	}
	data, err := parsePayload(envelope.Kind(), raw.Payload)
	if err != nil {
		return Event{}, fmt.Errorf("%w: %v", ErrContract, err)
	}
	return Event{Envelope: envelope, Data: data}, nil
}

// parsePayload reads each kind into fields of its own. A field that belongs to another kind is then
// an unknown one, and those are ignored whatever is in them.
func parsePayload(kind Kind, value jsontext.Value) (any, error) {
	c := checker{}
	var data any
	switch kind {
	case OrderPlaced:
		var raw struct {
			OrderID    *string  `json:"orderId"`
			CustomerID *string  `json:"customerId"`
			TotalCents *Integer `json:"totalCents"`
			Items      []struct {
				SKU            *string  `json:"sku"`
				Quantity       *Integer `json:"quantity"`
				UnitPriceCents *Integer `json:"unitPriceCents"`
			} `json:"items"`
		}
		c.decode(value, &raw)
		placed := OrderPlacedPayload{
			OrderID:    c.uuid("orderId", raw.OrderID),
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
		var raw struct {
			OrderID *string `json:"orderId"`
		}
		c.decode(value, &raw)
		data = OrderConfirmedPayload{OrderID: c.uuid("orderId", raw.OrderID)}
	case OrderCancelled:
		var raw struct {
			OrderID *string `json:"orderId"`
			Reason  *string `json:"reason"`
		}
		c.decode(value, &raw)
		cancelled := OrderCancelledPayload{
			OrderID: c.uuid("orderId", raw.OrderID),
			Reason:  c.text("reason", raw.Reason, math.MaxInt),
		}
		if cancelled.Reason != "payment_failed" && cancelled.Reason != "payment_timeout" {
			c.fail("reason", "must be payment_failed or payment_timeout")
		}
		data = cancelled
	default:
		return nil, fmt.Errorf("unknown event %s", kind)
	}
	if c.err != nil {
		return nil, fmt.Errorf("invalid %s payload: %v", kind, c.err)
	}
	return data, nil
}

// Lenient lists what JSON.parse lets pass and this package refuses by default: a name given twice
// (the last one counts) and text that is not valid Unicode.
var Lenient = json.JoinOptions(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))

// Integer accepts every spelling of a whole number that JavaScript reads as one, such as 2.0 and
// 2e3. Decoding into an int would refuse them.
type Integer int64

const maxSafeInteger = 1<<53 - 1

func (n *Integer) UnmarshalJSON(value []byte) error {
	f, err := strconv.ParseFloat(string(value), 64)
	if err != nil || f != math.Trunc(f) || math.Abs(f) > maxSafeInteger {
		return fmt.Errorf("%s is not a whole number", value)
	}
	*n = Integer(f)
	return nil
}

// The forms accepted by the TypeScript services: RFC 9562 with hyphens. uuid.Parse also takes
// braces, a urn: prefix and 32 bare digits.
var uuidForm = regexp.MustCompile(
	`^(?:[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}` +
		`|00000000-0000-0000-0000-000000000000|ffffffff-ffff-ffff-ffff-ffffffffffff)$`)

var timestampForm = regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z$`)

// checker keeps the first thing that is wrong, so the callers read as a list of fields.
type checker struct{ err error }

func (c *checker) fail(field, problem string) {
	if c.err == nil {
		c.err = fmt.Errorf("%s %s", field, problem)
	}
}

func (c *checker) decode(value jsontext.Value, into any) {
	if err := json.Unmarshal(value, into, Lenient); err != nil {
		c.err = err
	}
}

// Length counts like JavaScript, in UTF-16 units, so an emoji takes two of the 64.
func Length(s string) (n int) {
	for _, r := range s {
		n += utf16.RuneLen(r)
	}
	return n
}

func (c *checker) text(field string, value *string, limit int) string {
	if value == nil {
		c.fail(field, "is missing")
		return ""
	}
	if n := Length(*value); n < 1 || n > limit {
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

func (c *checker) number(field string, value *Integer, low, high int64) int64 {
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
	// time.Parse checks the calendar, but it also takes 9:00 for 09:00 and a comma for the point.
	if _, err := time.Parse("2006-01-02T15:04:05Z", *value); err != nil || !timestampForm.MatchString(*value) {
		c.fail(field, "is not a UTC timestamp")
	}
	return *value
}
