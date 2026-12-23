package contract

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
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
	if !jsontext.Value(value).IsValid(Lenient) {
		return Event{}, fmt.Errorf("%w: message value is not JSON", ErrContract)
	}
	// Fields stay raw until their check: of a field given twice only the last one counts, so an
	// earlier one must not be judged.
	var raw struct {
		ID          jsontext.Value `json:"id"`
		Type        jsontext.Value `json:"type"`
		Version     jsontext.Value `json:"version"`
		Key         jsontext.Value `json:"key"`
		Source      jsontext.Value `json:"source"`
		OccurredAt  jsontext.Value `json:"occurredAt"`
		Payload     jsontext.Value `json:"payload"`
		Traceparent jsontext.Value `json:"traceparent"`
	}
	c := checker{}
	c.object("message", value, &raw)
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

// parsePayload reads each kind into fields of its own. A field that belongs to another kind is then
// an unknown one, and those are ignored whatever is in them.
func parsePayload(kind Kind, value jsontext.Value) (any, error) {
	c := checker{}
	var data any
	switch kind {
	case OrderPlaced:
		var raw struct {
			OrderID    jsontext.Value `json:"orderId"`
			CustomerID jsontext.Value `json:"customerId"`
			TotalCents jsontext.Value `json:"totalCents"`
			Items      jsontext.Value `json:"items"`
		}
		c.object("payload", value, &raw)
		data = OrderPlacedPayload{
			OrderID:    c.uuid("orderId", raw.OrderID),
			CustomerID: c.text("customerId", raw.CustomerID, 64),
			TotalCents: c.number("totalCents", raw.TotalCents, 0, maxSafeInteger),
			Items:      c.items(raw.Items),
		}
	case OrderConfirmed:
		var raw struct {
			OrderID jsontext.Value `json:"orderId"`
		}
		c.object("payload", value, &raw)
		data = OrderConfirmedPayload{OrderID: c.uuid("orderId", raw.OrderID)}
	case OrderCancelled:
		var raw struct {
			OrderID jsontext.Value `json:"orderId"`
			Reason  jsontext.Value `json:"reason"`
		}
		c.object("payload", value, &raw)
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

const maxSafeInteger = 1<<53 - 1

// WholeNumber accepts every spelling that JavaScript reads as a whole number, such as 2.0 and 2e3.
// Decoding into an int would refuse them.
func WholeNumber(value jsontext.Value) (int64, error) {
	f, err := strconv.ParseFloat(string(value), 64)
	if value.Kind() != '0' || err != nil || f != math.Trunc(f) || math.Abs(f) > maxSafeInteger {
		return 0, errors.New("is not a whole number")
	}
	return int64(f), nil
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

// object decodes into a struct of raw fields.
func (c *checker) object(field string, value jsontext.Value, into any) {
	if value.Kind() != '{' || json.Unmarshal(value, into, Lenient) != nil {
		c.fail(field, "is not an object")
	}
}

func (c *checker) items(value jsontext.Value) []Item {
	var lines []jsontext.Value
	if value.Kind() != '[' || json.Unmarshal(value, &lines, Lenient) != nil || len(lines) < 1 || len(lines) > 20 {
		c.fail("items", "must be a list of 1 to 20 lines")
		return nil
	}
	items := make([]Item, len(lines))
	for i, line := range lines {
		at := "items[" + strconv.Itoa(i) + "]"
		var raw struct {
			SKU            jsontext.Value `json:"sku"`
			Quantity       jsontext.Value `json:"quantity"`
			UnitPriceCents jsontext.Value `json:"unitPriceCents"`
		}
		c.object(at, line, &raw)
		items[i] = Item{
			SKU:            c.text(at+".sku", raw.SKU, 64),
			Quantity:       int(c.number(at+".quantity", raw.Quantity, 1, 10)),
			UnitPriceCents: c.number(at+".unitPriceCents", raw.UnitPriceCents, 0, maxSafeInteger),
		}
	}
	return items
}

func (c *checker) text(field string, value jsontext.Value, limit int) (text string) {
	if value.Kind() != '"' || json.Unmarshal(value, &text, Lenient) != nil {
		c.fail(field, "is not a text")
	} else if n := utf8.RuneCountInString(text); n < 1 || n > limit {
		c.fail(field, "has a wrong length")
	}
	return text
}

func (c *checker) uuid(field string, value jsontext.Value) string {
	text := c.text(field, value, math.MaxInt)
	if !uuidForm.MatchString(text) {
		c.fail(field, "is not a UUID")
	}
	return text
}

func (c *checker) number(field string, value jsontext.Value, low, high int64) int64 {
	n, err := WholeNumber(value)
	if err != nil {
		c.fail(field, err.Error())
	} else if n < low || n > high {
		c.fail(field, "is out of range")
	}
	return n
}

func (c *checker) timestamp(field string, value jsontext.Value) string {
	text := c.text(field, value, math.MaxInt)
	// time.Parse checks the calendar, but it also takes 9:00 for 09:00 and a comma for the point.
	if _, err := time.Parse("2006-01-02T15:04:05Z", text); err != nil || !timestampForm.MatchString(text) {
		c.fail(field, "is not a UTC timestamp")
	}
	return text
}
