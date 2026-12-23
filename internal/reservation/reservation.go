// Package reservation holds the one decision this service exists for: does an order get its stock.
package reservation

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/outbox"
	"github.com/MichalSalek/inventory-service-go/internal/postgres"
)

const consumer = "inventory-reservations"

type Service struct {
	pool *pgxpool.Pool
	wake func()
}

// New returns a service that calls wake after every commit that wrote an event to the outbox.
func New(pool *pgxpool.Pool, wake func()) *Service { return &Service{pool, wake} }

// Handle applies one event.
func (s *Service) Handle(ctx context.Context, event contract.Event) error {
	switch data := event.Data.(type) {
	case contract.OrderPlacedPayload:
		outcome, err := s.Reserve(ctx, event.ID, data)
		if err == nil && outcome != Duplicate {
			s.wake()
		}
		return err
	case contract.OrderCancelledPayload:
		released, err := s.Release(ctx, event.ID, data.OrderID)
		if released {
			s.wake()
		}
		return err
	case contract.OrderConfirmedPayload:
		return s.Commit(ctx, event.ID, data.OrderID)
	default:
		return fmt.Errorf("%w: no handler for %s", contract.ErrContract, event.Kind())
	}
}

type Outcome string

const (
	Reserved  Outcome = "reserved"
	Rejected  Outcome = "rejected"
	Duplicate Outcome = "duplicate"
)

// rejection is an error so that it rolls back the lines already taken.
type rejection struct {
	sku    string
	reason contract.Reason
}

func (r rejection) Error() string { return fmt.Sprintf("%s: %s", r.sku, r.reason) }

// Reserve takes all lines of an order in one transaction, or none.
//
// Each line is one conditional UPDATE. PostgreSQL locks the stock row, checks available >= quantity
// again against the committed value, and either lowers it or touches nothing. There is no gap
// between a read and a write, so two buyers can never both take the last unit. Lines are locked in
// the byte order of their SKU: orders that share products then never wait for each other in a circle,
// and neither do instances written in different languages.
func (s *Service) Reserve(ctx context.Context, messageID string, order contract.OrderPlacedPayload) (Outcome, error) {
	items := slices.SortedFunc(slices.Values(order.Items), func(a, b contract.Item) int { return strings.Compare(a.SKU, b.SKU) })
	outcome := Reserved
	err := postgres.InTransaction(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		if fresh, err := outbox.Claim(ctx, tx, consumer, messageID); err != nil || !fresh {
			outcome = Duplicate
			return err
		}
		for _, item := range items {
			if err := take(ctx, tx, item); err != nil {
				return err
			}
		}
		if err := save(ctx, tx, order.OrderID, "RESERVED", items); err != nil {
			return err
		}
		return announce(ctx, tx, contract.InventoryReserved, order.OrderID, contract.InventoryReservedPayload{
			OrderID: order.OrderID, CustomerID: order.CustomerID, TotalCents: order.TotalCents,
		})
	})
	if refused, ok := errors.AsType[rejection](err); ok {
		return s.reject(ctx, messageID, order.OrderID, items, refused)
	}
	return outcome, err
}

// reject records the refusal in a transaction of its own; the first one has rolled back.
func (s *Service) reject(ctx context.Context, messageID, orderID string, items []contract.Item, why rejection) (Outcome, error) {
	outcome := Rejected
	err := postgres.InTransaction(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		if fresh, err := outbox.Claim(ctx, tx, consumer, messageID); err != nil || !fresh {
			outcome = Duplicate
			return err
		}
		if err := save(ctx, tx, orderID, "REJECTED", items); err != nil {
			return err
		}
		return announce(ctx, tx, contract.InventoryRejected, orderID, contract.InventoryRejectedPayload{
			OrderID: orderID, SKU: why.sku, Reason: why.reason,
		})
	})
	return outcome, err
}

// Release gives the stock back. It touches only a RESERVED row, so it is safe to run twice and
// harmless for an order whose stock was never taken. It reports whether there was stock to return.
func (s *Service) Release(ctx context.Context, messageID, orderID string) (released bool, err error) {
	err = postgres.InTransaction(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		if fresh, err := outbox.Claim(ctx, tx, consumer, messageID); err != nil || !fresh {
			return err
		}
		var stored []byte
		err := tx.QueryRow(ctx, `UPDATE reservation SET status = 'RELEASED', updated_at = now()
			WHERE order_id = $1::uuid AND status = 'RESERVED' RETURNING items`, orderID).Scan(&stored)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var items []contract.Item
		if err := json.Unmarshal(stored, &items); err != nil {
			return fmt.Errorf("items of order %s: %w", orderID, err)
		}
		for _, item := range items {
			if _, err := tx.Exec(ctx, `UPDATE stock SET available = available + $1 WHERE sku = $2`, item.Quantity, item.SKU); err != nil {
				return err
			}
		}
		released = true
		return announce(ctx, tx, contract.InventoryReleased, orderID, contract.InventoryReleasedPayload{OrderID: orderID})
	})
	return released && err == nil, err
}

// Commit makes a reservation final once the order is paid.
func (s *Service) Commit(ctx context.Context, messageID, orderID string) error {
	return postgres.InTransaction(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		if fresh, err := outbox.Claim(ctx, tx, consumer, messageID); err != nil || !fresh {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE reservation SET status = 'COMMITTED', updated_at = now()
			WHERE order_id = $1::uuid AND status = 'RESERVED'`, orderID)
		return err
	})
}

func take(ctx context.Context, tx pgx.Tx, item contract.Item) error {
	tag, err := tx.Exec(ctx, `UPDATE stock SET available = available - $1 WHERE sku = $2 AND available >= $1`, item.Quantity, item.SKU)
	if err != nil || tag.RowsAffected() == 1 {
		return err
	}
	var known bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM stock WHERE sku = $1)`, item.SKU).Scan(&known); err != nil {
		return err
	}
	if known {
		return rejection{item.SKU, contract.OutOfStock}
	}
	return rejection{item.SKU, contract.UnknownSKU}
}

func save(ctx context.Context, tx pgx.Tx, orderID, status string, items []contract.Item) error {
	encoded, err := json.Marshal(items)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO reservation (order_id, status, items) VALUES ($1::uuid, $2::"ReservationStatus", $3::jsonb)`,
		orderID, status, string(encoded))
	return err
}

func announce(ctx context.Context, tx pgx.Tx, kind contract.Kind, orderID string, payload any) error {
	event, err := contract.New(kind, orderID, payload)
	if err != nil {
		return err
	}
	return outbox.Append(ctx, tx, contract.InventoryTopic, event)
}
