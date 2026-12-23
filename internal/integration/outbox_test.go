package integration

import (
	"context"
	"encoding/json/v2"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/MichalSalek/inventory-service-go/internal/contract"
	"github.com/MichalSalek/inventory-service-go/internal/outbox"
	"github.com/MichalSalek/inventory-service-go/internal/postgres"
)

func encode(event contract.Envelope) ([]byte, error) { return json.Marshal(event) }

func store(t *testing.T, topic string, events ...contract.Envelope) {
	t.Helper()
	err := postgres.InTransaction(t.Context(), pool, func(ctx context.Context, tx pgx.Tx) error {
		for _, event := range events {
			if err := outbox.Append(ctx, tx, topic, event); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// emptyOutbox publishes what other tests have left, so a test sees only its own events.
func emptyOutbox(t *testing.T) {
	t.Helper()
	if err := outbox.NewRelay(pool, newProducer(t), quiet).Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func pending(t *testing.T, topic string) (n int) {
	t.Helper()
	err := pool.QueryRow(t.Context(), `SELECT count(*) FROM outbox_event WHERE topic = $1 AND published_at IS NULL`, topic).Scan(&n)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestPublishesAgainAfterACrashAndTheInboxAbsorbsTheCopy(t *testing.T) {
	topic := topicFor(t)
	emptyOutbox(t)
	first, second := confirmed(t), confirmed(t)
	store(t, topic, first, second)
	relay := outbox.NewRelay(pool, &crashingPublisher{Publisher: newProducer(t), crash: true}, quiet)
	if _, err := relay.PublishBatch(t.Context()); err == nil {
		t.Fatal("the crash went unnoticed")
	}
	if n := pending(t, topic); n != 2 {
		t.Fatalf("%d events pending after the crash, want 2", n)
	}
	if n, err := relay.PublishBatch(t.Context()); err != nil || n != 2 {
		t.Fatalf("published %d, %v", n, err)
	}
	effects := 0
	for _, r := range read(t, topic, 4) {
		err := postgres.InTransaction(t.Context(), pool, func(ctx context.Context, tx pgx.Tx) error {
			fresh, err := outbox.Claim(ctx, tx, topic, header(r, "event-id"))
			if fresh {
				effects++
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if effects != 2 {
		t.Errorf("%d effects of 4 deliveries, want 2", effects)
	}
}

func TestTwoRelaysOnOneDatabaseKeepTheOrder(t *testing.T) {
	topic := topicFor(t)
	emptyOutbox(t)
	orderID := uuid.NewV4().String()
	var want []string
	for i := range 250 {
		event, err := contract.New(contract.InventoryReleased, orderID, map[string]string{"orderId": orderID, "n": strconv.Itoa(i)})
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, event.ID)
		store(t, topic, event)
	}
	var group sync.WaitGroup
	for range 2 {
		relay := outbox.NewRelay(pool, newProducer(t), quiet)
		group.Go(func() {
			for pending(t, topic) > 0 {
				if _, err := relay.PublishBatch(context.Background()); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	group.Wait()
	var got []string
	for _, r := range read(t, topic, len(want)) {
		got = append(got, header(r, "event-id"))
	}
	if !slices.Equal(got, want) {
		t.Error("the events left in another order than they were written")
	}
}

func TestPrunesOnlyWhatNobodyNeedsAnyMore(t *testing.T) {
	topic := "prune.test"
	old, recent, unpublished := confirmed(t), confirmed(t), confirmed(t)
	store(t, topic, old, recent, unpublished)
	forgotten, redeliverable := uuid.NewV4().String(), uuid.NewV4().String()
	for _, statement := range []struct {
		sql string
		id  string
	}{
		{`UPDATE outbox_event SET published_at = now() - interval '2 hours' WHERE id = $1::uuid`, old.ID},
		{`UPDATE outbox_event SET published_at = now() - interval '10 minutes' WHERE id = $1::uuid`, recent.ID},
		{`UPDATE outbox_event SET created_at = now() - interval '2 hours' WHERE id = $1::uuid`, unpublished.ID},
		{`INSERT INTO inbox_message VALUES ('prune', $1::uuid, now() - interval '10 days')`, forgotten},
		{`INSERT INTO inbox_message VALUES ('prune', $1::uuid, now() - interval '8 days')`, redeliverable},
	} {
		if _, err := pool.Exec(t.Context(), statement.sql, statement.id); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := outbox.Prune(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	left := func(query, id string) (found bool) {
		if err := pool.QueryRow(t.Context(), query, id).Scan(&found); err != nil {
			t.Fatal(err)
		}
		return found
	}
	const event, message = `SELECT EXISTS (SELECT 1 FROM outbox_event WHERE id = $1::uuid)`, `SELECT EXISTS (SELECT 1 FROM inbox_message WHERE message_id = $1::uuid)`
	for _, c := range []struct {
		name, query, id string
		want            bool
	}{
		{"an event published two hours ago", event, old.ID, false},
		{"an event published ten minutes ago", event, recent.ID, true},
		{"an event not published yet", event, unpublished.ID, true},
		{"an inbox row Kafka can no longer repeat", message, forgotten, false},
		{"an inbox row Kafka can still repeat", message, redeliverable, true},
	} {
		if got := left(c.query, c.id); got != c.want {
			t.Errorf("%s: kept %t, want %t", c.name, got, c.want)
		}
	}
	if _, err := pool.Exec(t.Context(), `DELETE FROM outbox_event WHERE topic = $1`, topic); err != nil {
		t.Fatal(err)
	}
}

func TestAWokenRelayPublishesAtOnce(t *testing.T) {
	topic := topicFor(t)
	emptyOutbox(t)
	relay := outbox.NewRelay(pool, newProducer(t), quiet)
	ctx, stop := context.WithCancel(t.Context())
	var done sync.WaitGroup
	done.Go(func() { relay.Run(ctx) })
	defer done.Wait()
	defer stop()

	// Twenty events one after another would take a second on average if each waited for the next poll.
	started := time.Now()
	for range 20 {
		store(t, topic, confirmed(t))
		relay.Wake()
		for pending(t, topic) > 0 {
			time.Sleep(time.Millisecond)
		}
	}
	if took := time.Since(started); took > 500*time.Millisecond {
		t.Errorf("20 events took %v", took)
	}
}
