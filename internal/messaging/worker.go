package messaging

import (
	"context"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// worker owns one partition for as long as it is assigned. The poll loop pushes, one goroutine
// takes. The queue has no fixed size, so a slow partition never blocks the poll loop; instead the
// client is told to stop fetching that partition until the queue has shrunk.
type worker struct {
	consumer *Consumer
	client   *kgo.Client
	at       map[string][]int32
	stopping chan struct{}
	done     chan struct{}
	wake     chan struct{}

	mu     sync.Mutex
	queue  []*kgo.Record
	paused bool
}

func (c *Consumer) startWorker(ctx context.Context, client *kgo.Client, topic string, number int32) *worker {
	w := &worker{
		consumer: c,
		client:   client,
		at:       map[string][]int32{topic: {number}},
		stopping: make(chan struct{}),
		done:     make(chan struct{}),
		wake:     make(chan struct{}, 1),
	}
	go w.run(ctx)
	return w
}

func (w *worker) stop() { close(w.stopping) }

func (w *worker) push(records []*kgo.Record) {
	w.mu.Lock()
	w.queue = append(w.queue, records...)
	if len(w.queue) > highWater && !w.paused {
		w.paused = true
		w.client.PauseFetchPartitions(w.at)
	}
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *worker) next() *kgo.Record {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.paused && len(w.queue) <= lowWater {
		w.paused = false
		w.client.ResumeFetchPartitions(w.at)
	}
	if len(w.queue) == 0 {
		return nil
	}
	record := w.queue[0]
	w.queue[0] = nil
	w.queue = w.queue[1:]
	return record
}

func (w *worker) run(ctx context.Context) {
	defer close(w.done)
	defer w.resume()
	for {
		select {
		case <-w.stopping:
			return
		default:
		}
		record := w.next()
		if record == nil {
			select {
			case <-w.stopping:
				return
			case <-w.wake:
				continue
			}
		}
		if !w.consumer.process(ctx, record, w.stopping) {
			return
		}
		w.client.MarkCommitRecords(record)
	}
}

// resume leaves no pause behind: the client remembers it even when the partition comes back later.
func (w *worker) resume() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.paused {
		w.paused = false
		w.client.ResumeFetchPartitions(w.at)
	}
}
