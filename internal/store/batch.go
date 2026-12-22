package store

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const flushTimeout = 5 * time.Second

// batcher groups concurrent writes into one statement, which costs PostgreSQL far less
// than one transaction each. It never waits for a batch to fill: a write that finds a
// free flusher goes right away, and batches only form while all flushers are busy.
type batcher[T, R any] struct {
	flush    func(context.Context, []T) ([]R, error)
	size     int // most items per statement
	flushers int // most statements at the same time

	mu     sync.Mutex
	queue  []call[T, R]
	active int
}

type call[T, R any] struct {
	item T
	done chan outcome[R]
}

type outcome[R any] struct {
	value R
	err   error
}

// do returns once the item is committed. If ctx ends first the outcome is unknown, so
// writes must be safe to repeat.
func (b *batcher[T, R]) do(ctx context.Context, item T) (R, error) {
	c := call[T, R]{item, make(chan outcome[R], 1)}
	b.mu.Lock()
	b.queue = append(b.queue, c)
	if b.active < b.flushers {
		b.active++
		go b.run()
	}
	b.mu.Unlock()

	select {
	case o := <-c.done:
		return o.value, o.err
	case <-ctx.Done():
		var zero R
		return zero, ctx.Err()
	}
}

// run flushes until the queue is empty.
func (b *batcher[T, R]) run() {
	for {
		b.mu.Lock()
		n := min(len(b.queue), b.size)
		if n == 0 {
			b.active--
			b.mu.Unlock()
			return
		}
		calls := b.queue[:n:n]
		if b.queue = b.queue[n:]; len(b.queue) == 0 {
			b.queue = nil
		}
		b.mu.Unlock()
		b.commit(calls)
	}
}

func (b *batcher[T, R]) commit(calls []call[T, R]) {
	items := make([]T, len(calls))
	for i, c := range calls {
		items[i] = c.item
	}
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	values, err := b.flush(ctx, items)

	// PostgreSQL refused the statement: one bad item must not fail its neighbours.
	if _, refused := errors.AsType[*pgconn.PgError](err); refused && len(calls) > 1 {
		for i := range calls {
			b.commit(calls[i : i+1])
		}
		return
	}
	for i, c := range calls {
		o := outcome[R]{err: err}
		if err == nil {
			o.value = values[i]
		}
		c.done <- o
	}
}
