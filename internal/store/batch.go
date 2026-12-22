package store

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	flushTimeout  = 5 * time.Second
	maxBatchBytes = 8 << 20
	maxQueued     = 5000 // beyond this, failing fast beats answering too late
)

// ErrOverloaded means the database is not keeping up with the writes.
var ErrOverloaded = errors.New("too many writes waiting for the database")

// batcher groups concurrent writes into one statement, which costs PostgreSQL far less
// than one transaction each. It never waits for a batch to fill: a write that finds a
// free flusher goes right away, and batches only form while all flushers are busy.
type batcher[T, R any] struct {
	flush    func(context.Context, []T) ([]R, error)
	weigh    func(T) int // bytes of an item; nil when they are all small
	size     int         // most items per statement
	flushers int         // most statements at the same time

	mu     sync.Mutex
	queue  []call[T, R]
	active int
}

type call[T, R any] struct {
	ctx  context.Context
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
	var zero R
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	c := call[T, R]{ctx, item, make(chan outcome[R], 1)}
	b.mu.Lock()
	if len(b.queue) >= maxQueued {
		b.mu.Unlock()
		return zero, ErrOverloaded
	}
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
		return zero, ctx.Err()
	}
}

// run flushes until the queue is empty.
func (b *batcher[T, R]) run() {
	for {
		b.mu.Lock()
		calls := b.next()
		if len(calls) == 0 {
			b.active--
			b.mu.Unlock()
			return
		}
		b.mu.Unlock()
		b.commit(calls)
	}
}

// next takes a batch from the queue. Items whose caller gave up are dropped: after a
// database stall, writing them would only delay the callers that are still waiting.
func (b *batcher[T, R]) next() []call[T, R] {
	var calls []call[T, R]
	taken, bytes := 0, 0
	for _, c := range b.queue {
		if c.ctx.Err() == nil {
			if b.weigh != nil {
				bytes += b.weigh(c.item)
			}
			if len(calls) == b.size || (len(calls) > 0 && bytes > maxBatchBytes) {
				break
			}
			calls = append(calls, c)
		}
		taken++
	}
	clear(b.queue[:taken]) // release the bodies
	if b.queue = b.queue[taken:]; len(b.queue) == 0 {
		b.queue = nil
	}
	return calls
}

func (b *batcher[T, R]) commit(calls []call[T, R]) {
	items := make([]T, len(calls))
	for i, c := range calls {
		items[i] = c.item
	}
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	values, err := b.flush(ctx, items)

	// One bad item must not fail its neighbours.
	if len(calls) > 1 && isBadData(err) {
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

// isBadData tells an invalid value or a violated constraint, which nothing committed and
// may be the fault of a single item, from a failure of the whole server.
func isBadData(err error) bool {
	e, ok := errors.AsType[*pgconn.PgError](err)
	return ok && (strings.HasPrefix(e.Code, "22") || strings.HasPrefix(e.Code, "23"))
}
