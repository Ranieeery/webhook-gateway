package store

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/jackc/pgx/v5/pgconn"
)

// While the only flusher is stuck, callers that give up must not be written later.
func TestBatcherDropsAbandonedItemsAndKeepsTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stuck := make(chan struct{})
		var batches [][]int
		b := batcher[int, int]{size: 10, flushers: 1, flush: func(_ context.Context, items []int) ([]int, error) {
			batches = append(batches, slices.Clone(items))
			if items[0] == 1 {
				<-stuck
			}
			return items, nil
		}}
		impatient, giveUp := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		send := func(ctx context.Context, item int, want error) {
			wg.Go(func() {
				got, err := b.do(ctx, item)
				if !errors.Is(err, want) || (err == nil && got != item) {
					t.Errorf("item %d: got %d, %v", item, got, err)
				}
			})
			synctest.Wait()
		}
		send(t.Context(), 1, nil)
		send(impatient, 2, context.Canceled)
		send(t.Context(), 3, nil)
		giveUp()
		synctest.Wait()
		send(impatient, 4, context.Canceled)
		close(stuck)
		wg.Wait()
		if len(batches) != 2 || !slices.Equal(batches[1], []int{3}) {
			t.Fatalf("got batches %v", batches)
		}
	})
}

func TestBatcherLimitsBatchesAndQueue(t *testing.T) {
	b := batcher[int, int]{size: 3, flushers: 0, weigh: func(n int) int { return n }}
	add := func(items ...int) {
		for _, item := range items {
			b.queue = append(b.queue, call[int, int]{ctx: t.Context(), item: item})
		}
	}
	add(1, 1, 1, 1, maxBatchBytes+1, 1)
	for _, want := range []int{3, 1, 1, 1, 0} {
		if got := len(b.next()); got != want {
			t.Fatalf("got a batch of %d, want %d", got, want)
		}
	}
	add(make([]int, maxQueued)...)
	if _, err := b.do(t.Context(), 1); !errors.Is(err, ErrOverloaded) {
		t.Fatalf("got %v", err)
	}
}

func TestOnlyBadDataSplitsABatch(t *testing.T) {
	for code, want := range map[string]bool{"22021": true, "23503": true, "57P01": false, "53100": false} {
		if got := isBadData(&pgconn.PgError{Code: code}); got != want {
			t.Errorf("%s: got %v", code, got)
		}
	}
}
