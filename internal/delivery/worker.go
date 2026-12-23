// Package delivery sends the stored events to their destinations.
package delivery

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/Ranieeery/webhook-gateway/internal/metrics"
	"github.com/Ranieeery/webhook-gateway/internal/secretbox"
	"github.com/Ranieeery/webhook-gateway/internal/stdwebhook"
	"github.com/Ranieeery/webhook-gateway/internal/store"
)

const (
	responseSnippet = 1 << 10
	responseDrain   = 64 << 10 // read this much so the connection can be reused
	claimGap        = 5 * time.Millisecond
	backlogInterval = 5 * time.Second
	claimTimeout    = 3 * time.Second // a dead connection must not stop the only claim loop
)

type Options struct {
	Concurrency     int
	PollInterval    time.Duration
	Lease           time.Duration
	RetryBase       time.Duration
	RetryMax        time.Duration
	ShutdownTimeout time.Duration
	AllowPrivate    bool
}

type Worker struct {
	store  *store.Store
	box    *secretbox.Box
	opts   Options
	client *http.Client

	mu    sync.Mutex
	busy  map[uuid.UUID]int // requests in flight per destination
	total int
	freed chan struct{} // signals that a slot was released
	wg    sync.WaitGroup
}

func New(s *store.Store, box *secretbox.Box, o Options) *Worker {
	return &Worker{
		store: s, box: box, opts: o, client: newClient(o.AllowPrivate, o.Concurrency),
		busy: map[uuid.UUID]int{}, freed: make(chan struct{}, 1),
	}
}

// Run claims and sends deliveries until ctx ends, then waits for the requests in flight.
// Anything cut short by the shutdown is retried once its lease expires.
func (w *Worker) Run(ctx context.Context) {
	sendCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()

	go w.reportBacklog(ctx)

	for ctx.Err() == nil {
		if err := w.claim(ctx, sendCtx); err != nil && ctx.Err() == nil {
			slog.Error("could not claim deliveries", "error", err)
			sleep(ctx, time.Second)
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(w.opts.PollInterval):
		case <-w.freed:
			// Let a few more requests finish, so each claim takes a batch.
			sleep(ctx, claimGap)
		}
	}

	done := make(chan struct{})
	go func() { w.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(w.opts.ShutdownTimeout):
		slog.Warn("shutdown timeout reached, leaving deliveries for the next worker")
		cancel()
		<-done
	}
}

func (w *Worker) claim(ctx, sendCtx context.Context) error {
	w.mu.Lock()
	free, busy := w.opts.Concurrency-w.total, maps.Clone(w.busy)
	w.mu.Unlock()
	if free <= 0 {
		return nil
	}
	leasedAt := time.Now()
	claimCtx, cancel := context.WithTimeout(ctx, claimTimeout)
	defer cancel()
	// No destination may use more than a quarter of the worker.
	quota := max(w.opts.Concurrency/4, 1)
	jobs, err := w.store.Claim(claimCtx, free, quota, busy, w.opts.Lease)
	if err != nil {
		return err
	}
	w.mu.Lock()
	for _, j := range jobs {
		w.busy[j.DestinationID]++
	}
	w.total += len(jobs)
	metrics.InFlight.Set(float64(w.total))
	w.mu.Unlock()

	for _, j := range jobs {
		w.wg.Go(func() {
			defer w.release(j.DestinationID)
			result := w.attempt(sendCtx, j)
			if sendCtx.Err() != nil && result.Status != "delivered" {
				return // cut short by the shutdown, which says nothing about the destination
			}
			w.finish(sendCtx, j, result, leasedAt.Add(w.opts.Lease))
		})
	}
	return nil
}

func (w *Worker) release(destination uuid.UUID) {
	w.mu.Lock()
	w.total--
	metrics.InFlight.Set(float64(w.total))
	if w.busy[destination]--; w.busy[destination] == 0 {
		delete(w.busy, destination)
	}
	w.mu.Unlock()
	select {
	case w.freed <- struct{}{}:
	default:
	}
}

func (w *Worker) attempt(ctx context.Context, j store.Job) store.Result {
	r := store.Result{StartedAt: time.Now()}
	header, err := w.send(ctx, j, &r)
	r.Duration = time.Since(r.StartedAt)
	metrics.AttemptDuration.Observe(r.Duration.Seconds())

	switch {
	case err == nil && r.StatusCode >= 200 && r.StatusCode < 300:
		r.Status = "delivered"
		metrics.EndToEnd.Observe(time.Since(j.ReceivedAt).Seconds())
	case r.StatusCode == http.StatusGone || j.RoundAttempt >= j.MaxAttempts:
		r.Status = "dead"
	default:
		r.Status = "pending"
		wait := max(backoff(j.RoundAttempt, w.opts.RetryBase, w.opts.RetryMax),
			retryAfter(r.StatusCode, header, time.Now()))
		r.RetryIn = min(wait, w.opts.RetryMax)
	}
	if err != nil {
		r.Error = cleanText(err.Error())
	}
	metrics.Attempts.WithLabelValues(r.Status).Inc()
	return r
}

func (w *Worker) send(ctx context.Context, j store.Job, r *store.Result) (http.Header, error) {
	secret, err := w.box.Open(j.Secret)
	if err != nil {
		return nil, err
	}
	key, err := stdwebhook.ParseSecret(secret)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(j.TimeoutMS)*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, j.URL, bytes.NewReader(j.Body))
	if err != nil {
		return nil, err
	}
	id := j.EventID.String()
	req.Header.Set("Content-Type", j.ContentType)
	req.Header.Set("User-Agent", "webhook-gateway/1")
	req.Header.Set(stdwebhook.HeaderID, id)
	req.Header.Set(stdwebhook.HeaderTimestamp, strconv.FormatInt(r.StartedAt.Unix(), 10))
	req.Header.Set(stdwebhook.HeaderSignature, stdwebhook.Sign(key, id, r.StartedAt, j.Body))

	res, err := w.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	r.StatusCode = res.StatusCode
	// The status already decides the outcome, so a broken response body is not an error.
	snippet, _ := io.ReadAll(io.LimitReader(res.Body, responseSnippet))
	r.Response = cleanText(string(snippet))
	io.CopyN(io.Discard, res.Body, responseDrain)
	return res.Header, nil
}

// finish keeps trying while the lease is valid, because losing the result means sending
// the event again. After that, another worker is free to take the delivery.
func (w *Worker) finish(ctx context.Context, j store.Job, r store.Result, leaseEnd time.Time) {
	ctx, cancel := context.WithDeadline(ctx, leaseEnd)
	defer cancel()
	for wait := 50 * time.Millisecond; ; wait = min(wait*2, 2*time.Second) {
		err := w.store.Finish(ctx, j, r)
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			slog.Error("delivery result lost, it will be sent again",
				"delivery", j.DeliveryID, "event", j.EventID, "status", r.Status, "error", err)
			return
		}
		sleep(ctx, wait)
	}
}

func (w *Worker) reportBacklog(ctx context.Context) {
	for ctx.Err() == nil {
		if backlogs, err := w.store.Backlogs(ctx); err == nil {
			var total int64
			for _, b := range backlogs {
				total += b.Pending
				metrics.OldestPending.WithLabelValues(b.DestinationID.String(), b.Source).Set(b.OldestSeconds)
			}
			metrics.Backlog.Set(float64(total))
		} else if !errors.Is(err, context.Canceled) {
			slog.Warn("could not measure the backlog", "error", err)
		}
		sleep(ctx, backlogInterval)
	}
}

// cleanText removes what PostgreSQL does not accept in a text column.
func cleanText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
