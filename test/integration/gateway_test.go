// Package integration exercises the gateway against a real PostgreSQL. Every test has its
// own database in one shared container, so they run in parallel.
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/Ranieeery/webhook-gateway/internal/admin"
	"github.com/Ranieeery/webhook-gateway/internal/delivery"
	"github.com/Ranieeery/webhook-gateway/internal/ingest"
	"github.com/Ranieeery/webhook-gateway/internal/secretbox"
	"github.com/Ranieeery/webhook-gateway/internal/stdwebhook"
	"github.com/Ranieeery/webhook-gateway/internal/store"
)

const token = "integration-test-token"

var adminURL string

func TestMain(m *testing.M) {
	ctx := context.Background()
	pg, err := postgres.Run(ctx, "postgres:18-alpine", postgres.BasicWaitStrategies())
	if err == nil {
		adminURL, err = pg.ConnectionString(ctx, "sslmode=disable")
	}
	code := 1
	if err != nil {
		fmt.Fprintln(os.Stderr, "could not start PostgreSQL:", err)
	} else {
		code = m.Run()
	}
	testcontainers.TerminateContainer(pg)
	os.Exit(code)
}

type gateway struct {
	t      *testing.T
	db     *store.Store
	box    *secretbox.Box
	public string
	admin  string
}

func start(t *testing.T) *gateway {
	t.Helper()
	t.Parallel()
	ctx := t.Context()
	name := "t" + strings.ReplaceAll(uuid.New().String(), "-", "")
	conn, err := pgx.Connect(ctx, adminURL)
	must(t, err)
	_, err = conn.Exec(ctx, "CREATE DATABASE "+name)
	must(t, err)
	must(t, conn.Close(ctx))

	u, err := url.Parse(adminURL)
	must(t, err)
	u.Path = "/" + name
	db, err := store.Open(ctx, u.String(), 5)
	must(t, err)
	t.Cleanup(db.Close)
	must(t, db.Migrate(ctx))
	must(t, db.Migrate(ctx)) // running again must be harmless

	box, err := secretbox.New(make([]byte, 32))
	must(t, err)
	public := httptest.NewServer(ingest.New(db, box, 1<<10))
	t.Cleanup(public.Close)
	private := httptest.NewServer(admin.New(db, box, token))
	t.Cleanup(private.Close)
	return &gateway{t: t, db: db, box: box, public: public.URL, admin: private.URL}
}

// work runs a delivery worker until the returned function is called or the test ends.
func (g *gateway) work(change ...func(*delivery.Options)) (stop func()) {
	o := delivery.Options{
		Concurrency: 16, PollInterval: 10 * time.Millisecond, Lease: 30 * time.Second,
		RetryBase: 20 * time.Millisecond, RetryMax: 50 * time.Millisecond,
		ShutdownTimeout: 5 * time.Second, AllowPrivate: true,
	}
	for _, f := range change {
		f(&o)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { delivery.New(g.db, g.box, o).Run(ctx); close(done) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	g.t.Cleanup(stop)
	return stop
}

func (g *gateway) call(method, path string, in, out any) int {
	g.t.Helper()
	body, err := json.Marshal(in)
	must(g.t, err)
	req, err := http.NewRequest(method, g.admin+path, bytes.NewReader(body))
	must(g.t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	must(g.t, err)
	defer res.Body.Close()
	if out != nil && res.StatusCode < 300 {
		must(g.t, json.NewDecoder(res.Body).Decode(out))
	}
	return res.StatusCode
}

type endpoint struct {
	ID     uuid.UUID
	Secret string
}

func (g *gateway) source() (e endpoint) {
	g.t.Helper()
	if s := g.call("POST", "/v1/sources", map[string]any{"name": "shop"}, &e); s != 201 {
		g.t.Fatalf("create source: %d", s)
	}
	return e
}

func (g *gateway) destination(src endpoint, url string, extra map[string]any) (e endpoint) {
	g.t.Helper()
	in := map[string]any{"source_id": src.ID, "url": url}
	for k, v := range extra {
		in[k] = v
	}
	if s := g.call("POST", "/v1/destinations", in, &e); s != 201 {
		g.t.Fatalf("create destination: %d", s)
	}
	return e
}

type ack struct {
	EventID   uuid.UUID `json:"event_id"`
	Duplicate bool
}

func (g *gateway) send(src endpoint, id, body string) (status int, a ack) {
	key, err := stdwebhook.ParseSecret(src.Secret)
	if err != nil {
		g.t.Error(err)
		return
	}
	now := time.Now()
	req, _ := http.NewRequest("POST", g.public+"/in/"+src.ID.String(), strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("webhook-id", id)
	req.Header.Set("webhook-timestamp", fmt.Sprint(now.Unix()))
	req.Header.Set("webhook-signature", stdwebhook.Sign(key, id, now, []byte(body)))
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		g.t.Error(err)
		return
	}
	defer res.Body.Close()
	json.NewDecoder(res.Body).Decode(&a)
	return res.StatusCode, a
}

func (g *gateway) event(id uuid.UUID) (e store.EventDetail) {
	g.t.Helper()
	if s := g.call("GET", "/v1/events/"+id.String(), nil, &e); s != 200 {
		g.t.Fatalf("get event: %d", s)
	}
	return e
}

func (g *gateway) waitStatus(id uuid.UUID, status string) store.Delivery {
	g.t.Helper()
	var d store.Delivery
	eventually(g.t, "delivery "+status, func() bool {
		d = g.event(id).Deliveries[0]
		return d.Status == status
	})
	return d
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func server(t *testing.T, h http.HandlerFunc) string {
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s.URL
}

func TestDeliversTheSignedOriginalBody(t *testing.T) {
	g := start(t)
	type received struct {
		header http.Header
		body   []byte
	}
	got := make(chan received, 1)
	src := g.source()
	dst := g.destination(src, server(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got <- received{r.Header, b}
	}), nil)
	g.work()

	const body = `{ "amount": 10.50,  "text": "ção" }`
	status, a := g.send(src, "evt-1", body)
	if status != 200 || a.Duplicate {
		t.Fatalf("status %d, %+v", status, a)
	}
	r := <-got
	key, _ := stdwebhook.ParseSecret(dst.Secret)
	h := r.header
	must(t, stdwebhook.Verify(key, h.Get("webhook-id"), h.Get("webhook-timestamp"), h.Get("webhook-signature"), r.body, time.Now(), time.Minute))
	if string(r.body) != body || h.Get("webhook-id") != a.EventID.String() || h.Get("Content-Type") != "application/json" {
		t.Fatalf("got body %s, headers %v", r.body, h)
	}
	if d := g.waitStatus(a.EventID, "delivered"); len(d.Attempts) != 1 || *d.Attempts[0].StatusCode != 200 {
		t.Fatalf("got %+v", d)
	}
}

func TestConcurrentDuplicatesAreStoredOnce(t *testing.T) {
	g := start(t)
	var calls atomic.Int32
	src := g.source()
	g.destination(src, server(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) }), nil)

	var fresh atomic.Int32
	ids := make([]uuid.UUID, 20)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			status, a := g.send(src, "same", "{}")
			if status != 200 {
				t.Errorf("status %d", status)
			}
			if !a.Duplicate {
				fresh.Add(1)
			}
			ids[i] = a.EventID
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatal("duplicates must return the original event ID")
		}
	}
	if fresh.Load() != 1 {
		t.Fatalf("%d requests were stored as new", fresh.Load())
	}
	stop := g.work()
	g.waitStatus(ids[0], "delivered")
	stop()
	if calls.Load() != 1 {
		t.Fatalf("delivered %d times", calls.Load())
	}
}

// Four statements at most run at once, so these writes share batches with each other.
func TestBatchesKeepResultsApart(t *testing.T) {
	g := start(t)
	ctx := t.Context()
	src := g.source()
	g.destination(src, "http://127.0.0.1:1", nil)

	const n = 300
	bodies := make([]string, n)
	ids := make([]uuid.UUID, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			bodies[i] = fmt.Sprint("body-", i/2) // every external ID is sent twice
			e := store.NewEvent{SourceID: src.ID, ExternalID: fmt.Sprint(i / 2), ContentType: "text/plain", Body: []byte(bodies[i])}
			refused := i%50 == 0
			if refused {
				e = store.NewEvent{SourceID: uuid.New(), ContentType: "text/plain"} // no such source
			}
			s, err := g.db.InsertEvent(ctx, e)
			if refused != (err != nil) {
				t.Errorf("event %d: %v", i, err)
			}
			ids[i] = s.ID
		})
	}
	wg.Wait()
	for i, id := range ids {
		if i%50 == 0 {
			continue
		}
		if got := g.event(id); string(got.Body) != bodies[i] || len(got.Deliveries) != 1 {
			t.Fatalf("event %d: got body %q, %d deliveries", i, got.Body, len(got.Deliveries))
		}
	}
}

func TestSameIDFromAnotherSourceIsNotADuplicate(t *testing.T) {
	g := start(t)
	for _, src := range []endpoint{g.source(), g.source()} {
		if status, a := g.send(src, "evt-1", "{}"); status != 200 || a.Duplicate {
			t.Fatalf("status %d, %+v", status, a)
		}
	}
}

func TestRejectsBadRequests(t *testing.T) {
	g := start(t)
	src := g.source()
	forged := endpoint{src.ID, stdwebhook.NewSecret()}
	unknown := endpoint{uuid.New(), src.Secret}
	for name, tc := range map[string]struct {
		src  endpoint
		body string
		want int
	}{
		"wrong secret":   {forged, "{}", 401},
		"unknown source": {unknown, "{}", 404},
		"body too large": {src, strings.Repeat("x", 2<<10), 413},
	} {
		if status, _ := g.send(tc.src, "evt", tc.body); status != tc.want {
			t.Errorf("%s: got %d, want %d", name, status, tc.want)
		}
	}
	var events []store.Event
	if g.call("GET", "/v1/events", nil, &events); len(events) != 0 {
		t.Fatalf("rejected requests were stored: %+v", events)
	}
	res, err := http.Get(g.admin + "/v1/events")
	must(t, err)
	res.Body.Close()
	if res.StatusCode != 401 {
		t.Fatalf("admin API without a token answered %d", res.StatusCode)
	}
}

func TestRetriesDiesAndIsReplayed(t *testing.T) {
	g := start(t)
	var healthy atomic.Bool
	src := g.source()
	dst := g.destination(src, server(t, func(w http.ResponseWriter, _ *http.Request) {
		if !healthy.Load() {
			w.WriteHeader(500)
			w.Write([]byte("bo\x00om\xff")) // bytes that PostgreSQL text rejects
		}
	}), map[string]any{"max_attempts": 3})
	g.work()

	_, a := g.send(src, "evt-1", "{}")
	d := g.waitStatus(a.EventID, "dead")
	if d.AttemptCount != 3 || len(d.Attempts) != 3 || *d.Attempts[2].StatusCode != 500 {
		t.Fatalf("got %+v", d)
	}

	// Still failing: the replay gets a full set of attempts and keeps the history.
	replay := "/v1/deliveries/" + d.ID.String() + "/replay"
	if s := g.call("POST", replay, nil, nil); s != 202 {
		t.Fatalf("replay: %d", s)
	}
	eventually(t, "second round to die", func() bool {
		d = g.event(a.EventID).Deliveries[0]
		return d.Status == "dead" && d.AttemptCount == 6
	})

	healthy.Store(true)
	var out struct{ Replayed int }
	if s := g.call("POST", "/v1/destinations/"+dst.ID.String()+"/replay-dead", nil, &out); s != 202 || out.Replayed != 1 {
		t.Fatalf("replay-dead: %d %+v", s, out)
	}
	if d = g.waitStatus(a.EventID, "delivered"); d.AttemptCount != 7 {
		t.Fatalf("got %+v", d)
	}
}

func TestSlowDestinationDoesNotBlockOthers(t *testing.T) {
	g := start(t)
	release := make(chan struct{})
	slow, fast := g.source(), g.source()
	var slowNow, slowMax, fastCalls atomic.Int32
	g.destination(slow, server(t, func(http.ResponseWriter, *http.Request) {
		if n := slowNow.Add(1); n > slowMax.Load() {
			slowMax.Store(n)
		}
		<-release
		slowNow.Add(-1)
	}), map[string]any{"max_concurrency": 1000}) // capped at a quarter of the 16 slots
	g.destination(fast, server(t, func(http.ResponseWriter, *http.Request) { fastCalls.Add(1) }), nil)

	for i := range 40 { // older than the fast ones and enough to fill every slot
		g.send(slow, fmt.Sprint(i), "{}")
	}
	for i := range 20 {
		g.send(fast, fmt.Sprint(i), "{}")
	}
	g.work()
	eventually(t, "fast deliveries", func() bool { return fastCalls.Load() == 20 })
	if n := slowMax.Load(); n > 4 {
		t.Errorf("slow destination used %d slots, limit is 4", n)
	}
	close(release)
}

func TestExpiredLeaseIsReclaimedAndFenced(t *testing.T) {
	g := start(t)
	ctx := t.Context()
	src := g.source()
	g.destination(src, "http://127.0.0.1:1", nil)
	_, a := g.send(src, "evt-1", "{}")

	claim := func(lease time.Duration) []store.Job {
		jobs, err := g.db.Claim(ctx, 10, 10, nil, lease)
		must(t, err)
		return jobs
	}
	crashed := claim(200 * time.Millisecond)
	if len(crashed) != 1 || len(claim(time.Minute)) != 0 {
		t.Fatal("a leased delivery must not be claimed again")
	}
	var second []store.Job
	eventually(t, "lease to expire", func() bool { second = claim(time.Minute); return len(second) == 1 })

	// The first worker comes back late: its failure must not touch the new lease.
	must(t, g.db.Finish(ctx, crashed[0], store.Result{Status: "dead", StartedAt: time.Now()}))
	if d := g.event(a.EventID).Deliveries[0]; d.Status != "pending" || d.AttemptCount != 2 {
		t.Fatalf("stale result was applied: %+v", d)
	}
	must(t, g.db.Finish(ctx, second[0], store.Result{Status: "delivered", StartedAt: time.Now()}))
	if d := g.event(a.EventID).Deliveries[0]; d.Status != "delivered" || len(d.Attempts) != 2 {
		t.Fatalf("got %+v", d)
	}
}

// A worker repeats Finish when the answer is lost. If an admin replays the delivery in
// between, the repeated call must not cancel the replay.
func TestRepeatedFinishDoesNotUndoReplay(t *testing.T) {
	g := start(t)
	ctx := t.Context()
	src := g.source()
	g.destination(src, "http://127.0.0.1:1", nil)
	_, a := g.send(src, "evt-1", "{}")
	jobs, err := g.db.Claim(ctx, 1, 1, nil, time.Minute)
	must(t, err)
	result := store.Result{Status: "dead", StartedAt: time.Now()}
	must(t, g.db.Finish(ctx, jobs[0], result))
	must(t, g.db.Replay(ctx, jobs[0].DeliveryID))
	must(t, g.db.Finish(ctx, jobs[0], result))
	if d := g.event(a.EventID).Deliveries[0]; d.Status != "pending" {
		t.Fatalf("the replay was lost: %+v", d)
	}
}

func TestShutdownWaitsForRequestsInFlight(t *testing.T) {
	g := start(t)
	started := make(chan struct{})
	src := g.source()
	g.destination(src, server(t, func(http.ResponseWriter, *http.Request) {
		close(started)
		time.Sleep(300 * time.Millisecond)
	}), nil)
	_, a := g.send(src, "evt-1", "{}")
	stop := g.work()
	<-started
	stop()
	if d := g.event(a.EventID).Deliveries[0]; d.Status != "delivered" {
		t.Fatalf("got %+v", d)
	}
}

func TestPausedDestinationKeepsEvents(t *testing.T) {
	g := start(t)
	src := g.source()
	dst := g.destination(src, server(t, func(http.ResponseWriter, *http.Request) {}), nil)
	path := "/v1/destinations/" + dst.ID.String()
	if s := g.call("PATCH", path, map[string]any{"enabled": false}, nil); s != 200 {
		t.Fatalf("pause: %d", s)
	}
	_, a := g.send(src, "evt-1", "{}")
	g.work()
	time.Sleep(150 * time.Millisecond)
	if d := g.event(a.EventID).Deliveries[0]; d.AttemptCount != 0 {
		t.Fatalf("paused destination was called: %+v", d)
	}
	g.call("PATCH", path, map[string]any{"enabled": true}, nil)
	g.waitStatus(a.EventID, "delivered")
}

func TestBacklogShowsWhichDestinationIsWaiting(t *testing.T) {
	g := start(t)
	waiting, idle := g.source(), g.source()
	stuck := g.destination(waiting, "http://127.0.0.1:1", nil)
	g.destination(idle, "http://127.0.0.1:1", nil)
	g.send(waiting, "evt-1", "{}")
	time.Sleep(50 * time.Millisecond)
	g.send(waiting, "evt-2", "{}")

	measure := func() map[uuid.UUID]store.Backlog {
		all, err := g.db.Backlogs(t.Context())
		must(t, err)
		byID := map[uuid.UUID]store.Backlog{}
		for _, b := range all {
			byID[b.DestinationID] = b
		}
		return byID
	}
	got := measure()
	if b := got[stuck.ID]; len(got) != 2 || b.Pending != 2 || b.OldestSeconds < 0.05 || b.OldestSeconds > 10 {
		t.Fatalf("got %+v", got)
	}
	for id, b := range got {
		if id != stuck.ID && (b.Pending != 0 || b.OldestSeconds != 0) {
			t.Fatalf("idle destination: %+v", b)
		}
	}
	g.call("PATCH", "/v1/destinations/"+stuck.ID.String(), map[string]any{"enabled": false}, nil)
	if b := measure()[stuck.ID]; b.Pending != 2 || b.OldestSeconds != 0 {
		t.Fatalf("a paused destination must not look late: %+v", b)
	}
}

func TestRefusesPrivateAddressesAndRedirects(t *testing.T) {
	g := start(t)
	var calls atomic.Int32
	target := server(t, func(http.ResponseWriter, *http.Request) { calls.Add(1) })
	one := map[string]any{"max_attempts": 1}

	src := g.source()
	g.destination(src, target, one)
	_, a := g.send(src, "evt-1", "{}")
	stop := g.work(func(o *delivery.Options) { o.AllowPrivate = false })
	if d := g.waitStatus(a.EventID, "dead"); !strings.Contains(*d.Attempts[0].Error, "not public") {
		t.Fatalf("got %+v", d)
	}
	stop()

	src = g.source()
	g.destination(src, server(t, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target, http.StatusTemporaryRedirect)
	}), one)
	_, a = g.send(src, "evt-1", "{}")
	g.work()
	g.waitStatus(a.EventID, "dead")
	if calls.Load() != 0 {
		t.Fatal("the payload reached an address it should not")
	}
}
