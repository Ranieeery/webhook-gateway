// Package store holds every query the gateway runs against PostgreSQL.
package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

var ErrNotFound = errors.New("not found")

type Store struct {
	pool    *pgxpool.Pool
	events  batcher[NewEvent, Stored]
	results batcher[finished, struct{}]
}

func Open(ctx context.Context, url string, maxConns int) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = int32(maxConns)
	// Every query here touches few rows. The planner overestimates Claim, and compiling it
	// took about 30ms of a query that runs in 2ms.
	cfg.ConnConfig.RuntimeParams["jit"] = "off"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s := &Store{pool: pool}
	s.events.weigh = func(e NewEvent) int { return len(e.Body) }
	s.events.flush, s.events.size, s.events.flushers = s.insertEvents, 100, 4
	s.results.flush, s.results.size, s.results.flushers = s.finishAll, 100, 4
	return s, nil
}

func (s *Store) Close()                         { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Migrate applies the pending migrations. The advisory lock lets several instances
// start at the same time.
func (s *Store) Migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7263548190)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
			name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
			return err
		}
		files, err := fs.Glob(migrations, "migrations/*.sql") // sorted by name
		if err != nil {
			return err
		}
		for _, name := range files {
			tag, err := tx.Exec(ctx, `INSERT INTO schema_migrations (name) VALUES ($1) ON CONFLICT DO NOTHING`, name)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue
			}
			sql, err := migrations.ReadFile(name)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
		}
		return nil
	})
}

type Source struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Provider  string    `json:"provider"`
	Secret    []byte    `json:"-"`
	CreatedAt time.Time `json:"created_at"`
}

func (s *Store) CreateSource(ctx context.Context, src *Source) error {
	src.ID = uuid.NewV7()
	return s.pool.QueryRow(ctx, `INSERT INTO sources (id, name, provider, secret)
		VALUES ($1, $2, $3, $4) RETURNING created_at`,
		src.ID, src.Name, src.Provider, src.Secret).Scan(&src.CreatedAt)
}

func (s *Store) Source(ctx context.Context, id uuid.UUID) (Source, error) {
	return one[Source](s.pool.Query(ctx, `SELECT id, name, provider, secret, created_at FROM sources WHERE id = $1`, id))
}

func (s *Store) Sources(ctx context.Context) ([]Source, error) {
	return all[Source](s.pool.Query(ctx, `SELECT id, name, provider, secret, created_at FROM sources ORDER BY id`))
}

type Destination struct {
	ID             uuid.UUID `json:"id"`
	SourceID       uuid.UUID `json:"source_id"`
	URL            string    `json:"url"`
	Secret         []byte    `json:"-"`
	Enabled        bool      `json:"enabled"`
	TimeoutMS      int       `json:"timeout_ms"`
	MaxAttempts    int       `json:"max_attempts"`
	MaxConcurrency int       `json:"max_concurrency"` // per worker process
	CreatedAt      time.Time `json:"created_at"`
}

const destinationColumns = `id, source_id, url, secret, enabled, timeout_ms, max_attempts, max_concurrency, created_at`

func (s *Store) CreateDestination(ctx context.Context, d *Destination) error {
	d.ID = uuid.NewV7()
	err := s.pool.QueryRow(ctx, `INSERT INTO destinations
			(id, source_id, url, secret, enabled, timeout_ms, max_attempts, max_concurrency)
		SELECT $1, id, $3, $4, $5, $6, $7, $8 FROM sources WHERE id = $2 RETURNING created_at`,
		d.ID, d.SourceID, d.URL, d.Secret, d.Enabled, d.TimeoutMS, d.MaxAttempts, d.MaxConcurrency).Scan(&d.CreatedAt)
	return notFound(err)
}

func (s *Store) Destinations(ctx context.Context) ([]Destination, error) {
	return all[Destination](s.pool.Query(ctx, `SELECT `+destinationColumns+` FROM destinations ORDER BY id`))
}

// SetDestinationEnabled pauses or resumes a destination. Events received while it is
// paused wait as pending deliveries.
func (s *Store) SetDestinationEnabled(ctx context.Context, id uuid.UUID, enabled bool) (Destination, error) {
	return one[Destination](s.pool.Query(ctx, `UPDATE destinations SET enabled = $2 WHERE id = $1
		RETURNING `+destinationColumns, id, enabled))
}

type NewEvent struct {
	SourceID    uuid.UUID
	ExternalID  string // empty disables deduplication
	ContentType string
	Body        []byte
}

type Stored struct {
	ID        uuid.UUID
	Duplicate bool
	err       error // the original of a repeated event could not be read
}

// InsertEvent stores the event and one delivery per destination atomically. A repeated
// event returns the ID of the original one. Concurrent calls share a statement.
func (s *Store) InsertEvent(ctx context.Context, e NewEvent) (Stored, error) {
	stored, err := s.events.do(ctx, e)
	if err == nil {
		err = stored.err
	}
	return stored, err
}

func (s *Store) insertEvents(ctx context.Context, events []NewEvent) ([]Stored, error) {
	n := len(events)
	stored := make([]Stored, n)
	ids, sources := make([]uuid.UUID, n), make([]uuid.UUID, n)
	externalIDs, contentTypes, bodies := make([]string, n), make([]string, n), make([][]byte, n)
	for i, e := range events {
		ids[i], sources[i] = uuid.NewV7(), e.SourceID
		externalIDs[i], contentTypes[i], bodies[i] = e.ExternalID, e.ContentType, e.Body
	}
	// The order avoids deadlocks between batches that share repeated events.
	inserted, err := allValues[uuid.UUID](s.pool.Query(ctx, `
		WITH event AS (
			INSERT INTO events (id, source_id, external_id, content_type, body)
			SELECT id, source_id, NULLIF(external_id, ''), content_type, body
			FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::bytea[])
				AS new (id, source_id, external_id, content_type, body)
			ORDER BY source_id, external_id
			ON CONFLICT (source_id, external_id) DO NOTHING
			RETURNING id, source_id
		), fanout AS (
			INSERT INTO deliveries (event_id, destination_id)
			SELECT event.id, d.id FROM event JOIN destinations d ON d.source_id = event.source_id
		)
		SELECT id FROM event`, ids, sources, externalIDs, contentTypes, bodies))
	if err != nil {
		return nil, err
	}
	isNew := make(map[uuid.UUID]bool, len(inserted))
	for _, id := range inserted {
		isNew[id] = true
	}
	for i, id := range ids {
		stored[i] = Stored{ID: id, Duplicate: !isNew[id]}
	}
	if len(inserted) < n {
		s.findOriginals(ctx, stored, sources, externalIDs)
	}
	return stored, nil
}

// findOriginals fills the IDs of the repeated events. The new ones are committed by now,
// so a failure here is reported only to the callers that sent repeated events.
func (s *Store) findOriginals(ctx context.Context, stored []Stored, sources []uuid.UUID, externalIDs []string) {
	rows, err := s.pool.Query(ctx, `
		SELECT e.id, e.source_id, e.external_id
		FROM unnest($1::uuid[], $2::text[]) AS sent (source_id, external_id)
		JOIN events e USING (source_id, external_id)`, sources, externalIDs)
	type key struct {
		source   uuid.UUID
		external string
	}
	originals := map[key]uuid.UUID{}
	if err == nil {
		var id uuid.UUID
		var k key
		_, err = pgx.ForEachRow(rows, []any{&id, &k.source, &k.external}, func() error {
			originals[k] = id
			return nil
		})
	}
	for i := range stored {
		if !stored[i].Duplicate {
			continue
		}
		id, ok := originals[key{sources[i], externalIDs[i]}]
		if stored[i].ID = id; err != nil {
			stored[i].err = err
		} else if !ok {
			stored[i].err = ErrNotFound
		}
	}
}

// Job is a claimed delivery with everything needed to send it.
type Job struct {
	DeliveryID    uuid.UUID
	DestinationID uuid.UUID
	EventID       uuid.UUID
	Attempt       int // fencing token: total attempts, including the ones before a replay
	RoundAttempt  int // attempts since the creation or the last replay
	MaxAttempts   int
	URL           string
	Secret        []byte
	TimeoutMS     int
	ContentType   string
	Body          []byte
	ReceivedAt    time.Time
}

// Claim leases up to limit due deliveries. busy holds how many requests this worker has
// in flight per destination: a slow destination fills only its own quota and never takes
// the slots of the others. quota caps max_concurrency, so that a large value cannot take
// the whole worker.
func (s *Store) Claim(ctx context.Context, limit, quota int, busy map[uuid.UUID]int, lease time.Duration) ([]Job, error) {
	ids := make([]uuid.UUID, 0, len(busy))
	counts := make([]int, 0, len(busy))
	for id, n := range busy {
		ids = append(ids, id)
		counts = append(counts, n)
	}
	return all[Job](s.pool.Query(ctx, `
		WITH picked AS MATERIALIZED (
			SELECT due.id
			FROM destinations dst
			LEFT JOIN unnest($1::uuid[], $2::int[]) AS busy (id, n) ON busy.id = dst.id
			CROSS JOIN LATERAL (
				SELECT dl.id FROM deliveries dl
				WHERE dl.destination_id = dst.id AND dl.status = 'pending' AND dl.next_attempt_at <= now()
				ORDER BY dl.next_attempt_at
				LIMIT least($3, greatest(least(dst.max_concurrency, $5) - coalesce(busy.n, 0), 0))
				FOR UPDATE SKIP LOCKED
			) due
			WHERE dst.enabled
			ORDER BY random()
			LIMIT $3
		)
		UPDATE deliveries d
		SET attempts = d.attempts + 1, next_attempt_at = now() + $4::interval
		FROM picked, events e, destinations dst
		WHERE d.id = picked.id AND e.id = d.event_id AND dst.id = d.destination_id
		RETURNING d.id AS delivery_id, d.destination_id, d.event_id, d.attempts AS attempt,
			d.attempts - d.attempts_base AS round_attempt, dst.max_attempts, dst.url, dst.secret,
			dst.timeout_ms, e.content_type, e.body, e.received_at`,
		ids, counts, limit, lease, quota))
}

type Result struct {
	Status     string        // delivered, dead or pending (retry)
	RetryIn    time.Duration // used when pending
	StartedAt  time.Time
	Duration   time.Duration
	StatusCode int // zero when no response arrived
	Error      string
	Response   string
}

type finished struct {
	Job
	Result
}

// Finish records the attempt and moves the delivery on. If the lease expired and another
// worker claimed the delivery, the attempt number no longer matches and only the history
// is written. Calling it again with the same arguments is safe. Concurrent calls share a
// statement.
func (s *Store) Finish(ctx context.Context, j Job, r Result) error {
	_, err := s.results.do(ctx, finished{j, r})
	return err
}

func (s *Store) finishAll(ctx context.Context, all []finished) ([]struct{}, error) {
	n := len(all)
	ids, numbers, statuses := make([]uuid.UUID, n), make([]int, n), make([]string, n)
	retryIn, startedAt, durations := make([]time.Duration, n), make([]time.Time, n), make([]int64, n)
	codes, errs, responses := make([]int, n), make([]string, n), make([]string, n)
	for i, f := range all {
		ids[i], numbers[i], statuses[i] = f.DeliveryID, f.Attempt, f.Status
		retryIn[i], startedAt[i], durations[i] = f.RetryIn, f.StartedAt, f.Duration.Milliseconds()
		codes[i], errs[i], responses[i] = f.StatusCode, f.Error, f.Response
	}
	_, err := s.pool.Exec(ctx, `
		WITH result AS MATERIALIZED (
			SELECT * FROM unnest($1::uuid[], $2::int[], $3::text[], $4::interval[], $5::timestamptz[],
				$6::int[], $7::int[], $8::text[], $9::text[])
				AS r (id, number, status, retry_in, started_at, duration_ms, status_code, error, response)
		), moved AS (
			UPDATE deliveries d
			SET status = r.status,
				next_attempt_at = CASE WHEN r.status = 'pending' THEN now() + r.retry_in ELSE d.next_attempt_at END,
				finished_at = CASE WHEN r.status = 'pending' THEN NULL ELSE now() END
			FROM result r
			WHERE d.id = r.id AND d.attempts = r.number AND d.status = 'pending'
				-- Already recorded: this is a repeated call, and a replay may have come between.
				AND NOT EXISTS (SELECT FROM attempts a WHERE a.delivery_id = r.id AND a.number = r.number)
		)
		INSERT INTO attempts (delivery_id, number, started_at, duration_ms, status_code, error, response)
		SELECT id, number, started_at, duration_ms, NULLIF(status_code, 0), NULLIF(error, ''), NULLIF(response, '')
		FROM result
		ON CONFLICT DO NOTHING`,
		ids, numbers, statuses, retryIn, startedAt, durations, codes, errs, responses)
	return make([]struct{}, n), err
}

type Event struct {
	ID          uuid.UUID `json:"id"`
	SourceID    uuid.UUID `json:"source_id"`
	ExternalID  *string   `json:"external_id"`
	ContentType string    `json:"content_type"`
	ReceivedAt  time.Time `json:"received_at"`
}

type EventFilter struct {
	SourceID *uuid.UUID
	Status   *string    // events with at least one delivery in this status
	Before   *uuid.UUID // cursor: the last ID of the previous page
	Limit    int
}

func (s *Store) Events(ctx context.Context, f EventFilter) ([]Event, error) {
	return all[Event](s.pool.Query(ctx, `
		SELECT id, source_id, external_id, content_type, received_at FROM events e
		WHERE ($1::uuid IS NULL OR source_id = $1)
			AND ($2::text IS NULL OR EXISTS (SELECT FROM deliveries d WHERE d.event_id = e.id AND d.status = $2))
			AND ($3::uuid IS NULL OR id < $3)
		ORDER BY id DESC LIMIT $4`, f.SourceID, f.Status, f.Before, f.Limit))
}

type Delivery struct {
	ID            uuid.UUID  `json:"id"`
	DestinationID uuid.UUID  `json:"destination_id"`
	Status        string     `json:"status"`
	AttemptCount  int        `json:"attempt_count"`
	NextAttemptAt *time.Time `json:"next_attempt_at"` // for one in flight, the end of its lease
	FinishedAt    *time.Time `json:"finished_at"`
	Attempts      []Attempt  `json:"attempts" db:"-"`
}

type Attempt struct {
	DeliveryID uuid.UUID `json:"-"`
	Number     int       `json:"number"`
	StartedAt  time.Time `json:"started_at"`
	DurationMS int       `json:"duration_ms"`
	StatusCode *int      `json:"status_code"`
	Error      *string   `json:"error"`
	Response   *string   `json:"response"`
}

type EventDetail struct {
	Event
	Body       []byte     `json:"body"` // base64 in JSON, since payloads may be binary
	Deliveries []Delivery `json:"deliveries"`
}

func (s *Store) Event(ctx context.Context, id uuid.UUID) (EventDetail, error) {
	var d EventDetail
	err := s.pool.QueryRow(ctx, `SELECT id, source_id, external_id, content_type, received_at, body
		FROM events WHERE id = $1`, id).
		Scan(&d.ID, &d.SourceID, &d.ExternalID, &d.ContentType, &d.ReceivedAt, &d.Body)
	if err != nil {
		return d, notFound(err)
	}
	d.Deliveries, err = all[Delivery](s.pool.Query(ctx, `SELECT id, destination_id, status, attempts AS attempt_count,
			CASE WHEN status = 'pending' THEN next_attempt_at END AS next_attempt_at, finished_at
		FROM deliveries WHERE event_id = $1 ORDER BY id`, id))
	if err != nil {
		return d, err
	}
	attempts, err := all[Attempt](s.pool.Query(ctx, `SELECT a.delivery_id, a.number, a.started_at, a.duration_ms,
			a.status_code, a.error, a.response
		FROM attempts a JOIN deliveries d ON d.id = a.delivery_id WHERE d.event_id = $1 ORDER BY a.number`, id))
	if err != nil {
		return d, err
	}
	for i := range d.Deliveries {
		d.Deliveries[i].Attempts = []Attempt{}
		for _, a := range attempts {
			if a.DeliveryID == d.Deliveries[i].ID {
				d.Deliveries[i].Attempts = append(d.Deliveries[i].Attempts, a)
			}
		}
	}
	return d, nil
}

const replaySet = `UPDATE deliveries SET status = 'pending', attempts_base = attempts,
	next_attempt_at = now(), finished_at = NULL `

// Replay schedules a finished delivery again with a full set of attempts. It returns
// ErrNotFound when the delivery does not exist or is still pending.
func (s *Store) Replay(ctx context.Context, deliveryID uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, replaySet+`WHERE id = $1 AND status <> 'pending'`, deliveryID)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// ReplayDead schedules every dead delivery of a destination, typically after an outage.
func (s *Store) ReplayDead(ctx context.Context, destinationID uuid.UUID) (int64, error) {
	tag, err := s.pool.Exec(ctx, replaySet+`WHERE destination_id = $1 AND status = 'dead'`, destinationID)
	return tag.RowsAffected(), err
}

type Backlog struct {
	DestinationID uuid.UUID
	Source        string
	Pending       int64
	OldestSeconds float64 // zero when nothing is pending or the destination is paused
}

// Backlogs measures the pending deliveries of every destination, including the ones
// waiting for a retry. Delivery IDs are UUIDv7, so they tell when each one was created.
func (s *Store) Backlogs(ctx context.Context) ([]Backlog, error) {
	return all[Backlog](s.pool.Query(ctx, `
		SELECT dst.id AS destination_id, src.name AS source, coalesce(p.pending, 0) AS pending,
			CASE WHEN dst.enabled THEN coalesce(extract(epoch FROM now() - p.oldest), 0) ELSE 0 END::float8 AS oldest_seconds
		FROM destinations dst
		JOIN sources src ON src.id = dst.source_id
		LEFT JOIN (
			SELECT destination_id, count(*) AS pending, min(uuid_extract_timestamp(id)) AS oldest
			FROM deliveries WHERE status = 'pending' GROUP BY destination_id
		) p ON p.destination_id = dst.id`))
}

func all[T any](rows pgx.Rows, err error) ([]T, error) {
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[T])
}

func allValues[T any](rows pgx.Rows, err error) ([]T, error) {
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[T])
}

func one[T any](rows pgx.Rows, err error) (T, error) {
	if err != nil {
		var zero T
		return zero, err
	}
	v, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[T])
	return v, notFound(err)
}

func notFound(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}
