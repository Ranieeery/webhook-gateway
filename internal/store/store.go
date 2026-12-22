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

type Store struct{ pool *pgxpool.Pool }

func Open(ctx context.Context, url string, maxConns int) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = int32(maxConns)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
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

// InsertEvent stores the event and one delivery per destination in a single statement,
// hence atomically. A repeated event returns the ID of the original one.
func (s *Store) InsertEvent(ctx context.Context, e NewEvent) (id uuid.UUID, duplicate bool, err error) {
	id = uuid.NewV7()
	var inserted int
	err = s.pool.QueryRow(ctx, `
		WITH event AS (
			INSERT INTO events (id, source_id, external_id, content_type, body)
			VALUES ($1, $2, NULLIF($3, ''), $4, $5)
			ON CONFLICT (source_id, external_id) DO NOTHING
			RETURNING id
		), fanout AS (
			INSERT INTO deliveries (event_id, destination_id)
			SELECT event.id, d.id FROM event, destinations d WHERE d.source_id = $2
		)
		SELECT count(*) FROM event`,
		id, e.SourceID, e.ExternalID, e.ContentType, e.Body).Scan(&inserted)
	if err != nil || inserted == 1 {
		return id, false, err
	}
	err = s.pool.QueryRow(ctx, `SELECT id FROM events WHERE source_id = $1 AND external_id = $2`,
		e.SourceID, e.ExternalID).Scan(&id)
	return id, true, err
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
// the slots of the others.
func (s *Store) Claim(ctx context.Context, limit int, busy map[uuid.UUID]int, lease time.Duration) ([]Job, error) {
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
				LIMIT greatest(dst.max_concurrency - coalesce(busy.n, 0), 0)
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
		ids, counts, limit, lease))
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

// Finish records the attempt and moves the delivery on. If the lease expired and another
// worker claimed the delivery, the attempt number no longer matches and only the history
// is written. Calling it again with the same arguments is safe.
func (s *Store) Finish(ctx context.Context, j Job, r Result) error {
	_, err := s.pool.Exec(ctx, `
		WITH moved AS (
			UPDATE deliveries
			SET status = $3,
				next_attempt_at = CASE WHEN $3 = 'pending' THEN now() + $4::interval ELSE next_attempt_at END,
				finished_at = CASE WHEN $3 = 'pending' THEN NULL ELSE now() END
			WHERE id = $1 AND attempts = $2 AND status = 'pending'
		)
		INSERT INTO attempts (delivery_id, number, started_at, duration_ms, status_code, error, response)
		VALUES ($1, $2, $5, $6, NULLIF($7, 0), NULLIF($8, ''), NULLIF($9, ''))
		ON CONFLICT DO NOTHING`,
		j.DeliveryID, j.Attempt, r.Status, r.RetryIn, r.StartedAt, r.Duration.Milliseconds(),
		r.StatusCode, r.Error, r.Response)
	return err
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

// Backlog counts the pending deliveries, including the ones waiting for a retry.
func (s *Store) Backlog(ctx context.Context) (n int64, err error) {
	err = s.pool.QueryRow(ctx, `SELECT count(*) FROM deliveries WHERE status = 'pending'`).Scan(&n)
	return n, err
}

func all[T any](rows pgx.Rows, err error) ([]T, error) {
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[T])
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
