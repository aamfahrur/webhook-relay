// Package store keeps endpoints and events in PostgreSQL. The events table is
// also the delivery queue.
package store

import (
	"context"
	"crypto/rand"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var migrations embed.FS

var (
	ErrNotFound = errors.New("not found")
	// ErrLeaseLost means another worker claimed the event in the meantime.
	ErrLeaseLost = errors.New("delivery lease lost")
	// ErrInFlight means the event is being delivered right now.
	ErrInFlight = errors.New("event is being delivered")
)

type Endpoint struct {
	ID        string
	Name      string
	TargetURL string
	CreatedAt time.Time
}

// Event is the delivery record, without the payload.
type Event struct {
	ID         string
	EndpointID string
	Status     string
	Attempts   int
	LastStatus *int
	LastError  *string
	ReceivedAt time.Time
	FinishedAt *time.Time
	DueAt      time.Time
}

// Stats counts the events that are not delivered.
type Stats struct {
	Pending    int64 `json:"pending"`
	Delivering int64 `json:"delivering"`
	Failed     int64 `json:"failed"`
}

// Payload is the part of the incoming request that gets forwarded.
type Payload struct {
	Headers  http.Header
	RawQuery string
	Body     []byte
}

// Job is an event claimed by one worker.
type Job struct {
	EventID   string
	Attempt   int // over the event's lifetime
	Try       int // since the event was received or last replayed
	TargetURL string
	Payload
}

// Result is the outcome of one attempt.
type Result struct {
	Status  int // 0 if no response arrived
	Err     error
	RetryIn time.Duration // after a failure; 0 means give up
}

type Store struct{ db *pgxpool.Pool }

func New(db *pgxpool.Pool) *Store { return &Store{db: db} }

// Migrate applies the migrations this database has not seen yet, in file name
// order and in a single transaction.
func (s *Store) Migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		// The lock keeps replicas that start together from racing.
		if _, err := tx.Exec(ctx, `
			SELECT pg_advisory_xact_lock(727001);
			CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY)`); err != nil {
			return fmt.Errorf("prepare migrations: %w", err)
		}
		files, err := fs.Glob(migrations, "migrations/*.sql")
		if err != nil {
			return err
		}
		for _, name := range files {
			tag, err := tx.Exec(ctx, `INSERT INTO schema_migrations VALUES ($1) ON CONFLICT DO NOTHING`, name)
			if err != nil {
				return fmt.Errorf("record %s: %w", name, err)
			}
			if tag.RowsAffected() == 0 {
				continue // already applied
			}
			sql, err := migrations.ReadFile(name)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("apply %s: %w", name, err)
			}
		}
		return nil
	})
}

func (s *Store) Ping(ctx context.Context) error { return s.db.Ping(ctx) }

func (s *Store) CreateEndpoint(ctx context.Context, name, targetURL string) (Endpoint, error) {
	e := Endpoint{ID: "ep_" + rand.Text(), Name: name, TargetURL: targetURL}
	err := s.db.QueryRow(ctx,
		`INSERT INTO endpoints (id, name, target_url) VALUES ($1, $2, $3) RETURNING created_at`,
		e.ID, name, targetURL).Scan(&e.CreatedAt)
	if err != nil {
		return Endpoint{}, fmt.Errorf("create endpoint: %w", err)
	}
	return e, nil
}

func (s *Store) ListEndpoints(ctx context.Context) ([]Endpoint, error) {
	rows, err := s.db.Query(ctx,
		`SELECT id, name, target_url, created_at FROM endpoints ORDER BY created_at DESC, id`)
	if err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Endpoint])
}

// Enqueue commits an event. It returns ErrNotFound if the endpoint is unknown.
func (s *Store) Enqueue(ctx context.Context, endpointID string, p Payload) (string, error) {
	id := "evt_" + rand.Text()
	_, err := s.db.Exec(ctx,
		`INSERT INTO events (id, endpoint_id, headers, raw_query, body) VALUES ($1, $2, $3, $4, $5)`,
		id, endpointID, p.Headers, p.RawQuery, p.Body)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23503" { // foreign key violation
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("enqueue event: %w", err)
	}
	return id, nil
}

const eventColumns = `id, endpoint_id, status, attempts, last_status, last_error, received_at, finished_at, due_at`

// ListEvents returns the newest events, of any status if status is empty.
func (s *Store) ListEvents(ctx context.Context, status string, limit int) ([]Event, error) {
	rows, err := s.db.Query(ctx, `
		SELECT `+eventColumns+` FROM events
		WHERE $1 = '' OR status = $1
		ORDER BY received_at DESC, id LIMIT $2`, status, limit)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Event])
}

func (s *Store) GetEvent(ctx context.Context, id string) (Event, error) {
	rows, err := s.db.Query(ctx, `SELECT `+eventColumns+` FROM events WHERE id = $1`, id)
	if err != nil {
		return Event{}, fmt.Errorf("get event: %w", err)
	}
	e, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Event])
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, ErrNotFound
	}
	return e, err
}

// Stats reads only partial indexes, so delivered history does not slow it down.
func (s *Store) Stats(ctx context.Context) (Stats, error) {
	var st Stats
	err := s.db.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'pending'),
		       count(*) FILTER (WHERE status = 'delivering'),
		       (SELECT count(*) FROM events WHERE status = 'failed')
		FROM events WHERE status IN ('pending', 'delivering')`,
	).Scan(&st.Pending, &st.Delivering, &st.Failed)
	if err != nil {
		return Stats{}, fmt.Errorf("read stats: %w", err)
	}
	return st, nil
}

// Claim takes the event that has been due the longest, or returns nil if none is.
//
// SKIP LOCKED lets workers claim concurrently without blocking each other. The
// lease covers crashes: an event whose worker died becomes claimable again once
// the lease runs out.
func (s *Store) Claim(ctx context.Context, lease time.Duration) (*Job, error) {
	var j Job
	err := s.db.QueryRow(ctx, `
		UPDATE events e
		SET status = 'delivering', attempts = attempts + 1,
		    due_at = now() + make_interval(secs => $1)
		FROM endpoints ep
		WHERE ep.id = e.endpoint_id AND e.id = (
			SELECT id FROM events
			WHERE status IN ('pending', 'delivering') AND due_at <= now()
			ORDER BY due_at
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING e.id, e.attempts, e.attempts - e.attempts_before_replay, ep.target_url, e.headers, e.raw_query, e.body`,
		lease.Seconds(),
	).Scan(&j.EventID, &j.Attempt, &j.Try, &j.TargetURL, &j.Headers, &j.RawQuery, &j.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim event: %w", err)
	}
	return &j, nil
}

// Finish records the outcome: delivered, waiting for a retry, or failed for good.
// Matching on the attempt number stops a worker
// that overran its lease from overwriting the result of its successor.
func (s *Store) Finish(ctx context.Context, j *Job, r Result) error {
	status := "delivered"
	var lastStatus *int
	var lastError *string
	if r.Status != 0 {
		lastStatus = &r.Status
	}
	if r.Err != nil {
		status = "failed"
		if r.RetryIn > 0 {
			status = "pending"
		}
		msg := r.Err.Error()
		lastError = &msg
	}
	tag, err := s.db.Exec(ctx, `
		UPDATE events
		SET status = $3, last_status = $4, last_error = $5,
		    due_at = now() + make_interval(secs => $6),
		    finished_at = CASE WHEN $3 = 'pending' THEN NULL ELSE now() END
		WHERE id = $1 AND attempts = $2 AND status = 'delivering'`,
		j.EventID, j.Attempt, status, lastStatus, lastError, r.RetryIn.Seconds())
	if err != nil {
		return fmt.Errorf("finish event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

const replaySet = `status = 'pending', due_at = now(), finished_at = NULL, attempts_before_replay = attempts`

// Replay makes an event due now with a fresh retry budget. An event being
// delivered is left alone and reported as ErrInFlight.
func (s *Store) Replay(ctx context.Context, id string) (Event, error) {
	rows, err := s.db.Query(ctx,
		`UPDATE events SET `+replaySet+` WHERE id = $1 AND status <> 'delivering' RETURNING `+eventColumns, id)
	if err != nil {
		return Event{}, fmt.Errorf("replay event: %w", err)
	}
	e, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Event])
	if errors.Is(err, pgx.ErrNoRows) {
		if _, err := s.GetEvent(ctx, id); err != nil {
			return Event{}, err
		}
		return Event{}, ErrInFlight
	}
	return e, err
}

// ReplayFailed replays all failed events of an endpoint and returns how many.
func (s *Store) ReplayFailed(ctx context.Context, endpointID string) (int64, error) {
	var exists bool
	if err := s.db.QueryRow(ctx, `SELECT EXISTS (SELECT FROM endpoints WHERE id = $1)`, endpointID).Scan(&exists); err != nil {
		return 0, fmt.Errorf("look up endpoint: %w", err)
	}
	if !exists {
		return 0, ErrNotFound
	}
	tag, err := s.db.Exec(ctx,
		`UPDATE events SET `+replaySet+` WHERE endpoint_id = $1 AND status = 'failed'`, endpointID)
	if err != nil {
		return 0, fmt.Errorf("replay failed events: %w", err)
	}
	return tag.RowsAffected(), nil
}
