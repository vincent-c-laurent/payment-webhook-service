// Package store holds every SQL statement of the service.
package store

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"webhook-service/internal/webhook"
)

//go:embed schema.sql
var schema string

var (
	ErrLeaseLost = errors.New("another worker took over this event")
	ErrNotDead   = errors.New("event is not in the dead-letter list")
)

// ConflictError means that an event contradicts what is already recorded. Retrying cannot help.
type ConflictError struct{ Msg string }

func (e ConflictError) Error() string { return e.Msg }

type Store struct{ pool *pgxpool.Pool }

func Open(ctx context.Context, url string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{pool}, nil
}

func (s *Store) Close()                         { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

func (s *Store) Migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(727401)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
}

// Receive stores an event once. It reports true for the first copy.
// When it returns without error, the event is committed.
func (s *Store) Receive(ctx context.Context, id, typ string, body []byte) (first bool, err error) {
	var n int
	err = s.pool.QueryRow(ctx, `
		INSERT INTO webhook_events (id, type, body) VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET deliveries = webhook_events.deliveries + 1
		RETURNING deliveries`, id, typ, body).Scan(&n)
	return n == 1, err
}

type Job struct {
	ID       string
	Type     string
	Body     []byte
	Attempts int
	Applied  bool
	Notice   json.RawMessage
}

// Claim takes due events for one lease. An event whose worker died becomes due
// again when its lease ends.
func (s *Store) Claim(ctx context.Context, limit int, lease time.Duration) ([]Job, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE webhook_events e
		   SET state = 'processing', attempts = attempts + 1, run_at = now() + $2::interval
		 WHERE id IN (SELECT id FROM webhook_events
		               WHERE state IN ('pending', 'processing') AND run_at <= now()
		               ORDER BY run_at LIMIT $1 FOR UPDATE SKIP LOCKED)
		RETURNING id, type, body, attempts, applied_at IS NOT NULL, notice`, limit, lease)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Job])
}

// Apply writes the payment and marks the event as applied in one transaction,
// so a crash leaves both or neither. The update is safe in any order: a payment
// can only go from unconfirmed to confirmed, and the refunded total can only grow.
// It returns nil if the event changed nothing.
func (s *Store) Apply(ctx context.Context, j Job, c webhook.Change) (notice json.RawMessage, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO payments AS p (id, currency, amount, amount_refunded, succeeded_at)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (id) DO UPDATE
			   SET amount = COALESCE(p.amount, excluded.amount),
			       succeeded_at = COALESCE(p.succeeded_at, excluded.succeeded_at),
			       amount_refunded = GREATEST(p.amount_refunded, excluded.amount_refunded),
			       version = p.version + 1, updated_at = now()
			 WHERE p.currency = excluded.currency
			   AND ((p.amount IS NULL AND excluded.amount IS NOT NULL)
			        OR excluded.amount_refunded > p.amount_refunded)
			RETURNING jsonb_build_object('event_id', $6::text, 'payment_id', id, 'version', version,
			          'status', status, 'currency', currency, 'amount', amount, 'amount_refunded', amount_refunded)`,
			c.PaymentID, c.Currency, c.Amount, c.Refunded, c.SucceededAt, j.ID).Scan(&notice)
		if errors.Is(err, pgx.ErrNoRows) {
			var currency string
			var amount *int64
			if err := tx.QueryRow(ctx, `SELECT currency, amount FROM payments WHERE id = $1`, c.PaymentID).
				Scan(&currency, &amount); err != nil {
				return err
			}
			if currency != c.Currency {
				return ConflictError{fmt.Sprintf("currency is %s but the payment is recorded in %s", c.Currency, currency)}
			}
			if c.Amount != nil && amount != nil && *c.Amount != *amount {
				return ConflictError{fmt.Sprintf("amount is %d but the payment is recorded as %d", *c.Amount, *amount)}
			}
		} else if err != nil {
			return err
		}
		outcome := "recorded"
		if notice == nil {
			outcome = "no_change"
		}
		tag, err := tx.Exec(ctx, `
			UPDATE webhook_events SET applied_at = now(), outcome = $3, notice = $4
			 WHERE id = $1 AND attempts = $2 AND state = 'processing' AND applied_at IS NULL`,
			j.ID, j.Attempts, outcome, notice)
		if err == nil && tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return notice, nil
}

func (s *Store) Done(ctx context.Context, j Job, ignored bool) error {
	return s.finish(ctx, j, `state = 'done', finished_at = now(), last_error = NULL,
		outcome = CASE WHEN $3 THEN 'ignored' ELSE outcome END`, ignored)
}

func (s *Store) Retry(ctx context.Context, j Job, wait time.Duration, cause string) error {
	return s.finish(ctx, j, `state = 'pending', run_at = now() + $3::interval, last_error = $4`, wait, cause)
}

func (s *Store) Dead(ctx context.Context, j Job, cause string) error {
	return s.finish(ctx, j, `state = 'dead', finished_at = now(), last_error = $3`, cause)
}

func (s *Store) finish(ctx context.Context, j Job, set string, args ...any) error {
	tag, err := s.pool.Exec(ctx, `UPDATE webhook_events SET `+set+
		` WHERE id = $1 AND attempts = $2 AND state = 'processing'`, append([]any{j.ID, j.Attempts}, args...)...)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return err
}

type DeadLetter struct {
	ID         string    `json:"id"`
	Type       string    `json:"type"`
	Attempts   int       `json:"attempts"`
	LastError  string    `json:"last_error"`
	Recorded   bool      `json:"payment_recorded"`
	ReceivedAt time.Time `json:"received_at"`
	FailedAt   time.Time `json:"failed_at"`
}

func (s *Store) DeadLetters(ctx context.Context, limit int) ([]DeadLetter, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, type, attempts, COALESCE(last_error, ''), applied_at IS NOT NULL, received_at, finished_at
		  FROM webhook_events WHERE state = 'dead' ORDER BY finished_at LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[DeadLetter])
	if out == nil {
		out = []DeadLetter{}
	}
	return out, err
}

func (s *Store) Requeue(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE webhook_events SET state = 'pending', attempts = 0, run_at = now(), finished_at = NULL
		 WHERE id = $1 AND state = 'dead'`, id)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotDead
	}
	return err
}
