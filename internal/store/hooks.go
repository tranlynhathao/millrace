package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Events a webhook can ask for. The job events are of jobs submitted on their
// own; the steps of a pipeline report through their run.
var Events = []string{"job.succeeded", "job.failed", "run.succeeded", "run.failed", "approval.waiting"}

// HookSubject is where deliveries wait in the queue.
const HookSubject = "hooks.deliver"

// Webhook is an address that is told what happens in a project.
type Webhook struct {
	ID        uuid.UUID `json:"id"`
	URL       string    `json:"url"`
	Events    []string  `json:"events"`
	CreatedAt time.Time `json:"created_at"`
}

// Delivery is one event for one webhook.
type Delivery struct {
	ID          uuid.UUID       `json:"id"`
	Event       string          `json:"event"`
	Data        json.RawMessage `json:"data"`
	State       string          `json:"state"` // pending, delivered or failed
	Attempts    int             `json:"attempts"`
	LastStatus  int             `json:"last_status,omitempty"`
	LastError   string          `json:"last_error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	DeliveredAt *time.Time      `json:"delivered_at,omitempty"`
}

// CreateWebhook stores a webhook. The caller checked the address and events.
func (s *Store) CreateWebhook(ctx context.Context, actor string, project uuid.UUID, url, secret string, events []string) (Webhook, error) {
	w := Webhook{ID: uuid.New(), URL: url, Events: events}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `INSERT INTO webhooks (id, project_id, url, events, secret) VALUES ($1, $2, $3, $4, $5)
			RETURNING created_at`, w.ID, project, url, events, secret).Scan(&w.CreatedAt); err != nil {
			return err
		}
		return audit(ctx, tx, project, actor, "webhook.create", w.ID.String(), map[string]any{"url": url, "events": events})
	})
	return w, err
}

// Webhooks lists a project's webhooks.
func (s *Store) Webhooks(ctx context.Context, project uuid.UUID) ([]Webhook, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, url, events, created_at FROM webhooks
		WHERE project_id = $1 AND deleted_at IS NULL ORDER BY created_at, id`, project)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (w Webhook, err error) {
		return w, row.Scan(&w.ID, &w.URL, &w.Events, &w.CreatedAt)
	})
}

// DeleteWebhook stops deliveries to a webhook of the project.
func (s *Store) DeleteWebhook(ctx context.Context, actor string, project, id uuid.UUID) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE webhooks SET deleted_at = now()
			WHERE id = $1 AND project_id = $2 AND deleted_at IS NULL`, id, project)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return audit(ctx, tx, project, actor, "webhook.delete", id.String(), nil)
	})
}

// Deliveries returns the newest deliveries of a webhook of the project.
func (s *Store) Deliveries(ctx context.Context, project, webhook uuid.UUID, limit int) ([]Delivery, error) {
	rows, err := s.pool.Query(ctx, `SELECT d.id, d.event, d.data, d.state, d.attempts, d.last_status, d.last_error,
			d.created_at, d.delivered_at FROM deliveries d JOIN webhooks w ON w.id = d.webhook_id
		WHERE d.webhook_id = $1 AND w.project_id = $2 ORDER BY d.created_at DESC, d.id LIMIT $3`, webhook, project, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (d Delivery, err error) {
		var data []byte
		err = row.Scan(&d.ID, &d.Event, &data, &d.State, &d.Attempts, &d.LastStatus, &d.LastError, &d.CreatedAt, &d.DeliveredAt)
		d.Data = data
		return d, err
	})
}

// emit writes, in the transaction of what happened, a delivery and its queue
// message for every webhook of the project that asked for the event.
func emit(ctx context.Context, tx pgx.Tx, project uuid.UUID, event string, data map[string]any) error {
	tag, err := tx.Exec(ctx, `
		WITH made AS (
			INSERT INTO deliveries (id, webhook_id, event, data)
			SELECT gen_random_uuid(), id, $2, $3 FROM webhooks
			WHERE project_id = $1 AND deleted_at IS NULL AND $2 = ANY (events)
			RETURNING id)
		INSERT INTO outbox (subject, payload, msg_id)
		SELECT $4, jsonb_build_object('delivery_id', id), id::text FROM made`, project, event, data, HookSubject)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	_, err = tx.Exec(ctx, "SELECT pg_notify('outbox', '')")
	return err
}

// Attempt is a delivery about to be sent.
type Attempt struct {
	Delivery
	URL    string
	Secret string
}

// NextAttempt counts an attempt at a pending delivery and returns what to
// send, or ErrNotFound when there is nothing left to do.
func (s *Store) NextAttempt(ctx context.Context, id uuid.UUID) (Attempt, error) {
	var a Attempt
	var data []byte
	err := s.pool.QueryRow(ctx, `UPDATE deliveries d SET attempts = d.attempts + 1 FROM webhooks w
		WHERE d.id = $1 AND w.id = d.webhook_id AND d.state = 'pending' AND w.deleted_at IS NULL
		RETURNING d.id, d.event, d.data, d.attempts, d.created_at, w.url, w.secret`, id).
		Scan(&a.ID, &a.Event, &data, &a.Attempts, &a.CreatedAt, &a.URL, &a.Secret)
	if errors.Is(err, pgx.ErrNoRows) {
		return a, ErrNotFound
	}
	a.Data = data
	return a, err
}

// Attempted records how an attempt went: delivered, failed for good, or still
// pending.
func (s *Store) Attempted(ctx context.Context, id uuid.UUID, state string, status int, problem string) error {
	_, err := s.pool.Exec(ctx, `UPDATE deliveries SET state = $2, last_status = $3, last_error = $4,
		delivered_at = CASE WHEN $2 = 'delivered' THEN now() END WHERE id = $1 AND state = 'pending'`,
		id, state, status, problem)
	return err
}
