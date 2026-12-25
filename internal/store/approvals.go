package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tranlynhathao/millrace/internal/access"
)

// Approval is a step of a run that a person decides.
type Approval struct {
	Run       uuid.UUID  `json:"run"`
	Pipeline  string     `json:"pipeline"`
	Step      string     `json:"step"`
	Message   string     `json:"message"`
	State     string     `json:"state"` // waiting, approved, rejected or expired
	Deadline  time.Time  `json:"deadline"`
	CreatedAt time.Time  `json:"created_at"`
	DecidedBy string     `json:"decided_by,omitempty"`
	DecidedAt *time.Time `json:"decided_at,omitempty"`
	Comment   string     `json:"comment,omitempty"`
}

// ErrDecided means the step no longer waits for anyone.
var ErrDecided = errors.New("the step no longer waits for a decision")

const approvalColumns = `a.run_id, r.pipeline, a.step, a.message, a.state, a.deadline, a.created_at,
	coalesce(a.decided_by, ''), a.decided_at, a.comment`

func (s *Store) approvals(ctx context.Context, where string, args ...any) ([]Approval, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+approvalColumns+" FROM approvals a JOIN runs r ON r.id = a.run_id WHERE "+where, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Approval])
}

// Waiting approvals of a project, the oldest first.
func (s *Store) WaitingApprovals(ctx context.Context, project uuid.UUID) ([]Approval, error) {
	return s.approvals(ctx, "r.project_id = $1 AND a.state = 'waiting' ORDER BY a.created_at, a.step LIMIT 200", project)
}

// RunApprovals returns the approval steps of one of the project's runs that
// have been reached.
func (s *Store) RunApprovals(ctx context.Context, project, run uuid.UUID) ([]Approval, error) {
	return s.approvals(ctx, "r.project_id = $1 AND a.run_id = $2", project, run)
}

// Decide approves or rejects a step that waits, and moves its run on. The run's
// row is locked and the step changes only while it waits, so of two decisions
// made at once, on one replica or two, one is recorded.
func (s *Store) Decide(ctx context.Context, who access.Principal, run uuid.UUID, step string, approve bool, comment string) error {
	state, action := "rejected", "approval.reject"
	if approve {
		state, action = "approved", "approval.approve"
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var found uuid.UUID
		err := tx.QueryRow(ctx, "SELECT id FROM runs WHERE id = $1 AND project_id = $2 FOR UPDATE", run, who.Project.ID).Scan(&found)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE approvals SET state = $3, decided_by = $4, decided_at = now(), comment = $5
			WHERE run_id = $1 AND step = $2 AND state = 'waiting' AND deadline > now()`,
			run, step, state, Actor(who.Key), comment)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			var exists bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM approvals WHERE run_id = $1 AND step = $2)",
				run, step).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return ErrNotFound
			}
			return ErrDecided
		}
		if err := audit(ctx, tx, who.Project.ID, Actor(who.Key), action, run.String(),
			map[string]any{"step": step, "comment": comment}); err != nil {
			return err
		}
		return advance(ctx, tx, run)
	})
}

// ExpireApprovals fails the steps nobody decided in time, and returns how many.
// Every replica may call it: a step expires once.
func (s *Store) ExpireApprovals(ctx context.Context) (int, error) {
	rows, err := s.pool.Query(ctx, "SELECT DISTINCT run_id FROM approvals WHERE state = 'waiting' AND deadline <= now() LIMIT 100")
	if err != nil {
		return 0, err
	}
	runs, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return 0, err
	}
	expired := 0
	for _, run := range runs {
		n := 0
		err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			var project uuid.UUID
			err := tx.QueryRow(ctx, "SELECT project_id FROM runs WHERE id = $1 FOR UPDATE SKIP LOCKED", run).Scan(&project)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil // another replica has it
			}
			if err != nil {
				return err
			}
			rows, err := tx.Query(ctx, `UPDATE approvals SET state = 'expired', decided_at = now()
				WHERE run_id = $1 AND state = 'waiting' AND deadline <= now() RETURNING step`, run)
			if err != nil {
				return err
			}
			steps, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil || len(steps) == 0 {
				return err
			}
			for _, step := range steps {
				if err := audit(ctx, tx, project, "millrace", "approval.expire", run.String(),
					map[string]any{"step": step}); err != nil {
					return err
				}
			}
			n = len(steps)
			return advance(ctx, tx, run)
		})
		if err != nil {
			return expired, fmt.Errorf("run %s: %w", run, err)
		}
		expired += n
	}
	return expired, nil
}
