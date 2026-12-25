package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/pipeline"
	"github.com/tranlynhathao/millrace/internal/schedule"
)

// Schedule starts a job or a pipeline run by the clock.
type Schedule struct {
	ID       uuid.UUID       `json:"id"`
	Name     string          `json:"name"`
	Cron     string          `json:"cron"`
	Timezone string          `json:"timezone"`
	Tool     string          `json:"tool,omitempty"`
	Pipeline string          `json:"pipeline,omitempty"`
	Params   json.RawMessage `json:"params"`
	Inputs   []string        `json:"inputs"`
	// SkipIfRunning leaves a moment out while the start before it has not ended.
	SkipIfRunning bool      `json:"skip_if_running"`
	Paused        bool      `json:"paused"`
	NextAt        time.Time `json:"-"`
	CreatedAt     time.Time `json:"created_at"`
	// Owner is the key the jobs are submitted as.
	Owner     uuid.UUID `json:"owner"`
	OwnerName string    `json:"owner_name"`
	Last      *Firing   `json:"last,omitempty"`
}

// Firing is what happened when a schedule was due.
type Firing struct {
	DueAt time.Time `json:"due_at"`
	At    time.Time `json:"at"`
	// Missed counts the earlier moments, passed while nothing ran, that this one
	// stands for.
	Missed  int        `json:"missed,omitempty"`
	Outcome string     `json:"outcome"` // started, skipped or failed
	Job     *uuid.UUID `json:"job,omitempty"`
	Run     *uuid.UUID `json:"run,omitempty"`
	// State is how the job or run stands now.
	State   string `json:"state,omitempty"`
	Message string `json:"message,omitempty"`
}

const scheduleColumns = `s.id, s.name, s.cron, s.timezone, coalesce(s.tool, ''), coalesce(s.pipeline, ''), s.params,
	s.inputs, s.skip_if_running, s.paused, s.next_at, s.created_at, s.owner, k.name`

func scanSchedule(row pgx.CollectableRow) (s Schedule, err error) {
	var params []byte
	err = row.Scan(&s.ID, &s.Name, &s.Cron, &s.Timezone, &s.Tool, &s.Pipeline, &params, &s.Inputs, &s.SkipIfRunning,
		&s.Paused, &s.NextAt, &s.CreatedAt, &s.Owner, &s.OwnerName)
	s.Params = params
	return s, err
}

// CreateSchedule stores a schedule of the caller's project. The caller has
// checked what it starts, and set NextAt.
func (s *Store) CreateSchedule(ctx context.Context, who access.Principal, n Schedule) (Schedule, error) {
	n.ID = uuid.New()
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO schedules (id, project_id, owner, name, cron, timezone, tool, pipeline,
				params, inputs, skip_if_running, next_at)
			VALUES ($1, $2, $3, $4, $5, $6, nullif($7, ''), nullif($8, ''), $9, $10, $11, $12)`,
			n.ID, who.Project.ID, who.Key.ID, n.Name, n.Cron, n.Timezone, n.Tool, n.Pipeline, n.Params, n.Inputs,
			n.SkipIfRunning, n.NextAt)
		var taken *pgconn.PgError
		if errors.As(err, &taken) && taken.Code == "23505" {
			return ErrExists
		}
		if err != nil {
			return err
		}
		return audit(ctx, tx, who.Project.ID, Actor(who.Key), "schedule.create", n.ID.String(), map[string]any{
			"name": n.Name, "cron": n.Cron, "timezone": n.Timezone, "tool": n.Tool, "pipeline": n.Pipeline})
	})
	if err != nil {
		return Schedule{}, err
	}
	return s.Schedule(ctx, who.Project.ID, n.ID.String())
}

// Schedules returns the project's schedules by name, or the one with the given
// id or name, each with its latest firing.
func (s *Store) Schedules(ctx context.Context, project uuid.UUID, ref string) ([]Schedule, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+scheduleColumns+` FROM schedules s JOIN api_keys k ON k.id = s.owner
		WHERE s.project_id = $1 AND s.deleted_at IS NULL AND ($2 = '' OR s.name = $2 OR s.id::text = $2)
		ORDER BY s.name`, project, ref)
	if err != nil {
		return nil, err
	}
	found, err := pgx.CollectRows(rows, scanSchedule)
	if err != nil {
		return nil, err
	}
	for i := range found {
		last, err := s.Firings(ctx, found[i].ID, 1)
		if err != nil {
			return nil, err
		}
		if len(last) > 0 {
			found[i].Last = &last[0]
		}
	}
	return found, nil
}

// Schedule returns one of the project's schedules, by id or name.
func (s *Store) Schedule(ctx context.Context, project uuid.UUID, ref string) (Schedule, error) {
	if ref == "" {
		return Schedule{}, ErrNotFound
	}
	found, err := s.Schedules(ctx, project, ref)
	if err != nil {
		return Schedule{}, err
	}
	if len(found) == 0 {
		return Schedule{}, ErrNotFound
	}
	return found[0], nil
}

// Firings returns what a schedule did, newest first. The caller has checked
// that the schedule is the project's.
func (s *Store) Firings(ctx context.Context, id uuid.UUID, limit int) ([]Firing, error) {
	rows, err := s.pool.Query(ctx, `SELECT f.due_at, f.at, f.missed, f.outcome, f.job_id, f.run_id,
			coalesce(j.state::text, r.state, ''), f.message
		FROM firings f LEFT JOIN jobs j ON j.id = f.job_id LEFT JOIN runs r ON r.id = f.run_id
		WHERE f.schedule_id = $1 ORDER BY f.due_at DESC LIMIT $2`, id, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (f Firing, err error) {
		return f, row.Scan(&f.DueAt, &f.At, &f.Missed, &f.Outcome, &f.Job, &f.Run, &f.State, &f.Message)
	})
}

// PauseSchedule stops a schedule from starting anything until it is resumed.
func (s *Store) PauseSchedule(ctx context.Context, actor string, project, id uuid.UUID) error {
	return s.changeSchedule(ctx, actor, "schedule.pause", project, id,
		"UPDATE schedules SET paused = true WHERE id = $1 AND project_id = $2 AND deleted_at IS NULL")
}

// ResumeSchedule waits for the next moment from next on: what passed while the
// schedule was paused is not made up.
func (s *Store) ResumeSchedule(ctx context.Context, actor string, project, id uuid.UUID, next time.Time) error {
	return s.changeSchedule(ctx, actor, "schedule.resume", project, id,
		`UPDATE schedules SET paused = false, next_at = CASE WHEN paused THEN $3 ELSE next_at END
		WHERE id = $1 AND project_id = $2 AND deleted_at IS NULL`, next)
}

// DeleteSchedule removes a schedule. What it started stays.
func (s *Store) DeleteSchedule(ctx context.Context, actor string, project, id uuid.UUID) error {
	return s.changeSchedule(ctx, actor, "schedule.delete", project, id,
		"UPDATE schedules SET deleted_at = now() WHERE id = $1 AND project_id = $2 AND deleted_at IS NULL")
}

func (s *Store) changeSchedule(ctx context.Context, actor, action string, project, id uuid.UUID, sql string, more ...any) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, sql, append([]any{id, project}, more...)...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return audit(ctx, tx, project, actor, action, id.String(), nil)
	})
}

// refused is a start that cannot be made as things are, which the schedule's
// history reports; any other error is tried again.
type refused struct{ reason string }

func (r refused) Error() string { return r.reason }

// FireDue takes one schedule whose moment has come, starts what it names and
// sets the next moment, all in one transaction. The row stays locked until then
// and other replicas pass over it, so a moment is started once. It returns nil
// when nothing is due. A schedule that cannot be fired for want of a
// dependency is returned with the error; passing it in skip lets the others
// that are due go ahead of it.
func (s *Store) FireDue(ctx context.Context, maxAttempts int, headers map[string]string,
	skip []uuid.UUID) (id uuid.UUID, fired *Firing, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var now time.Time
		var project uuid.UUID
		var n Schedule
		var params []byte
		err := tx.QueryRow(ctx, `SELECT now(), id, project_id, owner, name, cron, timezone, coalesce(tool, ''),
				coalesce(pipeline, ''), params, inputs, skip_if_running, next_at
			FROM schedules WHERE next_at <= now() AND NOT paused AND deleted_at IS NULL AND id <> ALL ($1)
			ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED`, append([]uuid.UUID{}, skip...)).
			Scan(&now, &n.ID, &project, &n.Owner, &n.Name, &n.Cron, &n.Timezone, &n.Tool, &n.Pipeline, &params,
				&n.Inputs, &n.SkipIfRunning, &n.NextAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		n.Params, id = params, n.ID
		f := Firing{At: now, DueAt: n.NextAt, Outcome: "started"}
		next, pause := n.NextAt, false
		timetable, unreadable := schedule.Parse(n.Cron, n.Timezone)
		if unreadable == nil {
			f.DueAt, f.Missed, next = timetable.Due(n.NextAt, now)
		}

		// The moment is written down before anything is started. One that is
		// there already is never started again, whatever happened to next_at.
		tag, err := tx.Exec(ctx, `INSERT INTO firings (schedule_id, due_at, at, missed, outcome)
			VALUES ($1, $2, $3, $4, 'started') ON CONFLICT DO NOTHING`, n.ID, f.DueAt, f.At, f.Missed)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			_, err := tx.Exec(ctx, "UPDATE schedules SET next_at = $2 WHERE id = $1", n.ID, next)
			fired = &Firing{DueAt: f.DueAt, At: now, Outcome: "repeated"}
			return err
		}

		who, alive, err := keyOf(ctx, tx, n.Owner)
		if err != nil {
			return err
		}
		switch {
		case unreadable != nil:
			f.Outcome, f.Message, pause = "failed", unreadable.Error()+": paused", true
		case !alive:
			// A revoked or expired key starts nothing, by the clock either.
			f.Outcome, f.Message, pause = "failed", "the key that made this schedule no longer works: paused", true
		default:
			busy := false
			if n.SkipIfRunning {
				if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM firings f
					LEFT JOIN jobs j ON j.id = f.job_id LEFT JOIN runs r ON r.id = f.run_id
					WHERE f.schedule_id = $1 AND (j.state IN ('queued', 'running') OR r.state = 'running'))`, n.ID).
					Scan(&busy); err != nil {
					return err
				}
			}
			if busy {
				f.Outcome, f.Message = "skipped", "the start before this one had not ended"
				break
			}
			// A savepoint, so that a refusal leaves nothing behind but its record.
			err := pgx.BeginFunc(ctx, tx, func(tx pgx.Tx) error {
				var err error
				f.Job, f.Run, err = s.start(ctx, tx, who, n, maxAttempts, headers)
				return err
			})
			var no refused
			switch {
			case errors.As(err, &no):
				f.Outcome, f.Message, f.Job, f.Run = "failed", no.reason, nil, nil
			case errors.Is(err, ErrProjectLimit), errors.Is(err, ErrKeyLimit):
				f.Outcome, f.Message, f.Job, f.Run = "failed", err.Error(), nil, nil
			case err != nil:
				return err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE firings SET outcome = $3, job_id = $4, run_id = $5, message = $6
			WHERE schedule_id = $1 AND due_at = $2`, n.ID, f.DueAt, f.Outcome, f.Job, f.Run, f.Message); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE schedules SET next_at = $2, paused = paused OR $3 WHERE id = $1",
			n.ID, next, pause); err != nil {
			return err
		}
		// A start is in the audit log as the job or run it makes.
		if f.Outcome != "started" {
			if err := audit(ctx, tx, project, scheduleActor(n), "schedule."+f.Outcome, n.ID.String(),
				map[string]any{"name": n.Name, "reason": f.Message}); err != nil {
				return err
			}
		}
		fired = &f
		return nil
	})
	if err != nil {
		return id, nil, err
	}
	return id, fired, nil
}

func scheduleActor(n Schedule) string { return "schedule " + n.ID.String() + " " + n.Name }

// keyOf returns who the key speaks for, and whether it may still submit.
func keyOf(ctx context.Context, q querier, id uuid.UUID) (who access.Principal, alive bool, err error) {
	err = q.QueryRow(ctx, "SELECT "+keyColumns+", "+projectColumns+`,
			k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at > now()) AND 'submit' = ANY (k.scopes)
		FROM api_keys k JOIN projects p ON p.id = k.project_id WHERE k.id = $1`, id).
		Scan(append(append(keyFields(&who.Key), projectFields(&who.Project)...), &alive)...)
	return who, alive, err
}

// start makes the job or run a schedule names, as things are now: the tool or
// pipeline may have changed since the schedule was made.
func (s *Store) start(ctx context.Context, tx pgx.Tx, who access.Principal, n Schedule, maxAttempts int,
	headers map[string]string) (job, run *uuid.UUID, err error) {
	if n.Tool != "" {
		t, err := toolFor(ctx, tx, who.Project.Name, n.Tool)
		if err != nil {
			return nil, nil, refused{err.Error()}
		}
		params, err := t.CheckParams(n.Params)
		if err := errors.Join(err, t.CheckInputs(len(n.Inputs))); err != nil {
			return nil, nil, refused{err.Error()}
		}
		made, _, err := s.insertJob(ctx, tx, who, scheduleActor(n), "",
			jobs.Spec{Tool: n.Tool, Params: params, Inputs: n.Inputs}, maxAttempts, headers)
		if err != nil {
			return nil, nil, err
		}
		return &made.ID, nil, nil
	}
	var manifest []byte
	err = tx.QueryRow(ctx, "SELECT manifest FROM pipelines WHERE project_id = $1 AND name = $2 ORDER BY revision DESC LIMIT 1",
		who.Project.ID, n.Pipeline).Scan(&manifest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, refused{fmt.Sprintf("there is no pipeline %q", n.Pipeline)}
	}
	if err != nil {
		return nil, nil, err
	}
	p, err := pipeline.Parse(manifest)
	if err != nil {
		return nil, nil, err
	}
	params, err := p.CheckParams(n.Params)
	if err != nil {
		return nil, nil, refused{err.Error()}
	}
	made, _, err := insertRun(ctx, tx, who, scheduleActor(n), "",
		NewRun{Pipeline: p, Params: params, Inputs: n.Inputs, MaxAttempts: maxAttempts, Headers: headers})
	if err != nil {
		return nil, nil, err
	}
	return nil, &made.ID, nil
}
