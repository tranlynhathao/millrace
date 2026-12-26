package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tranlynhathao/millrace/internal/workspace"
)

// WorkspaceQuota is what a project's workspaces may hold together when it has
// no limit of its own.
const WorkspaceQuota = 1 << 30

var (
	// ErrWorkspaceMoved means another job saved the workspace since this one
	// read it: what it made is from the wrong files and is not recorded.
	ErrWorkspaceMoved = errors.New("the workspace changed while the job ran")
	// ErrWorkspaceFull means the project's workspaces would hold more than it may.
	ErrWorkspaceFull = errors.New("the project's workspaces are full")
	// ErrWorkspaceInUse means jobs that are not done name the workspace.
	ErrWorkspaceInUse = errors.New("jobs that are not done use the workspace")
)

// Workspace is one folder as it was last saved.
type Workspace struct {
	Name    string           `json:"name"`
	Version int64            `json:"version"`
	Object  string           `json:"-"` // "" before the first save
	Bytes   int64            `json:"bytes"`
	Files   []workspace.File `json:"files,omitempty"`
	Jobs    int              `json:"jobs_waiting"` // queued or running
	UsedAt  time.Time        `json:"used_at"`
	Created time.Time        `json:"created_at"`
}

// SavedWorkspace is what a successful job leaves of its workspace.
type SavedWorkspace struct {
	Name    string
	Version int64 // the one the job started from
	Object  string
	Bytes   int64
	Files   []workspace.File
}

const workspaceColumns = `w.name, w.version, w.object, w.bytes, w.files, w.used_at, w.created_at,
	(SELECT count(*) FROM jobs j WHERE j.project_id = w.project_id AND j.workspace = w.name AND j.state IN ('queued', 'running'))`

func scanWorkspace(row pgx.Row) (w Workspace, err error) {
	var files []byte
	err = row.Scan(&w.Name, &w.Version, &w.Object, &w.Bytes, &files, &w.UsedAt, &w.Created, &w.Jobs)
	if errors.Is(err, pgx.ErrNoRows) {
		return w, ErrNotFound
	}
	if err != nil {
		return w, err
	}
	return w, json.Unmarshal(files, &w.Files)
}

// GetWorkspace returns one of the project's workspaces.
func (s *Store) GetWorkspace(ctx context.Context, project uuid.UUID, name string) (Workspace, error) {
	return scanWorkspace(s.pool.QueryRow(ctx, "SELECT "+workspaceColumns+
		" FROM workspaces w WHERE w.project_id = $1 AND w.name = $2", project, name))
}

// Workspaces returns the project's workspaces, the last used first, without
// their lists of files.
func (s *Store) Workspaces(ctx context.Context, project uuid.UUID) ([]Workspace, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+workspaceColumns+
		" FROM workspaces w WHERE w.project_id = $1 ORDER BY w.used_at DESC, w.name LIMIT 500", project)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Workspace, error) {
		w, err := scanWorkspace(row)
		w.Files = nil
		return w, err
	})
}

// DeleteWorkspace forgets a workspace that no unfinished job names, and returns
// the object the caller has to remove.
func (s *Store) DeleteWorkspace(ctx context.Context, actor string, project uuid.UUID, name string) (object string, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// The lock keeps a job from naming it between the look and the delete.
		if err := tx.QueryRow(ctx, "SELECT object FROM workspaces WHERE project_id = $1 AND name = $2 FOR UPDATE",
			project, name).Scan(&object); errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		} else if err != nil {
			return err
		}
		var used bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE project_id = $1 AND workspace = $2
			AND state IN ('queued', 'running'))`, project, name).Scan(&used); err != nil || used {
			return errors.Join(err, map[bool]error{true: ErrWorkspaceInUse}[used])
		}
		if _, err := tx.Exec(ctx, "DELETE FROM workspaces WHERE project_id = $1 AND name = $2", project, name); err != nil {
			return err
		}
		return audit(ctx, tx, project, actor, "workspace.delete", name, nil)
	})
	return object, err
}

// ExpireWorkspaces forgets those that no job has used for longer than age and
// returns their objects, for the caller to remove.
func (s *Store) ExpireWorkspaces(ctx context.Context, age time.Duration) (objects []string, err error) {
	rows, err := s.pool.Query(ctx, `DELETE FROM workspaces w WHERE w.used_at < now() - $1 * interval '1 millisecond'
		AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.project_id = w.project_id AND j.workspace = w.name
			AND j.state IN ('queued', 'running'))
		RETURNING w.object`, age.Milliseconds())
	if err != nil {
		return nil, err
	}
	objects, err = pgx.CollectRows(rows, pgx.RowTo[string])
	return objects, err
}

// openWorkspace makes sure the row is there and marks it used, in the
// transaction that accepts a job which names it.
func openWorkspace(ctx context.Context, tx pgx.Tx, project uuid.UUID, name string) error {
	_, err := tx.Exec(ctx, `INSERT INTO workspaces (project_id, name) VALUES ($1, $2)
		ON CONFLICT (project_id, name) DO UPDATE SET used_at = now()`, project, name)
	return err
}

// save moves a workspace to the version a job made, if it is still the version
// the job read and the project has room.
func (w *SavedWorkspace) save(ctx context.Context, tx pgx.Tx, project uuid.UUID) error {
	files, err := json.Marshal(w.Files)
	if err != nil {
		return err
	}
	// One save of a project at a time, so that two cannot both take the last room.
	var quota int64
	if err := tx.QueryRow(ctx, "SELECT workspace_bytes FROM projects WHERE id = $1 FOR NO KEY UPDATE", project).
		Scan(&quota); err != nil {
		return err
	}
	if quota == 0 {
		quota = WorkspaceQuota
	}
	var others, before int64
	if err := tx.QueryRow(ctx, `SELECT coalesce(sum(bytes) FILTER (WHERE name <> $2), 0),
		coalesce(sum(bytes) FILTER (WHERE name = $2), 0) FROM workspaces WHERE project_id = $1`, project, w.Name).
		Scan(&others, &before); err != nil {
		return err
	}
	// A project over its limit can still make a workspace smaller.
	if others+w.Bytes > quota && w.Bytes > before {
		return ErrWorkspaceFull
	}
	tag, err := tx.Exec(ctx, `UPDATE workspaces SET version = version + 1, object = $4, bytes = $5, files = $6, used_at = now()
		WHERE project_id = $1 AND name = $2 AND version = $3`, project, w.Name, w.Version, w.Object, w.Bytes, files)
	if err == nil && tag.RowsAffected() != 1 {
		err = ErrWorkspaceMoved
	}
	return err
}
