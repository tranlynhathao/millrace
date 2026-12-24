package store

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tranlynhathao/millrace/internal/access"
)

// ErrExists means the name is taken.
var ErrExists = errors.New("already exists")

// Operator is the actor of what the server's operator does.
const Operator = "operator"

// Actor names a key in the audit log.
func Actor(k access.Key) string { return "key " + k.ID.String() + " " + k.Name }

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// audit appends to the log, in the transaction of what it records.
func audit(ctx context.Context, q execer, project uuid.UUID, actor, action, target string, detail map[string]any) error {
	_, err := q.Exec(ctx, "INSERT INTO audit_log (project_id, actor, action, target, detail) VALUES ($1, $2, $3, $4, $5)",
		project, actor, action, target, detail)
	return err
}

// Audit records something that changed nothing else, such as a refusal.
func (s *Store) Audit(ctx context.Context, project uuid.UUID, actor, action, target string, detail map[string]any) error {
	return audit(ctx, s.pool, project, actor, action, target, detail)
}

// Events returns a project's audit log, newest first, from before the given
// id, or from the end when it is 0.
func (s *Store) Events(ctx context.Context, project uuid.UUID, before int64, limit int) ([]access.Event, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, at, actor, action, target, detail FROM audit_log
		WHERE project_id = $1 AND ($2 = 0 OR id < $2) ORDER BY id DESC LIMIT $3`, project, before, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (e access.Event, err error) {
		return e, row.Scan(&e.ID, &e.At, &e.Actor, &e.Action, &e.Target, &e.Detail)
	})
}

const projectColumns = "p.id, p.name, p.rate, p.running_jobs, p.jobs_per_day, p.created_at"

func projectFields(p *access.Project) []any {
	return []any{&p.ID, &p.Name, &p.Limits.RequestsPerSecond, &p.Limits.RunningJobs, &p.Limits.JobsPerDay, &p.CreatedAt}
}

const keyColumns = `k.id, k.name, k.prefix, k.scopes, k.rate, k.running_jobs, k.jobs_per_day,
	k.created_at, k.expires_at, k.revoked_at`

func keyFields(k *access.Key) []any {
	return []any{&k.ID, &k.Name, &k.Prefix, &k.Scopes, &k.Limits.RequestsPerSecond, &k.Limits.RunningJobs,
		&k.Limits.JobsPerDay, &k.CreatedAt, &k.ExpiresAt, &k.RevokedAt}
}

// CreateProject makes a project.
func (s *Store) CreateProject(ctx context.Context, actor, name string, limits access.Limits) (p access.Project, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `INSERT INTO projects AS p (id, name, rate, running_jobs, jobs_per_day)
			VALUES ($1, $2, $3, $4, $5) ON CONFLICT (name) DO NOTHING RETURNING `+projectColumns,
			uuid.New(), name, limits.RequestsPerSecond, limits.RunningJobs, limits.JobsPerDay).Scan(projectFields(&p)...)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrExists
		}
		if err != nil {
			return err
		}
		return audit(ctx, tx, p.ID, actor, "project.create", name, map[string]any{"limits": limits})
	})
	return p, err
}

// SetLimits replaces a project's limits.
func (s *Store) SetLimits(ctx context.Context, actor, name string, limits access.Limits) (p access.Project, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `UPDATE projects AS p SET rate = $2, running_jobs = $3, jobs_per_day = $4
			WHERE name = $1 RETURNING `+projectColumns,
			name, limits.RequestsPerSecond, limits.RunningJobs, limits.JobsPerDay).Scan(projectFields(&p)...)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		return audit(ctx, tx, p.ID, actor, "project.limits", name, map[string]any{"limits": limits})
	})
	return p, err
}

// Projects lists all projects, or finds the one named.
func (s *Store) Projects(ctx context.Context, name string) ([]access.Project, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+projectColumns+" FROM projects p WHERE $1 IN ('', name) ORDER BY name", name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (p access.Project, err error) {
		return p, row.Scan(projectFields(&p)...)
	})
}

// CreateKey stores a key of a project under the hash of its secret. The
// caller checks name, scopes and limits.
func (s *Store) CreateKey(ctx context.Context, actor string, project uuid.UUID, secret string, k access.Key) (access.Key, error) {
	var out access.Key
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `INSERT INTO api_keys AS k
			(id, project_id, name, key_hash, prefix, scopes, rate, running_jobs, jobs_per_day, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING `+keyColumns,
			uuid.New(), project, k.Name, access.Hash(secret), access.Prefix(secret), k.Scopes,
			k.Limits.RequestsPerSecond, k.Limits.RunningJobs, k.Limits.JobsPerDay, k.ExpiresAt).Scan(keyFields(&out)...)
		if err != nil {
			return err
		}
		return audit(ctx, tx, project, actor, "key.create", out.ID.String(),
			map[string]any{"name": out.Name, "scopes": out.Scopes, "limits": out.Limits, "expires_at": out.ExpiresAt})
	})
	return out, err
}

// Keys lists a project's keys, revoked ones too.
func (s *Store) Keys(ctx context.Context, project uuid.UUID) ([]access.Key, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+keyColumns+" FROM api_keys k WHERE project_id = $1 ORDER BY created_at, id", project)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (k access.Key, err error) {
		return k, row.Scan(keyFields(&k)...)
	})
}

// RevokeKey ends a key of the project at once.
func (s *Store) RevokeKey(ctx context.Context, actor string, project, id uuid.UUID) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE api_keys SET revoked_at = now()
			WHERE id = $1 AND project_id = $2 AND revoked_at IS NULL`, id, project)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return audit(ctx, tx, project, actor, "key.revoke", id.String(), nil)
	})
}

// Authenticate returns who holds a key that is neither revoked nor expired.
func (s *Store) Authenticate(ctx context.Context, secret string) (access.Principal, error) {
	var p access.Principal
	err := s.pool.QueryRow(ctx, "SELECT "+keyColumns+", "+projectColumns+` FROM api_keys k JOIN projects p ON p.id = k.project_id
		WHERE k.key_hash = $1 AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at > now())`,
		access.Hash(secret)).Scan(append(keyFields(&p.Key), projectFields(&p.Project)...)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, ErrNotFound
	}
	return p, err
}

// EnsureKey registers a key of the default project with every scope, if it is
// not registered yet: the key a new installation starts with.
func (s *Store) EnsureKey(ctx context.Context, name, secret string) error {
	_, err := s.Authenticate(ctx, secret)
	if !errors.Is(err, ErrNotFound) {
		return err
	}
	_, err = s.CreateKey(ctx, Operator, access.DefaultProject, secret, access.Key{Name: name, Scopes: access.All})
	var taken *pgconn.PgError
	if errors.As(err, &taken) && taken.Code == "23505" { // another replica was first, or the key was revoked
		return nil
	}
	return err
}
