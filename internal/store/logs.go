package store

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tranlynhathao/millrace/internal/jobs"
)

// AppendLog adds lines to a job's log and records how far it is, for the
// attempt that holds the claim: one that was taken over writes nothing.
func (s *Store) AppendLog(ctx context.Context, id uuid.UUID, epoch int64, lines []string, progress int) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var attempt int
		err := tx.QueryRow(ctx, `UPDATE jobs SET progress = $3 WHERE id = $1 AND epoch = $2 RETURNING attempts`,
			id, epoch, progress).Scan(&attempt)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil || len(lines) == 0 {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO job_logs (job_id, attempt, line)
			SELECT $1, $2, line FROM unnest($3::text[]) WITH ORDINALITY AS l (line, n) ORDER BY n`, id, attempt, storableLines(lines))
		return err
	})
}

// JobLog returns the lines of one of the project's jobs that follow the line
// after, oldest first, and how far the job says it is, in percent.
func (s *Store) JobLog(ctx context.Context, project, id uuid.UUID, after int64, limit int) ([]jobs.LogLine, int, error) {
	var progress int
	err := s.pool.QueryRow(ctx, `SELECT progress FROM jobs WHERE id = $1 AND project_id = $2`, id, project).Scan(&progress)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, 0, ErrNotFound
	}
	if err != nil {
		return nil, 0, err
	}
	rows, err := s.pool.Query(ctx, `SELECT id, attempt, at, line FROM job_logs
		WHERE job_id = $1 AND id > $2 ORDER BY id LIMIT $3`, id, after, limit)
	if err != nil {
		return nil, 0, err
	}
	lines, err := pgx.CollectRows(rows, pgx.RowToStructByPos[jobs.LogLine])
	return lines, progress, err
}
