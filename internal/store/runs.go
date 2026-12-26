package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/pipeline"
	"github.com/tranlynhathao/millrace/internal/tool"
)

// ApplyPipeline makes a revision of a project's pipeline known. Doing it again
// changes nothing.
func (s *Store) ApplyPipeline(ctx context.Context, actor string, project uuid.UUID, p *pipeline.Pipeline) error {
	manifest, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var same, added bool
		err := tx.QueryRow(ctx, `
			INSERT INTO pipelines (project_id, name, revision, manifest) VALUES ($1, $2, $3, $4)
			ON CONFLICT (project_id, name, revision) DO UPDATE SET created_at = pipelines.created_at
			RETURNING manifest = $4, xmax = 0`, project, p.Name, p.Revision, manifest).Scan(&same, &added)
		if err != nil {
			return err
		}
		if !same {
			return fmt.Errorf("%s revision %d: %w", p.Name, p.Revision, ErrRevisionChanged)
		}
		if !added {
			return nil
		}
		return audit(ctx, tx, project, actor, "pipeline.apply", p.Name, map[string]any{"revision": p.Revision})
	})
}

// Pipelines returns the newest revision of every pipeline of the project, or
// of the one named.
func (s *Store) Pipelines(ctx context.Context, project uuid.UUID, name string) ([]*pipeline.Pipeline, error) {
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT ON (name) manifest FROM pipelines
		WHERE project_id = $1 AND $2 IN ('', name) ORDER BY name, revision DESC`, project, name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*pipeline.Pipeline, error) {
		var manifest []byte
		if err := row.Scan(&manifest); err != nil {
			return nil, err
		}
		return pipeline.Parse(manifest)
	})
}

// Run is a pipeline being run.
type Run struct {
	ID         uuid.UUID       `json:"id"`
	Pipeline   string          `json:"pipeline"`
	Revision   int             `json:"revision"`
	Params     json.RawMessage `json:"params"`
	Inputs     []string        `json:"inputs"`
	State      jobs.State      `json:"state"` // running, succeeded or failed
	CreatedAt  time.Time       `json:"created_at"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
	// CancelledAt is set for a run that was stopped by someone; it failed.
	CancelledAt *time.Time `json:"cancelled_at,omitempty"`

	// Manifest is the pipeline as it was when the run began.
	Manifest *pipeline.Pipeline `json:"-"`
}

const runColumns = "id, pipeline, revision, params, inputs, state, created_at, finished_at, cancelled_at, manifest"

func scanRun(row pgx.Row) (r Run, err error) {
	var state string
	var params, manifest []byte
	err = row.Scan(&r.ID, &r.Pipeline, &r.Revision, &params, &r.Inputs, &state, &r.CreatedAt, &r.FinishedAt, &r.CancelledAt, &manifest)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, ErrNotFound
	}
	if err != nil {
		return r, err
	}
	r.Params, r.State = params, jobs.State(state)
	r.Manifest, err = pipeline.Parse(manifest)
	return r, err
}

// NewRun is what a client asks to have run. The caller has checked it against
// the pipeline and the tools.
type NewRun struct {
	Pipeline    *pipeline.Pipeline
	Params      json.RawMessage
	Inputs      []string
	MaxAttempts int // of a step that names none
	Headers     map[string]string
}

// CreateRun stores a run and the jobs of the steps that can start, in one
// transaction. An idempotency key works as it does for a job.
func (s *Store) CreateRun(ctx context.Context, who access.Principal, idemKey string, n NewRun) (run Run, created bool, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		run, created, err = insertRun(ctx, tx, who, Actor(who.Key), idemKey, n)
		return err
	})
	return run, created, err
}

// insertRun is CreateRun within a transaction.
func insertRun(ctx context.Context, tx pgx.Tx, who access.Principal, actor, idemKey string, n NewRun) (run Run, created bool, err error) {
	manifest, err := json.Marshal(n.Pipeline)
	if err != nil {
		return run, false, err
	}
	// Hashed by what was asked for, not by the revision that happens to be newest.
	request, err := json.Marshal([]any{n.Pipeline.Name, n.Params, n.Inputs})
	if err != nil {
		return run, false, err
	}
	hash := sha256.Sum256(request)
	headers, _ := json.Marshal(n.Headers)
	var key *string
	if idemKey != "" {
		key = &idemKey
	}
	id := uuid.New()
	tag, err := tx.Exec(ctx, `INSERT INTO runs
		(id, project_id, owner, idempotency_key, request_hash, pipeline, revision, manifest, params, inputs, headers, max_attempts)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) ON CONFLICT (owner, idempotency_key) DO NOTHING`,
		id, who.Project.ID, who.Key.ID, key, hash[:], n.Pipeline.Name, n.Pipeline.Revision, manifest, n.Params,
		n.Inputs, headers, n.MaxAttempts)
	if err != nil {
		return run, false, err
	}
	if tag.RowsAffected() == 0 {
		var before []byte
		if err := tx.QueryRow(ctx, "SELECT id, request_hash FROM runs WHERE owner = $1 AND idempotency_key = $2",
			who.Key.ID, idemKey).Scan(&id, &before); err != nil {
			return run, false, err
		}
		if string(before) != string(hash[:]) {
			return run, false, ErrIdempotencyMismatch
		}
	} else {
		created = true
		if err := advance(ctx, tx, id); err != nil {
			return run, false, err
		}
		// A run counts all its steps against the day's jobs when it starts.
		if err := withinDay(ctx, tx, who); err != nil {
			return run, false, err
		}
		if err := audit(ctx, tx, who.Project.ID, actor, "run.submit", id.String(),
			map[string]any{"pipeline": n.Pipeline.Name, "revision": n.Pipeline.Revision}); err != nil {
			return run, false, err
		}
	}
	run, err = scanRun(tx.QueryRow(ctx, "SELECT "+runColumns+" FROM runs WHERE id = $1", id))
	return run, created && err == nil, err
}

// GetRun returns one of the project's runs with the jobs of the steps that
// have started.
func (s *Store) GetRun(ctx context.Context, project, id uuid.UUID) (Run, []jobs.Job, error) {
	run, err := scanRun(s.pool.QueryRow(ctx, "SELECT "+runColumns+" FROM runs WHERE id = $1 AND project_id = $2", id, project))
	if err != nil {
		return run, nil, err
	}
	rows, err := s.pool.Query(ctx, "SELECT "+jobColumns+" FROM jobs WHERE run_id = $1 AND NOT superseded", id)
	if err != nil {
		return run, nil, err
	}
	steps, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (jobs.Job, error) { return scanJob(row) })
	return run, steps, err
}

// Runs returns a project's runs, newest first.
func (s *Store) Runs(ctx context.Context, project uuid.UUID, limit int) ([]Run, error) {
	rows, err := s.pool.Query(ctx, "SELECT "+runColumns+" FROM runs WHERE project_id = $1 ORDER BY created_at DESC, id LIMIT $2",
		project, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Run, error) { return scanRun(row) })
}

// ErrNotRunning means there is nothing to stop.
var ErrNotRunning = errors.New("only a running run can be cancelled")

// CancelRun stops a run: every job of it that is queued or running ends as
// failed, a step that waits for a person is refused, and nothing more starts.
// The epoch of a running job moves on, so its worker's next heartbeat fails and
// it stops the program; whatever it then reports is refused.
func (s *Store) CancelRun(ctx context.Context, who access.Principal, id uuid.UUID) error {
	var err error
	// A job that ends meanwhile takes the same rows: should that deadlock, the
	// database ends one of the two and this is done again.
	for range 3 {
		err = s.cancelRun(ctx, who, id)
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "40P01" {
			break
		}
	}
	return err
}

func (s *Store) cancelRun(ctx context.Context, who access.Principal, id uuid.UUID) error {
	project, actor := who.Project.ID, Actor(who.Key)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// The jobs first and then the run, as when a job ends.
		if _, err := tx.Exec(ctx, `SELECT 1 FROM jobs WHERE run_id = $1 AND project_id = $2
			AND state IN ('queued', 'running') ORDER BY id FOR UPDATE`, id, project); err != nil {
			return err
		}
		var state, pipelineName string
		err := tx.QueryRow(ctx, "SELECT state, pipeline FROM runs WHERE id = $1 AND project_id = $2 FOR UPDATE",
			id, project).Scan(&state, &pipelineName)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if state != "running" {
			return ErrNotRunning
		}
		if _, err := tx.Exec(ctx, `UPDATE jobs SET state = 'failed', epoch = epoch + 1, lease_until = NULL,
			error_kind = 'cancelled', error = 'the run was cancelled', finished_at = now()
			WHERE run_id = $1 AND state IN ('queued', 'running') AND NOT superseded`, id); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE approvals SET state = 'rejected', decided_by = $2, decided_at = now(),
			comment = 'the run was cancelled' WHERE run_id = $1 AND state = 'waiting'`, id, actor); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE runs SET state = 'failed', finished_at = now(), cancelled_at = now() WHERE id = $1",
			id); err != nil {
			return err
		}
		if err := audit(ctx, tx, project, actor, "run.cancel", id.String(), nil); err != nil {
			return err
		}
		return emit(ctx, tx, project, "run.failed",
			map[string]any{"run": id, "pipeline": pipelineName, "state": "failed", "cancelled": true})
	})
}

// ErrNotFailed means there is nothing to retry.
var ErrNotFailed = errors.New("only a failed run can be retried")

// RetryRun starts the failed steps of a run again. Steps that succeeded are
// not run again, and what waits for the failed ones follows. The jobs it makes
// count against the day's limits like any other.
func (s *Store) RetryRun(ctx context.Context, who access.Principal, id uuid.UUID) error {
	project, actor := who.Project.ID, Actor(who.Key)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var state string
		var owner access.Key // the run's, whose jobs these are
		err := tx.QueryRow(ctx, `SELECT r.state, k.id, k.jobs_per_day FROM runs r JOIN api_keys k ON k.id = r.owner
			WHERE r.id = $1 AND r.project_id = $2 FOR UPDATE OF r`, id, project).Scan(&state, &owner.ID, &owner.Limits.JobsPerDay)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if state != "failed" {
			return ErrNotFailed
		}
		if _, err := tx.Exec(ctx, "UPDATE jobs SET superseded = true WHERE run_id = $1 AND state IN ('failed', 'dead')", id); err != nil {
			return err
		}
		// A step that was refused, or left too long, is asked about again.
		if _, err := tx.Exec(ctx, "DELETE FROM approvals WHERE run_id = $1 AND state IN ('rejected', 'expired')", id); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE runs SET state = 'running', finished_at = NULL, cancelled_at = NULL WHERE id = $1", id); err != nil {
			return err
		}
		if err := audit(ctx, tx, project, actor, "run.retry", id.String(), nil); err != nil {
			return err
		}
		if err := advance(ctx, tx, id); err != nil {
			return err
		}
		return withinDay(ctx, tx, access.Principal{Project: who.Project, Key: owner})
	})
}

// advance creates the jobs of every step that can start now, and ends the run
// when nothing is left. It runs in the transaction that changed a step, so a
// process that dies cannot leave a finished step without its followers. A step
// with each has a job for every element of its list, and is done when all of
// them have succeeded.
func advance(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	r := running{id: id}
	var state string
	var manifest []byte
	// The lock makes steps that end together take their turn: the second sees
	// what the first did.
	err := tx.QueryRow(ctx, `SELECT project_id, owner, state, manifest, params, inputs, headers, max_attempts, pipeline
		FROM runs WHERE id = $1 FOR UPDATE`, id).
		Scan(&r.project, &r.owner, &state, &manifest, &r.params, &r.inputs, &r.headers, &r.maxAttempts, &r.pipeline)
	if err != nil || state != "running" {
		return err
	}
	if err := tx.QueryRow(ctx, "SELECT name FROM projects WHERE id = $1", r.project).Scan(&r.projectName); err != nil {
		return err
	}
	if r.p, err = pipeline.Parse(manifest); err != nil {
		return err
	}
	if err := r.load(ctx, tx); err != nil {
		return err
	}
	lists, broken := r.settle()

	for _, s := range r.p.Ready(r.done) {
		switch {
		case r.started[s.ID]:
		case s.Approve != nil:
			err = r.ask(ctx, tx, s)
		case s.Each == "":
			err = r.create(ctx, tx, s, s.ID, nil, nil)
		case broken[s.ID] != nil:
			err = r.create(ctx, tx, s, s.ID, nil, broken[s.ID])
		default:
			err = r.fan(ctx, tx, s, lists[s.ID])
		}
		if err != nil {
			return err
		}
	}

	end := ""
	switch {
	case len(r.done) == len(r.p.Steps):
		end = "succeeded"
	case r.active == 0 && r.failed > 0: // the branches that could go on have
		end = "failed"
	}
	if end == "" {
		return nil
	}
	if _, err = tx.Exec(ctx, "UPDATE runs SET state = $2, finished_at = now() WHERE id = $1", id, end); err != nil {
		return err
	}
	return emit(ctx, tx, r.project, "run."+end, map[string]any{"run": id, "pipeline": r.pipeline, "state": end})
}

// running is a run as advance finds it and leaves it.
type running struct {
	id, project, owner    uuid.UUID
	projectName, pipeline string
	p                     *pipeline.Pipeline
	params, headers       []byte
	inputs                []string
	maxAttempts           int

	// started is by the job's step: a step's id, or id#N for a part of one.
	started, done  map[string]bool
	made           map[string][]jobs.Output // of jobs that succeeded
	results        map[string][]byte
	succeeded      map[string]int // the parts of each fanned step that have
	active, failed int
}

// part is the job's step of the nth part of a step.
func part(step string, n int) string { return step + "#" + strconv.Itoa(n) }

// load reads what has happened to the run's steps.
func (r *running) load(ctx context.Context, tx pgx.Tx) error {
	r.started, r.done, r.succeeded = map[string]bool{}, map[string]bool{}, map[string]int{}
	r.made, r.results = map[string][]jobs.Output{}, map[string][]byte{}
	rows, err := tx.Query(ctx, `SELECT step, state::text, coalesce(outputs, '[]'), coalesce(result, 'null')
		FROM jobs WHERE run_id = $1 AND NOT superseded`, r.id)
	if err != nil {
		return err
	}
	var step, was string
	var outputs, result []byte
	if _, err := pgx.ForEachRow(rows, []any{&step, &was, &outputs, &result}, func() error {
		r.started[step] = true
		switch jobs.State(was) {
		case jobs.Succeeded:
			var made []jobs.Output
			if err := json.Unmarshal(outputs, &made); err != nil {
				return err
			}
			r.made[step], r.results[step] = made, slices.Clone(result)
			if of, _, is := strings.Cut(step, "#"); is {
				r.succeeded[of]++
			} else {
				r.done[step] = true
			}
		case jobs.Queued, jobs.Running:
			r.active++
		default:
			r.failed++
		}
		return nil
	}); err != nil {
		return err
	}

	rows, err = tx.Query(ctx, "SELECT step, state FROM approvals WHERE run_id = $1", r.id)
	if err != nil {
		return err
	}
	_, err = pgx.ForEachRow(rows, []any{&step, &was}, func() error {
		r.started[step] = true
		switch was {
		case "approved":
			r.done[step] = true
		case "waiting":
			r.active++
		default:
			r.failed++
		}
		return nil
	})
	return err
}

// settle reads the lists of the fanned steps whose source is done, and marks
// those done whose parts all are. One can follow another, so it goes over them
// until nothing changes.
func (r *running) settle() (lists map[string][]any, broken map[string]error) {
	lists, broken = map[string][]any{}, map[string]error{}
	for again := true; again; {
		again = false
		for _, s := range r.p.Steps {
			source, _ := s.Source()
			if s.Each == "" || r.done[s.ID] || r.started[s.ID] || !r.done[source] {
				continue
			}
			list, err := s.Elements(r.results[source])
			if err != nil {
				broken[s.ID] = err
				continue
			}
			lists[s.ID] = list
			if r.succeeded[s.ID] < len(list) || slices.ContainsFunc(s.Needs(), func(n string) bool { return !r.done[n] }) {
				continue
			}
			r.done[s.ID], again = true, true
		}
	}
	return lists, broken
}

// files are the objects that a step's file is: one, or one for each part.
func (r *running) files(step, file string) (keys []string, ok bool) {
	add := func(job string) bool {
		i := slices.IndexFunc(r.made[job], func(o jobs.Output) bool { return o.Name == file })
		if i >= 0 {
			keys = append(keys, r.made[job][i].Key)
		}
		return i >= 0
	}
	i := slices.IndexFunc(r.p.Steps, func(s pipeline.Step) bool { return s.ID == step })
	if r.p.Steps[i].Each == "" {
		return keys, add(step)
	}
	for n := range r.succeeded[step] {
		if !add(part(step, n)) {
			return nil, false
		}
	}
	return keys, r.done[step]
}

// ask makes a step wait for a person.
func (r *running) ask(ctx context.Context, tx pgx.Tx, s pipeline.Step) error {
	var deadline time.Time
	a := s.Approve
	if err := tx.QueryRow(ctx, `INSERT INTO approvals (run_id, step, message, deadline)
		VALUES ($1, $2, $3, now() + $4 * interval '1 millisecond') RETURNING deadline`,
		r.id, s.ID, a.Message, a.Wait().Milliseconds()).Scan(&deadline); err != nil {
		return err
	}
	r.active++
	return emit(ctx, tx, r.project, "approval.waiting", map[string]any{"run": r.id, "pipeline": r.pipeline,
		"step": s.ID, "message": a.Message, "deadline": deadline})
}

// fan creates the jobs of the parts of a step that have none. They count
// against the day's limits like any job: over them, the step fails.
func (r *running) fan(ctx context.Context, tx pgx.Tx, s pipeline.Step, list []any) error {
	var missing []int
	for n := range list {
		if !r.started[part(s.ID, n)] {
			missing = append(missing, n)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	who := access.Principal{Project: access.Project{ID: r.project}, Key: access.Key{ID: r.owner}}
	if err := tx.QueryRow(ctx, "SELECT jobs_per_day FROM api_keys WHERE id = $1", r.owner).Scan(&who.Key.Limits.JobsPerDay); err != nil {
		return err
	}
	active, failed := r.active, r.failed
	parts, err := tx.Begin(ctx) // a savepoint, to take the parts back
	if err != nil {
		return err
	}
	for _, n := range missing {
		if err := r.create(ctx, parts, s, part(s.ID, n), list[n], nil); err != nil {
			return err
		}
	}
	over := withinDay(ctx, parts, who)
	if !errors.Is(over, ErrProjectLimit) && !errors.Is(over, ErrKeyLimit) {
		return errors.Join(over, parts.Commit(ctx))
	}
	if err := parts.Rollback(ctx); err != nil {
		return err
	}
	r.active, r.failed = active, failed
	return r.create(ctx, tx, s, s.ID, nil, fmt.Errorf("%d parts: %w", len(missing), over))
}

// create makes the job of a step or of one part of it. A job that cannot be
// what the pipeline says, because the tools changed since the run began or a
// list is not one, is created failed.
func (r *running) create(ctx context.Context, tx pgx.Tx, s pipeline.Step, step string, element any, broken error) error {
	var files []string
	var values json.RawMessage
	if broken == nil {
		files, broken = r.p.Files(s, r.inputs, r.files)
	}
	if broken == nil {
		values, broken = s.Values(r.params, element)
	}
	if broken == nil {
		var t *tool.Tool
		if t, broken = toolFor(ctx, tx, r.projectName, s.Tool); broken == nil {
			values, broken = t.CheckParams(values)
			if broken == nil {
				broken = t.CheckInputs(len(files))
			}
		}
	}
	attempts := r.maxAttempts
	if s.Attempts > 0 {
		attempts = s.Attempts
	}
	state, kind, message := jobs.Queued, "", ""
	if broken != nil {
		state, kind, message = jobs.Failed, "invalid_step", broken.Error()
		if errors.Is(broken, ErrProjectLimit) || errors.Is(broken, ErrKeyLimit) {
			kind = "limit_reached"
		}
		values, files = json.RawMessage("{}"), []string{}
		r.failed++
	} else {
		r.active++
	}
	if len(values) == 0 {
		values = json.RawMessage("{}")
	}
	var fan *string
	parallel := 0
	if step != s.ID {
		fan, parallel = &s.ID, s.Parallel
	}
	job := uuid.New()
	spec := jobs.Spec{Tool: s.Tool, Params: values, Inputs: files}
	// now() is when this transaction began, which may be before the steps this
	// job waited for ended: they ended in other transactions, while this one
	// waited for the run. The clock is read here, after that.
	if _, err := tx.Exec(ctx, `INSERT INTO jobs (id, owner, project_id, request_hash, tool, params, inputs,
			max_attempts, run_id, step, timeout_ms, use_cache, state, error_kind, error, finished_at, headers,
			fan, parallel, fanned_run, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::job_state, nullif($14, ''), nullif($15, ''),
			CASE WHEN $13 = 'failed' THEN clock_timestamp() END, $16, $17, $18, $19, clock_timestamp())`,
		job, r.owner, r.project, spec.Hash(), s.Tool, values, files, attempts, r.id, step, s.Limit().Milliseconds(),
		s.Cached(), string(state), kind, message, r.headers, fan, parallel, r.p.Fans()); err != nil {
		return err
	}
	if broken != nil {
		return nil
	}
	payload, _ := json.Marshal(jobs.Message{JobID: job})
	if _, err := tx.Exec(ctx, "INSERT INTO outbox (job_id, subject, payload, headers) VALUES ($1, $2, $3, $4)",
		job, jobs.Subject(s.Tool), payload, r.headers); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, "SELECT pg_notify('outbox', '')")
	return err
}

// toolFor returns the newest revision of a tool the project may use.
func toolFor(ctx context.Context, q querier, project, name string) (*tool.Tool, error) {
	var manifest []byte
	err := q.QueryRow(ctx, "SELECT manifest FROM tools WHERE name = $1 ORDER BY revision DESC LIMIT 1", name).Scan(&manifest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("there is no tool %q", name)
	}
	if err != nil {
		return nil, err
	}
	t, err := tool.Parse(manifest)
	if err != nil {
		return nil, err
	}
	if len(t.Projects) > 0 && !strings.Contains(" "+strings.Join(t.Projects, " ")+" ", " "+project+" ") {
		return nil, fmt.Errorf("there is no tool %q", name)
	}
	return t, nil
}

// CacheHit is an earlier job that did the same work.
type CacheHit struct {
	Job     uuid.UUID
	Result  json.RawMessage
	Outputs []jobs.Output
}

// Cached returns the newest job of the project that succeeded with this cache
// key, or ErrNotFound.
func (s *Store) Cached(ctx context.Context, project uuid.UUID, key []byte) (CacheHit, error) {
	var hit CacheHit
	var result, outputs []byte
	err := s.pool.QueryRow(ctx, `SELECT id, result, coalesce(outputs, '[]') FROM jobs
		WHERE project_id = $1 AND cache_key = $2 AND state = 'succeeded' AND cached_from IS NULL
		ORDER BY finished_at DESC LIMIT 1`, project, key).Scan(&hit.Job, &result, &outputs)
	if errors.Is(err, pgx.ErrNoRows) {
		return hit, ErrNotFound
	}
	if err != nil {
		return hit, err
	}
	hit.Result = result
	return hit, json.Unmarshal(outputs, &hit.Outputs)
}
