package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/pipeline"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/tool"
)

// pipelineView is what clients see of a pipeline.
type pipelineView struct {
	*pipeline.Pipeline
	Params any `json:"params"` // of an object with the parameters
}

func viewPipeline(p *pipeline.Pipeline) pipelineView {
	return pipelineView{Pipeline: p, Params: tool.ParamsSchema(p.Params)}
}

// toolsOf returns the tools the project may use, by name.
func (s *Server) toolsOf(ctx context.Context, who access.Principal) (map[string]*tool.Tool, error) {
	found, err := s.Store.Tools(ctx, who.Project.Name, "")
	byName := map[string]*tool.Tool{}
	for _, t := range found {
		byName[t.Name] = t
	}
	return byName, err
}

func (s *Server) applyPipeline(w http.ResponseWriter, r *http.Request) {
	who := principal(r)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		problem(w, http.StatusBadRequest, "unreadable body", err.Error())
		return
	}
	p, err := pipeline.Parse(body)
	if err != nil {
		invalid(w, err)
		return
	}
	tools, err := s.toolsOf(r.Context(), who)
	if err != nil {
		s.unavailable(w, err)
		return
	}
	// With the fewest files and with the most: both must fit every step.
	if err := errors.Join(p.Check(tools, nil, p.Inputs.Min), p.Check(tools, nil, p.Inputs.Max)); err != nil {
		invalid(w, err)
		return
	}
	err = s.Store.ApplyPipeline(r.Context(), store.Actor(who.Key), who.Project.ID, p)
	switch {
	case errors.Is(err, store.ErrRevisionChanged):
		problem(w, http.StatusConflict, "revision already used", err.Error())
	case err != nil:
		s.unavailable(w, err)
	default:
		writeJSON(w, http.StatusCreated, viewPipeline(p))
	}
}

func (s *Server) listPipelines(w http.ResponseWriter, r *http.Request) {
	found, err := s.Store.Pipelines(r.Context(), principal(r).Project.ID, "")
	if err != nil {
		s.unavailable(w, err)
		return
	}
	views := make([]pipelineView, len(found))
	for i, p := range found {
		views[i] = viewPipeline(p)
	}
	writeJSON(w, http.StatusOK, map[string]any{"pipelines": views})
}

// findPipeline returns the newest revision of one of the project's pipelines.
func (s *Server) findPipeline(ctx context.Context, who access.Principal, name string) (*pipeline.Pipeline, error) {
	var found []*pipeline.Pipeline
	var err error
	if name != "" { // an empty name would find them all
		found, err = s.Store.Pipelines(ctx, who.Project.ID, name)
	}
	if err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, &refusal{title: "no such pipeline", detail: "GET /v1/pipelines lists them"}
	}
	return found[0], nil
}

func (s *Server) getPipeline(w http.ResponseWriter, r *http.Request) {
	p, err := s.findPipeline(r.Context(), principal(r), r.PathValue("name"))
	if err != nil {
		s.fail(w, err, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, viewPipeline(p))
}

type runRequest struct {
	Pipeline string          `json:"pipeline"`
	Params   json.RawMessage `json:"params"`
	Inputs   []string        `json:"inputs"`
}

// checkRun checks a run against the pipeline and today's tools, and returns the
// pipeline, its parameters with the defaults filled in, and the files.
func (s *Server) checkRun(ctx context.Context, who access.Principal,
	req runRequest) (*pipeline.Pipeline, json.RawMessage, []string, error) {
	p, err := s.findPipeline(ctx, who, req.Pipeline)
	if err != nil {
		return nil, nil, nil, err
	}
	if req.Inputs == nil {
		req.Inputs = []string{}
	}
	if n := len(req.Inputs); n < p.Inputs.Min || n > p.Inputs.Max {
		return nil, nil, nil, &refusal{title: "invalid run",
			detail: p.Name + " takes a different number of files; GET /v1/pipelines shows the range"}
	}
	tools, err := s.toolsOf(ctx, who)
	if err != nil {
		return nil, nil, nil, err
	}
	params, err := p.CheckParams(req.Params)
	if err == nil {
		err = p.Check(tools, params, len(req.Inputs))
	}
	spec := jobs.Spec{Inputs: req.Inputs}
	if err := errors.Join(err, spec.CheckOwner(uploadPrefix(who.Project.ID))); err != nil {
		return nil, nil, nil, &refusal{title: "invalid run", detail: err.Error()}
	}
	if err := s.checkInputs(ctx, req.Inputs, s.MaxInputBytes); err != nil {
		var bad *badInput
		if errors.As(err, &bad) {
			return nil, nil, nil, &refusal{title: "invalid input", detail: bad.msg}
		}
		return nil, nil, nil, err
	}
	return p, params, req.Inputs, nil
}

// submitRun checks a run and starts it.
func (s *Server) submitRun(ctx context.Context, who access.Principal, idemKey string, req runRequest) (store.Run, bool, error) {
	var none store.Run
	p, params, inputs, err := s.checkRun(ctx, who, req)
	if err != nil {
		return none, false, err
	}
	headers := map[string]string{}
	obs.Inject(ctx, headers)
	run, created, err := s.Store.CreateRun(ctx, who, idemKey, store.NewRun{Pipeline: p, Params: params, Inputs: inputs,
		MaxAttempts: s.MaxAttempts, Headers: headers})
	switch {
	case errors.Is(err, store.ErrIdempotencyMismatch):
		err = &refusal{title: "idempotency key reused", detail: "this key was used for a different request"}
	case errors.Is(err, store.ErrProjectLimit), errors.Is(err, store.ErrKeyLimit):
		obs.RateLimited.Inc()
		err = &refusal{code: http.StatusTooManyRequests, title: "daily limit reached", detail: err.Error()}
	}
	return run, created, err
}

func (s *Server) createRun(w http.ResponseWriter, r *http.Request) {
	var req runRequest
	if !decode(w, r, &req) {
		return
	}
	idemKey := r.Header.Get("Idempotency-Key")
	if len(idemKey) > 200 {
		problem(w, http.StatusBadRequest, "idempotency key too long", "at most 200 characters")
		return
	}
	who := principal(r)
	run, created, err := s.submitRun(r.Context(), who, idemKey, req)
	if err != nil {
		s.fail(w, err, http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Location", "/v1/runs/"+run.ID.String())
	code := http.StatusOK
	if created {
		code = http.StatusAccepted
	}
	s.writeRun(w, r, who, run.ID, code)
}

type stepView struct {
	ID         string     `json:"id"`
	Tool       string     `json:"tool,omitempty"`
	Needs      []string   `json:"needs,omitempty"`
	State      string     `json:"state"` // waiting until there is a job
	Job        *uuid.UUID `json:"job,omitempty"`
	Attempts   int        `json:"attempts,omitempty"`
	CachedFrom *uuid.UUID `json:"cached_from,omitempty"`
	ErrorKind  string     `json:"error_kind,omitempty"`
	Error      string     `json:"error,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	// Approval is set for a step a person decides, once it has been reached.
	Approval *store.Approval `json:"approval,omitempty"`
	// Each is set for a step that runs once for each element of a list, and
	// Parts has one entry for each, once the list is known.
	Each  string     `json:"each,omitempty"`
	Parts []partView `json:"parts,omitempty"`
}

type partView struct {
	Part       int        `json:"part"`
	State      string     `json:"state"`
	Job        *uuid.UUID `json:"job,omitempty"`
	Attempts   int        `json:"attempts,omitempty"`
	CachedFrom *uuid.UUID `json:"cached_from,omitempty"`
	ErrorKind  string     `json:"error_kind,omitempty"`
	Error      string     `json:"error,omitempty"`
}

// fanned fills in a step with each from the jobs of its parts. The step is
// running while one of them is, then queued, then failed, and has succeeded
// when every element of the list has.
func fanned(sv *stepView, step pipeline.Step, byStep map[string]jobs.Job) {
	source, _ := step.Source()
	from, ok := byStep[source]
	if !ok || from.State != jobs.Succeeded {
		return
	}
	list, err := step.Elements(from.Result)
	if err != nil {
		return // advance records this as the step's failure
	}
	count := map[string]int{}
	for n := range list {
		p := partView{Part: n, State: "waiting"}
		if j, ok := byStep[fmt.Sprintf("%s#%d", step.ID, n)]; ok {
			p = partView{n, string(j.State), &j.ID, j.Attempts, j.CachedFrom, j.ErrorKind, j.Error}
			if j.State == jobs.Dead {
				p.State = string(jobs.Failed)
			}
			if j.StartedAt != nil && (sv.StartedAt == nil || j.StartedAt.Before(*sv.StartedAt)) {
				sv.StartedAt = j.StartedAt
			}
			if j.FinishedAt != nil && (sv.FinishedAt == nil || j.FinishedAt.After(*sv.FinishedAt)) {
				sv.FinishedAt = j.FinishedAt
			}
			if p.State == string(jobs.Failed) && sv.Error == "" {
				sv.ErrorKind, sv.Error = j.ErrorKind, fmt.Sprintf("part %d: %s", n, j.Error)
			}
		}
		count[p.State]++
		sv.Parts = append(sv.Parts, p)
	}
	switch {
	case count["running"] > 0:
		sv.State = "running"
	case count["queued"] > 0:
		sv.State = "queued"
	case count["failed"] > 0:
		sv.State = "failed"
	case count["succeeded"] == len(list):
		sv.State = "succeeded"
	}
	if sv.State == "running" || sv.State == "queued" {
		sv.FinishedAt = nil
	}
}

type runView struct {
	store.Run
	Steps   []stepView   `json:"steps"`
	Outputs []outputView `json:"outputs,omitempty"`
}

// viewRun reads a run as clients see it: every step, started or not, and links
// to the files the pipeline names as its result.
func (s *Server) viewRun(ctx context.Context, who access.Principal, id uuid.UUID) (runView, error) {
	run, steps, err := s.Store.GetRun(ctx, who.Project.ID, id)
	if err != nil {
		return runView{}, err
	}
	byStep := map[string]jobs.Job{}
	for _, j := range steps {
		byStep[j.Step] = j
	}
	decisions, err := s.Store.RunApprovals(ctx, who.Project.ID, id)
	if err != nil {
		return runView{}, err
	}
	v := runView{Run: run}
	for _, step := range run.Manifest.Steps {
		sv := stepView{ID: step.ID, Tool: step.Tool, Needs: step.Needs(), State: "waiting"}
		if step.Each != "" {
			sv.Each = step.Each
			fanned(&sv, step, byStep)
		}
		if j, ok := byStep[step.ID]; ok { // of a fanned step: why it has no parts
			sv.State, sv.Job, sv.Attempts, sv.CachedFrom = string(j.State), &j.ID, j.Attempts, j.CachedFrom
			sv.ErrorKind, sv.Error, sv.StartedAt, sv.FinishedAt = j.ErrorKind, j.Error, j.StartedAt, j.FinishedAt
		}
		if step.Approve != nil {
			if i := slices.IndexFunc(decisions, func(a store.Approval) bool { return a.Step == step.ID }); i >= 0 {
				a := decisions[i]
				// As a job would say it, so that every client reads it alike.
				sv.Approval, sv.State = &a, map[string]string{"waiting": "waiting", "approved": "succeeded",
					"rejected": "failed", "expired": "failed"}[a.State]
				sv.StartedAt, sv.FinishedAt = &a.CreatedAt, a.DecidedAt
			}
		}
		v.Steps = append(v.Steps, sv)
	}
	for _, ref := range run.Manifest.Outputs {
		step, file, _ := strings.Cut(ref, "/")
		// The file of a fanned step is one of each part, named step#N/file.
		from := []string{step}
		if i := slices.IndexFunc(v.Steps, func(o stepView) bool { return o.ID == step }); v.Steps[i].Each != "" {
			from = from[:0]
			for _, p := range v.Steps[i].Parts {
				from = append(from, fmt.Sprintf("%s#%d", step, p.Part))
			}
		}
		for _, job := range from {
			made := byStep[job].Outputs
			i := slices.IndexFunc(made, func(o jobs.Output) bool { return o.Name == file })
			if i < 0 {
				continue
			}
			u, err := s.Blob.PresignGet(ctx, made[i].Key, s.ResultTTL)
			if err != nil {
				return v, err
			}
			v.Outputs = append(v.Outputs, outputView{job + "/" + file, made[i].Type, made[i].Bytes, u.String()})
		}
	}
	return v, nil
}

func (s *Server) writeRun(w http.ResponseWriter, r *http.Request, who access.Principal, id uuid.UUID, code int) {
	v, err := s.viewRun(r.Context(), who, id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such run", "")
	case err != nil:
		s.unavailable(w, err)
	default:
		if v.State == jobs.Running {
			w.Header().Set("Retry-After", "1")
		}
		writeJSON(w, code, v)
	}
}

// runID reads the id in the path; an unreadable one finds nothing.
func runID(r *http.Request) uuid.UUID {
	id, _ := uuid.Parse(r.PathValue("id"))
	return id
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	s.writeRun(w, r, principal(r), runID(r), http.StatusOK)
}

func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) {
	runs, err := s.Store.Runs(r.Context(), principal(r).Project.ID, page(r))
	if err != nil {
		s.unavailable(w, err)
		return
	}
	if runs == nil {
		runs = []store.Run{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (s *Server) retryRun(w http.ResponseWriter, r *http.Request) {
	who := principal(r)
	err := s.Store.RetryRun(r.Context(), who, runID(r))
	switch {
	case errors.Is(err, store.ErrProjectLimit), errors.Is(err, store.ErrKeyLimit):
		s.fail(w, &refusal{title: "daily limit reached", detail: err.Error()}, http.StatusTooManyRequests)
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such run", "")
	case errors.Is(err, store.ErrNotFailed):
		problem(w, http.StatusConflict, "nothing to retry", err.Error())
	case err != nil:
		s.unavailable(w, err)
	default:
		s.writeRun(w, r, who, runID(r), http.StatusAccepted)
	}
}

func (s *Server) cancelRun(w http.ResponseWriter, r *http.Request) {
	who := principal(r)
	err := s.Store.CancelRun(r.Context(), who, runID(r))
	switch {
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such run", "")
	case errors.Is(err, store.ErrNotRunning):
		problem(w, http.StatusConflict, "nothing to cancel", err.Error())
	case err != nil:
		s.unavailable(w, err)
	default:
		s.writeRun(w, r, who, runID(r), http.StatusOK)
	}
}

func (s *Server) listApprovals(w http.ResponseWriter, r *http.Request) {
	waiting, err := s.Store.WaitingApprovals(r.Context(), principal(r).Project.ID)
	if err != nil {
		s.unavailable(w, err)
		return
	}
	if waiting == nil {
		waiting = []store.Approval{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"approvals": waiting})
}

// decide records a person's yes or no to a step of a run.
func (s *Server) decide(approve bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Comment string `json:"comment"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			problem(w, http.StatusBadRequest, "the body is not JSON", err.Error())
			return
		}
		if len(body.Comment) > 1000 {
			problem(w, http.StatusBadRequest, "a comment is at most 1000 bytes", "")
			return
		}
		id, err := uuid.Parse(r.PathValue("id"))
		if err != nil {
			problem(w, http.StatusNotFound, "no such run", "")
			return
		}
		who := principal(r)
		err = s.Store.Decide(r.Context(), who, id, r.PathValue("step"), approve, body.Comment)
		switch {
		case errors.Is(err, store.ErrNotFound):
			problem(w, http.StatusNotFound, "no step of such a run waits for approval", "")
		case errors.Is(err, store.ErrDecided):
			problem(w, http.StatusConflict, err.Error(), "")
		case err != nil:
			s.unavailable(w, err)
		default:
			s.writeRun(w, r, who, id, http.StatusOK)
		}
	}
}

// RunApprovals fails the approval steps that nobody decided in time.
func (s *Server) RunApprovals(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if _, err := s.Store.ExpireApprovals(ctx); err != nil && ctx.Err() == nil {
			s.Log.Warn("expire approvals", "err", err)
		}
	}
}
