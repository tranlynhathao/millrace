// Package api is the HTTP API clients use: see what tools there are, upload
// files, submit a job, follow it, fetch what it made.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/console"
	"github.com/tranlynhathao/millrace/internal/hooks"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/tool"
)

// Blobs is what the API needs of the object store: links that clients move the
// bytes through, and the size of what they uploaded.
type Blobs interface {
	PresignPut(ctx context.Context, key string, ttl time.Duration) (*url.URL, error)
	PresignGet(ctx context.Context, key string, ttl time.Duration) (*url.URL, error)
	Size(ctx context.Context, key string) (int64, error)
	// Put stores a file that came through the API, and Read returns one of at
	// most the given size.
	Put(ctx context.Context, key string, content []byte) error
	Read(ctx context.Context, key string, most int64) ([]byte, error)
	Ready(ctx context.Context) error
	Delete(ctx context.Context, key string) error
}

// Server serves the API.
type Server struct {
	Store *store.Store
	Blob  Blobs
	Queue interface{ Ready() error }
	Log   *slog.Logger

	MaxAttempts   int
	MaxInputBytes int64
	UploadTTL     time.Duration
	ResultTTL     time.Duration
	// WorkspaceTTL is how long a workspace no job uses is kept.
	WorkspaceTTL time.Duration
	// RatePerSecond and Burst limit each API key that sets no rate of its own,
	// per replica.
	RatePerSecond float64
	Burst         int
	// OperatorKey manages projects; empty turns that off.
	OperatorKey string
	// Hooks says which addresses a webhook may have.
	Hooks hooks.Guard
	// MaxWaiting bounds the MCP calls of a project waiting at once; 0 is 32.
	MaxWaiting int

	limiters sync.Map // key or project id -> *rate.Limiter
	waiting  sync.Map // project id -> *atomic.Int32

	stopOnce, chanOnce sync.Once
	stop               chan struct{}
}

func (s *Server) stopping() chan struct{} {
	s.chanOnce.Do(func() { s.stop = make(chan struct{}) })
	return s.stop
}

// Stop ends the waiting of calls that wait for their job, so that the server
// can shut down.
func (s *Server) Stop() { s.stopOnce.Do(func() { close(s.stopping()) }) }

// Handler returns the routes with their middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /readyz", s.ready)
	mux.Handle("/mcp", s.mcpHandler())
	mux.Handle("GET /console/", http.StripPrefix("/console", console.Handler()))
	mux.Handle("GET /{$}", http.RedirectHandler("/console/", http.StatusFound))
	mux.Handle("GET /v1/me", s.authed("", s.me))
	mux.Handle("GET /v1/tools", s.authed("", s.listTools))
	mux.Handle("GET /v1/tools/{name}", s.authed("", s.getTool))
	mux.Handle("POST /v1/uploads", s.authed(access.Submit, s.createUploads))
	mux.Handle("POST /v1/jobs", s.authed(access.Submit, s.createJob))
	mux.Handle("GET /v1/jobs", s.authed(access.Read, s.listJobs))
	mux.Handle("GET /v1/jobs/{id}", s.authed(access.Read, s.getJob))
	mux.Handle("GET /v1/jobs/{id}/log", s.authed(access.Read, s.getJobLog))
	mux.Handle("GET /v1/workspaces", s.authed(access.Read, s.listWorkspaces))
	mux.Handle("GET /v1/workspaces/{name}", s.authed(access.Read, s.getWorkspace))
	mux.Handle("DELETE /v1/workspaces/{name}", s.authed(access.Submit, s.deleteWorkspace))
	mux.Handle("GET /v1/pipelines", s.authed("", s.listPipelines))
	mux.Handle("GET /v1/pipelines/{name}", s.authed("", s.getPipeline))
	mux.Handle("POST /v1/pipelines", s.authed(access.Admin, s.applyPipeline))
	mux.Handle("GET /v1/runs", s.authed(access.Read, s.listRuns))
	mux.Handle("GET /v1/runs/{id}", s.authed(access.Read, s.getRun))
	mux.Handle("POST /v1/runs", s.authed(access.Submit, s.createRun))
	mux.Handle("POST /v1/runs/{id}/retry", s.authed(access.Submit, s.retryRun))
	mux.Handle("POST /v1/runs/{id}/cancel", s.authed(access.Submit, s.cancelRun))
	mux.Handle("GET /v1/approvals", s.authed(access.Read, s.listApprovals))
	mux.Handle("POST /v1/runs/{id}/steps/{step}/approve", s.authed(access.Approve, s.decide(true)))
	mux.Handle("POST /v1/runs/{id}/steps/{step}/reject", s.authed(access.Approve, s.decide(false)))
	mux.Handle("GET /v1/schedules", s.authed(access.Read, s.listSchedules))
	mux.Handle("POST /v1/schedules", s.authed(access.Submit, s.createSchedule))
	mux.Handle("GET /v1/schedules/{id}", s.authed(access.Read, s.getSchedule))
	mux.Handle("POST /v1/schedules/{id}/pause", s.authed(access.Submit, s.pauseSchedule))
	mux.Handle("POST /v1/schedules/{id}/resume", s.authed(access.Submit, s.resumeSchedule))
	mux.Handle("DELETE /v1/schedules/{id}", s.authed(access.Submit, s.deleteSchedule))
	mux.Handle("GET /v1/webhooks", s.authed(access.Admin, s.listWebhooks))
	mux.Handle("POST /v1/webhooks", s.authed(access.Admin, s.createWebhook))
	mux.Handle("DELETE /v1/webhooks/{id}", s.authed(access.Admin, s.deleteWebhook))
	mux.Handle("GET /v1/webhooks/{id}/deliveries", s.authed(access.Admin, s.listDeliveries))
	mux.Handle("GET /v1/keys", s.authed(access.Admin, s.listKeys))
	mux.Handle("POST /v1/keys", s.authed(access.Admin, s.createKey))
	mux.Handle("DELETE /v1/keys/{id}", s.authed(access.Admin, s.revokeKey))
	mux.Handle("GET /v1/audit", s.authed(access.Admin, s.auditLog))
	mux.Handle("GET /v1/projects", s.operator(s.listProjects))
	mux.Handle("POST /v1/projects", s.operator(s.createProject))
	mux.Handle("PUT /v1/projects/{project}/limits", s.operator(s.setLimits))
	mux.Handle("POST /v1/projects/{project}/keys", s.operator(s.createProjectKey))
	return s.observe(mux)
}

// maxBody bounds a request: files do not pass through the API.
const maxBody = 64 << 10

// observe records metrics and an access log line for every request.
func (s *Server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &recorder{ResponseWriter: w, code: http.StatusOK}
		if r.URL.Path != "/mcp" { // which bounds its own, larger, requests
			r.Body = http.MaxBytesReader(rec, r.Body, maxBody)
		}
		requestID := r.Header.Get("X-Request-Id")
		if requestID == "" {
			requestID = uuid.NewString()
		}
		rec.Header().Set("X-Request-Id", requestID)
		probe := r.URL.Path == "/healthz" || r.URL.Path == "/readyz"
		if !probe {
			caller := obs.Extract(r.Context(), map[string]string{
				"traceparent": r.Header.Get("traceparent"), "tracestate": r.Header.Get("tracestate")})
			ctx, _ := obs.Tracer.Start(caller, r.Method, trace.WithSpanKind(trace.SpanKindServer))
			r = r.WithContext(ctx)
		}
		defer func() {
			if p := recover(); p != nil {
				s.Log.Error("panic", "panic", p, "request_id", requestID)
				problem(rec, http.StatusInternalServerError, "internal error", "")
			}
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}
			elapsed := time.Since(start)
			if !probe {
				span := trace.SpanFromContext(r.Context())
				span.SetName(route) // known only now that the request was routed
				span.SetAttributes(attribute.Int("http.response.status_code", rec.code))
				if rec.code >= 500 {
					span.SetStatus(codes.Error, http.StatusText(rec.code))
				}
				span.End()
			}
			obs.HTTPRequests.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
			obs.HTTPDuration.WithLabelValues(route).Observe(elapsed.Seconds())
			if !probe {
				s.Log.Info("request", "route", route, "code", rec.code, "ms", elapsed.Milliseconds(), "request_id", requestID)
			}
		}()
		next.ServeHTTP(rec, r)
	})
}

type recorder struct {
	http.ResponseWriter
	code int
}

// Unwrap lets a response be flushed through the recorder.
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (r *recorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

func uploadPrefix(project uuid.UUID) string { return "uploads/" + project.String() + "/" }

// toolView is what clients see of a tool: how to use it, not how it is run.
type toolView struct {
	Name        string             `json:"name"`
	Revision    int                `json:"revision"`
	Description string             `json:"description"`
	Inputs      tool.Inputs        `json:"inputs"`
	Params      *jsonschema.Schema `json:"params"`
	Outputs     []tool.Output      `json:"outputs"`
	GPU         *tool.GPU          `json:"gpu,omitempty"`
	Workspace   bool               `json:"workspace,omitempty"` // a job may name one
}

func viewTool(t *tool.Tool) toolView {
	return toolView{Name: t.Name, Revision: t.Revision, Description: t.Description, Inputs: t.Inputs,
		Params: t.Schema(), Outputs: t.Outputs, GPU: t.GPU, Workspace: t.Workspace}
}

func (s *Server) listTools(w http.ResponseWriter, r *http.Request) {
	tools, err := s.Store.Tools(r.Context(), principal(r).Project.Name, "")
	if err != nil {
		s.unavailable(w, err)
		return
	}
	views := make([]toolView, len(tools))
	for i, t := range tools {
		views[i] = viewTool(t)
	}
	writeJSON(w, http.StatusOK, map[string]any{"tools": views})
}

func (s *Server) getTool(w http.ResponseWriter, r *http.Request) {
	if t := s.tool(w, r, r.PathValue("name"), http.StatusNotFound); t != nil {
		writeJSON(w, http.StatusOK, viewTool(t))
	}
}

// tool finds a tool the project may use, or answers the request with code and
// returns nil.
func (s *Server) tool(w http.ResponseWriter, r *http.Request, name string, code int) *tool.Tool {
	t, err := s.findTool(r.Context(), principal(r), name)
	if err != nil {
		s.fail(w, err, code)
		return nil
	}
	return t
}

type upload struct {
	Key    string `json:"key"`
	URL    string `json:"url"`
	Method string `json:"method"`
}

func (s *Server) createUploads(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Count int `json:"count"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		problem(w, http.StatusBadRequest, "unreadable body", err.Error())
		return
	}
	if req.Count < 1 || req.Count > tool.MaxInputs {
		problem(w, http.StatusUnprocessableEntity, "invalid count", fmt.Sprintf("count is 1 to %d", tool.MaxInputs))
		return
	}
	out, err := s.uploads(r.Context(), principal(r), req.Count)
	if err != nil {
		s.unavailable(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"uploads":    out,
		"expires_at": time.Now().Add(s.UploadTTL).UTC(),
		"max_bytes":  s.MaxInputBytes,
	})
}

// uploads gives out places for count files of the caller's project.
func (s *Server) uploads(ctx context.Context, who access.Principal, count int) ([]upload, error) {
	prefix := uploadPrefix(who.Project.ID)
	out := make([]upload, count)
	for i := range out {
		key := prefix + uuid.NewString()
		u, err := s.Blob.PresignPut(ctx, key, s.UploadTTL)
		if err != nil {
			return nil, err
		}
		out[i] = upload{Key: key, URL: u.String(), Method: http.MethodPut}
	}
	return out, nil
}

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	var spec jobs.Spec
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		problem(w, http.StatusBadRequest, "unreadable body", err.Error())
		return
	}
	idemKey := r.Header.Get("Idempotency-Key")
	if len(idemKey) > 200 {
		problem(w, http.StatusBadRequest, "idempotency key too long", "at most 200 characters")
		return
	}
	job, created, err := s.submit(r.Context(), principal(r), idemKey, spec)
	if err != nil {
		s.fail(w, err, http.StatusUnprocessableEntity)
		return
	}
	w.Header().Set("Location", "/v1/jobs/"+job.ID.String())
	code := http.StatusOK
	if created {
		code = http.StatusAccepted
	}
	writeJSON(w, code, s.view(r.Context(), job))
}

// refusal is a request that cannot be served as it is.
type refusal struct {
	code          int // 0 lets the caller choose
	title, detail string
}

func (e *refusal) Error() string { return strings.TrimSuffix(e.title+": "+e.detail, ": ") }

// fail answers with a refusal, and with "try again" to anything else.
func (s *Server) fail(w http.ResponseWriter, err error, code int) {
	var no *refusal
	if !errors.As(err, &no) {
		s.unavailable(w, err)
		return
	}
	if no.code != 0 {
		code = no.code
	}
	if code == http.StatusTooManyRequests {
		w.Header().Set("Retry-After", "3600")
	}
	problem(w, code, no.title, no.detail)
}

func (s *Server) findTool(ctx context.Context, who access.Principal, name string) (*tool.Tool, error) {
	var found []*tool.Tool
	var err error
	if name != "" { // an empty name would find them all
		found, err = s.Store.Tools(ctx, who.Project.Name, name)
	}
	if err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, &refusal{title: "no such tool", detail: "GET /v1/tools lists them"}
	}
	return found[0], nil
}

// checkJob returns the job with its parameters' defaults filled in, or says
// why it cannot be accepted.
func (s *Server) checkJob(ctx context.Context, who access.Principal, spec jobs.Spec) (jobs.Spec, error) {
	t, err := s.findTool(ctx, who, spec.Tool)
	if err != nil {
		return spec, err
	}
	if spec.Inputs == nil {
		spec.Inputs = []string{}
	}
	params, err := t.CheckParams(spec.Params)
	if err := errors.Join(err, t.CheckInputs(len(spec.Inputs)), spec.CheckOwner(uploadPrefix(who.Project.ID))); err != nil {
		return spec, &refusal{title: "invalid job", detail: err.Error()}
	}
	if err := checkWorkspace(spec.Workspace, t.Workspace); err != nil {
		return spec, err
	}
	spec.Params = params
	most := s.MaxInputBytes
	if t.Inputs.MaxBytes > 0 {
		most = min(most, t.Inputs.MaxBytes)
	}
	if err := s.checkInputs(ctx, spec.Inputs, most); err != nil {
		var bad *badInput
		if errors.As(err, &bad) {
			return spec, &refusal{title: "invalid input", detail: bad.msg}
		}
		return spec, err
	}
	return spec, nil
}

// submit checks a job and accepts it. HTTP and MCP both come through here.
func (s *Server) submit(ctx context.Context, who access.Principal, idemKey string, spec jobs.Spec) (jobs.Job, bool, error) {
	var none jobs.Job
	spec, err := s.checkJob(ctx, who, spec)
	if err != nil {
		return none, false, err
	}
	headers := map[string]string{}
	obs.Inject(ctx, headers) // the worker continues this trace
	job, created, err := s.Store.CreateJob(ctx, who, idemKey, spec, s.MaxAttempts, headers)
	switch {
	case errors.Is(err, store.ErrIdempotencyMismatch):
		err = &refusal{title: "idempotency key reused", detail: "this key was used for a different request"}
	case errors.Is(err, store.ErrProjectLimit), errors.Is(err, store.ErrKeyLimit):
		obs.RateLimited.Inc()
		err = &refusal{code: http.StatusTooManyRequests, title: "daily limit reached", detail: err.Error()}
	case err == nil && created:
		obs.JobsCreated.WithLabelValues(job.Tool).Inc()
	}
	return job, created, err
}

type badInput struct{ msg string }

func (e *badInput) Error() string { return e.msg }

// checkInputs makes sure every file was uploaded and is not too large.
func (s *Server) checkInputs(ctx context.Context, keys []string, most int64) error {
	errs := make([]error, len(keys))
	var wg sync.WaitGroup
	for i, key := range keys {
		wg.Go(func() {
			size, err := s.Blob.Size(ctx, key)
			switch {
			case errors.Is(err, blob.ErrNotFound):
				errs[i] = &badInput{fmt.Sprintf("input %d (%s) was not uploaded", i, key)}
			case err != nil:
				errs[i] = err
			case size > most:
				errs[i] = &badInput{fmt.Sprintf("input %d is %d bytes, over the limit of %d", i, size, most)}
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		problem(w, http.StatusNotFound, "no such job", "")
		return
	}
	job, err := s.Store.GetJob(r.Context(), principal(r).Project.ID, id)
	if errors.Is(err, store.ErrNotFound) {
		problem(w, http.StatusNotFound, "no such job", "")
		return
	}
	if err != nil {
		s.unavailable(w, err)
		return
	}
	if !job.State.Terminal() {
		w.Header().Set("Retry-After", "1")
	}
	view := s.view(r.Context(), job)
	if job.State == jobs.Queued {
		view.WaitingFor = s.waitingFor(r.Context(), principal(r).Project.Name, job)
	}
	writeJSON(w, http.StatusOK, view)
}

// getJobLog returns the lines that follow ?after=, the id of the last one read.
func (s *Server) getJobLog(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		problem(w, http.StatusNotFound, "no such job", "")
		return
	}
	after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64) // 0, the start, when unreadable
	lines, progress, err := s.Store.JobLog(r.Context(), principal(r).Project.ID, id, max(after, 0), 1000)
	if errors.Is(err, store.ErrNotFound) {
		problem(w, http.StatusNotFound, "no such job", "")
		return
	}
	if err != nil {
		s.unavailable(w, err)
		return
	}
	if lines == nil {
		lines = []jobs.LogLine{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"lines": lines, "progress": progress})
}

type jobView struct {
	jobs.Job
	Outputs []outputView `json:"outputs,omitempty"`
	// WaitingFor says, of a queued job asked about on its own, what stands
	// between it and a worker.
	WaitingFor string `json:"waiting_for,omitempty"`
}

type outputView struct {
	Name  string `json:"name"`
	Type  string `json:"type"`
	Bytes int64  `json:"bytes"`
	URL   string `json:"url,omitempty"`
}

// waitingFor puts what a queued job waits for into words. A failure to find out
// leaves it unsaid. It tells of the project's own jobs, not of others'.
func (s *Server) waitingFor(ctx context.Context, project string, job jobs.Job) string {
	wait, err := s.Store.WaitOf(ctx, job.ID)
	if err != nil {
		s.Log.Warn("waiting", "err", err)
		return ""
	}
	var needs string
	if tools, err := s.Store.Tools(ctx, project, job.Tool); err == nil && len(tools) == 1 && tools[0].GPU != nil {
		needs = " with " + tools[0].GPU.String()
	}
	switch {
	case wait.Parts:
		return "another part of its step to end: it runs no more than it allows at once"
	case wait.Workspace:
		return "the earlier jobs of its workspace, which run one at a time"
	case wait.Pause > 0:
		return fmt.Sprintf("another attempt, in %s", wait.Pause.Round(time.Second)+time.Second)
	case wait.KeyFull:
		return "a place among the key's running jobs, which are at its limit"
	case wait.ProjectFull:
		return "a place among the project's running jobs, which are at its limit"
	case wait.Idle && time.Since(job.CreatedAt) > 5*time.Second:
		return "a worker" + needs + "; none of the project's jobs of this tool is running"
	case wait.Ahead > 0:
		return fmt.Sprintf("a free worker%s; %d of the project's jobs are ahead", needs, wait.Ahead)
	}
	return "a free worker" + needs
}

func (s *Server) view(ctx context.Context, job jobs.Job) jobView {
	v := jobView{Job: job}
	for _, o := range job.Outputs {
		if u, err := s.Blob.PresignGet(ctx, o.Key, s.ResultTTL); err == nil {
			v.Outputs = append(v.Outputs, outputView{o.Name, o.Type, o.Bytes, u.String()})
		}
	}
	return v
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	checks := map[string]error{
		"database": s.Store.Ping(ctx),
		"queue":    s.Queue.Ready(),
		"storage":  s.Blob.Ready(ctx),
	}
	status := map[string]string{}
	code := http.StatusOK
	for name, err := range checks {
		status[name] = "ok"
		if err != nil {
			// Anyone can ask: the reason, with its addresses, is for the log.
			s.Log.Warn("not ready", "dependency", name, "err", err)
			status[name] = "unavailable"
			// Without the queue jobs are still accepted: they wait in the outbox.
			if name != "queue" {
				code = http.StatusServiceUnavailable
			}
		}
	}
	writeJSON(w, code, status)
}

func (s *Server) unavailable(w http.ResponseWriter, err error) {
	s.Log.Error("dependency", "err", err)
	w.Header().Set("Retry-After", "2")
	problem(w, http.StatusServiceUnavailable, "temporarily unavailable", "")
}

// problem writes an RFC 9457 problem document.
func problem(w http.ResponseWriter, code int, title, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"type": "about:blank", "title": title, "status": code, "detail": detail})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
