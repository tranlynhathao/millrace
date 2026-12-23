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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/time/rate"

	"github.com/tranlynhathao/millrace/internal/blob"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/queue"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/tool"
)

// Server serves the API.
type Server struct {
	Store *store.Store
	Blob  *blob.Store
	Queue *queue.Queue
	Log   *slog.Logger

	MaxAttempts   int
	MaxInputBytes int64
	UploadTTL     time.Duration
	ResultTTL     time.Duration
	// RatePerSecond and Burst limit each API key, per replica.
	RatePerSecond float64
	Burst         int

	limiters sync.Map // key id -> *rate.Limiter
}

type ctxKey struct{}

// Handler returns the routes with their middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /readyz", s.ready)
	mux.Handle("GET /v1/tools", s.authed(s.listTools))
	mux.Handle("GET /v1/tools/{name}", s.authed(s.getTool))
	mux.Handle("POST /v1/uploads", s.authed(s.createUploads))
	mux.Handle("POST /v1/jobs", s.authed(s.createJob))
	mux.Handle("GET /v1/jobs/{id}", s.authed(s.getJob))
	return s.observe(mux)
}

// observe records metrics and an access log line for every request.
func (s *Server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &recorder{ResponseWriter: w, code: http.StatusOK}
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

func (r *recorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

// authed checks the bearer key and the key's rate limit.
func (s *Server) authed(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || key == "" {
			w.Header().Set("WWW-Authenticate", "Bearer")
			problem(w, http.StatusUnauthorized, "missing API key", "send Authorization: Bearer <key>")
			return
		}
		owner, err := s.Store.Authenticate(r.Context(), key)
		if errors.Is(err, store.ErrNotFound) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			problem(w, http.StatusUnauthorized, "unknown API key", "")
			return
		}
		if err != nil {
			s.unavailable(w, err)
			return
		}
		lim, _ := s.limiters.LoadOrStore(owner, rate.NewLimiter(rate.Limit(s.RatePerSecond), s.Burst))
		if !lim.(*rate.Limiter).Allow() {
			obs.RateLimited.Inc()
			w.Header().Set("Retry-After", "1")
			problem(w, http.StatusTooManyRequests, "rate limit exceeded", "")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, owner)))
	})
}

func owner(r *http.Request) uuid.UUID { return r.Context().Value(ctxKey{}).(uuid.UUID) }

func uploadPrefix(owner uuid.UUID) string { return "uploads/" + owner.String() + "/" }

// toolView is what clients see of a tool: how to use it, not how it is run.
type toolView struct {
	Name        string             `json:"name"`
	Revision    int                `json:"revision"`
	Description string             `json:"description"`
	Inputs      tool.Inputs        `json:"inputs"`
	Params      *jsonschema.Schema `json:"params"`
	Outputs     []tool.Output      `json:"outputs"`
}

func viewTool(t *tool.Tool) toolView {
	return toolView{Name: t.Name, Revision: t.Revision, Description: t.Description, Inputs: t.Inputs,
		Params: t.Schema(), Outputs: t.Outputs}
}

func (s *Server) listTools(w http.ResponseWriter, r *http.Request) {
	tools, err := s.Store.Tools(r.Context(), "")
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

// tool finds a tool, or answers the request with code and returns nil.
func (s *Server) tool(w http.ResponseWriter, r *http.Request, name string, code int) *tool.Tool {
	var found []*tool.Tool
	var err error
	if name != "" { // an empty name would find them all
		found, err = s.Store.Tools(r.Context(), name)
	}
	if err != nil {
		s.unavailable(w, err)
		return nil
	}
	if len(found) == 0 {
		problem(w, code, "no such tool", "GET /v1/tools lists them")
		return nil
	}
	return found[0]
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
	prefix := uploadPrefix(owner(r))
	out := make([]upload, req.Count)
	for i := range out {
		key := prefix + uuid.NewString()
		u, err := s.Blob.PresignPut(r.Context(), key, s.UploadTTL)
		if err != nil {
			s.unavailable(w, err)
			return
		}
		out[i] = upload{Key: key, URL: u.String(), Method: http.MethodPut}
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"uploads":    out,
		"expires_at": time.Now().Add(s.UploadTTL).UTC(),
		"max_bytes":  s.MaxInputBytes,
	})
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
	who := owner(r)
	t := s.tool(w, r, spec.Tool, http.StatusUnprocessableEntity)
	if t == nil {
		return
	}
	params, err := t.CheckParams(spec.Params)
	if err := errors.Join(err, t.CheckInputs(len(spec.Inputs)), spec.CheckOwner(uploadPrefix(who))); err != nil {
		problem(w, http.StatusUnprocessableEntity, "invalid job", err.Error())
		return
	}
	spec.Params = params
	most := s.MaxInputBytes
	if t.Inputs.MaxBytes > 0 {
		most = min(most, t.Inputs.MaxBytes)
	}
	if err := s.checkInputs(r.Context(), spec.Inputs, most); err != nil {
		var bad *badInput
		if errors.As(err, &bad) {
			problem(w, http.StatusUnprocessableEntity, "invalid input", bad.msg)
			return
		}
		s.unavailable(w, err)
		return
	}
	headers := map[string]string{}
	obs.Inject(r.Context(), headers) // the worker continues this trace
	job, created, err := s.Store.CreateJob(r.Context(), who, idemKey, spec, s.MaxAttempts, headers)
	if errors.Is(err, store.ErrIdempotencyMismatch) {
		problem(w, http.StatusUnprocessableEntity, "idempotency key reused", "this key was used for a different request")
		return
	}
	if err != nil {
		s.unavailable(w, err)
		return
	}
	w.Header().Set("Location", "/v1/jobs/"+job.ID.String())
	code := http.StatusOK
	if created {
		code = http.StatusAccepted
		obs.JobsCreated.WithLabelValues(job.Tool).Inc()
	}
	writeJSON(w, code, s.view(r.Context(), job))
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
	job, err := s.Store.GetJob(r.Context(), owner(r), id)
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
	writeJSON(w, http.StatusOK, s.view(r.Context(), job))
}

type jobView struct {
	jobs.Job
	Outputs []outputView `json:"outputs,omitempty"`
}

type outputView struct {
	Name  string `json:"name"`
	Type  string `json:"type"`
	Bytes int64  `json:"bytes"`
	URL   string `json:"url"`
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
