package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/tool"
	"github.com/tranlynhathao/millrace/internal/version"
	"github.com/tranlynhathao/millrace/internal/workspace"
)

// The API serves the Model Context Protocol over streamable HTTP at /mcp. It
// keeps no session: each request is answered with the tools the key may use
// right then, so any replica can serve it. A call that outlives its connection
// loses nothing, because what it started is a job: `job` and `jobs` find it.

const (
	// maxMCPBody bounds a request to /mcp, which may carry small files.
	maxMCPBody = 4 << 20
	// maxInline is the largest text output written into an answer.
	maxInline = 32 << 10
	// defaultWait and maxWait bound how long one call waits for its job.
	defaultWait = 60 * time.Second
	maxWait     = 10 * time.Minute
	// defaultMaxWaiting is how many calls of one project a replica lets wait
	// at once; the others are answered with their job's id at once.
	defaultMaxWaiting = 32
	// A waiting call looks at its job this often at first, and less often the
	// longer nothing happens.
	firstPoll, slowestPoll = 100 * time.Millisecond, 2 * time.Second
)

// waitFor takes one of the project's places for waiting calls, if one is free.
func (s *Server) waitFor(project uuid.UUID) (release func(), ok bool) {
	most := s.MaxWaiting
	if most == 0 {
		most = defaultMaxWaiting
	}
	got, _ := s.waiting.LoadOrStore(project, &atomic.Int32{})
	n := got.(*atomic.Int32)
	if int(n.Add(1)) > most {
		n.Add(-1)
		return nil, false
	}
	return func() { n.Add(-1) }, true
}

// oneMessage refuses a batch of messages, which would run many calls for the
// price of one request. The protocol has had no batches since 2025-06-18.
func oneMessage(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			body := bufio.NewReader(http.MaxBytesReader(w, r.Body, maxMCPBody))
			for {
				b, err := body.Peek(1)
				if err != nil || !bytes.ContainsAny(b, " \t\r\n") {
					if err == nil && b[0] == '[' {
						problem(w, http.StatusBadRequest, "batches are not served", "send one message a request")
						return
					}
					break
				}
				_, _ = body.Discard(1)
			}
			r.Body = struct {
				io.Reader
				io.Closer
			}{body, r.Body}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) mcpHandler() http.Handler {
	protocol := mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		server, err := s.mcpServer(r.Context(), principal(r))
		if err != nil {
			s.Log.Error("dependency", "err", err)
			return nil // answered with 400; the client tries again
		}
		return server
	}, &mcp.StreamableHTTPOptions{Stateless: true, PropagateRequestCancellation: true,
		MaxRequestBodyBytes: maxMCPBody, Logger: s.Log})
	// A page of another site must not be able to call tools through a browser.
	guarded := http.NewCrossOriginProtection().Handler(oneMessage(protocol))
	return s.authed("", func(w http.ResponseWriter, r *http.Request) {
		// A call waits for its job, far longer than other requests may take.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(maxWait + time.Minute))
		guarded.ServeHTTP(w, r)
	})
}

// mcpServer offers what the key's scopes allow.
func (s *Server) mcpServer(ctx context.Context, who access.Principal) (*mcp.Server, error) {
	server := mcp.NewServer(&mcp.Implementation{Name: "millrace", Version: version.Version}, &mcp.ServerOptions{
		Instructions: "Tools run as jobs. Give files as text, base64 or the key that `upload` returns. " +
			"A call that is not done in time returns a job id: ask `job` for it, do not submit again.",
		Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}},
	})
	if who.Can(access.Submit) {
		tools, err := s.Store.Tools(ctx, who.Project.Name, "")
		if err != nil {
			return nil, err
		}
		for _, t := range tools {
			server.AddTool(mcpTool(t), s.mcpRun(who, t))
		}
		if who.Can(access.Read) && slices.ContainsFunc(tools, func(t *tool.Tool) bool { return t.Workspace }) {
			server.AddTool(workspacesTool, s.mcpWorkspaces(who))
		}
		server.AddTool(uploadTool, s.mcpUpload(who))
	}
	if who.Can(access.Read) {
		server.AddTool(jobTool, s.mcpJob(who))
		server.AddTool(jobsTool, s.mcpJobs(who))
	}
	pipelines, err := s.Store.Pipelines(ctx, who.Project.ID, "")
	if err != nil {
		return nil, err
	}
	if len(pipelines) > 0 {
		if who.Can(access.Submit) {
			server.AddTool(pipelineRunTool, s.mcpPipelineRun(who))
			server.AddTool(pipelineCancelTool, s.mcpPipelineCancel(who))
		}
		if who.Can(access.Read) {
			server.AddTool(pipelineStatusTool, s.mcpPipelineStatus(who))
		}
	}
	return server, nil
}

func ptr[T any](v T) *T { return &v }

func waitSchema() *jsonschema.Schema {
	return &jsonschema.Schema{Type: "integer", Minimum: ptr(0.0), Maximum: ptr(maxWait.Seconds()),
		Description: "How long to wait for the job before answering with its id. 0 answers at once."}
}

// mcpTool describes a registered tool to an agent.
func mcpTool(t *tool.Tool) *mcp.Tool {
	schema := t.Schema()
	file := &jsonschema.Schema{Type: "object", AdditionalProperties: &jsonschema.Schema{Not: &jsonschema.Schema{}},
		Description: "One of text, base64 and key.",
		Properties: map[string]*jsonschema.Schema{
			"text":   {Type: "string", Description: "The file's content, as text."},
			"base64": {Type: "string", Description: "The file's content, in base64."},
			"key":    {Type: "string", Description: "A key from `upload`, after the file was sent to its URL."},
		}}
	kinds := ""
	if len(t.Inputs.Types) > 0 {
		kinds = " Files of type " + strings.Join(t.Inputs.Types, ", ") + "."
	}
	schema.Properties["files"] = &jsonschema.Schema{Type: "array", Items: file, MinItems: &t.Inputs.Min,
		MaxItems: &t.Inputs.Max, Description: t.Inputs.Description + kinds}
	schema.Properties["wait_seconds"] = waitSchema()
	schema.Properties["idempotency_key"] = &jsonschema.Schema{Type: "string", MaxLength: ptr(200),
		Description: "Name this request: asking again with the same name and arguments gives the same job."}
	if t.Inputs.Min > 0 {
		schema.Required = append(schema.Required, "files")
	}
	if t.Workspace {
		schema.Properties["workspace"] = &jsonschema.Schema{Type: "string", Pattern: workspace.Name.String(),
			Description: "Name a folder to keep between calls, like `analysis`: this call starts with the files earlier " +
				"calls left in it and leaves its own. Leave it out for an empty folder that is thrown away."}
	}
	text := t.Description
	for _, o := range t.Outputs {
		text += fmt.Sprintf("\nMakes %s: %s", o.Name, o.Description)
	}
	return &mcp.Tool{Name: t.Name, Description: text, InputSchema: schema}
}

var (
	uploadTool = &mcp.Tool{Name: "upload",
		Description: "Gives places to send files to with HTTP PUT. Use it for files too large to write into a call; " +
			"then give their keys to a tool.",
		InputSchema: &jsonschema.Schema{Type: "object", Required: []string{"count"}, Properties: map[string]*jsonschema.Schema{
			"count": {Type: "integer", Minimum: ptr(1.0), Maximum: ptr(float64(tool.MaxInputs))}}}}
	jobTool = &mcp.Tool{Name: "job",
		Description: "Tells how a job is doing and, when it succeeded, what it made. Waits for it when asked to.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: &jsonschema.Schema{Type: "object", Required: []string{"id"}, Properties: map[string]*jsonschema.Schema{
			"id": {Type: "string"}, "wait_seconds": waitSchema()}}}
	jobsTool = &mcp.Tool{Name: "jobs",
		Description: "Lists the project's newest jobs: the way back to one whose id was lost.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{
			"tool":  {Type: "string"},
			"state": {Type: "string", Enum: []any{"queued", "running", "succeeded", "failed", "dead"}}}}}
)

var workspacesTool = &mcp.Tool{Name: "workspaces",
	Description: "Lists the project's workspaces, or with a name the files in one and a link to download them all.",
	Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	InputSchema: &jsonschema.Schema{Type: "object", Properties: map[string]*jsonschema.Schema{"name": {Type: "string"}}}}

func (s *Server) mcpWorkspaces(who access.Principal) mcp.ToolHandler {
	return func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Name string `json:"name"`
		}
		if len(r.Params.Arguments) > 0 {
			if err := json.Unmarshal(r.Params.Arguments, &args); err != nil {
				return s.refused(&refusal{title: "unreadable arguments", detail: err.Error()})
			}
		}
		if args.Name == "" {
			found, err := s.Store.Workspaces(ctx, who.Project.ID)
			if err != nil {
				return s.refused(err)
			}
			views := make([]workspaceView, len(found))
			for i, w := range found {
				views[i] = s.viewWorkspace(w)
			}
			return answer(map[string]any{"workspaces": views}, false)
		}
		found, err := s.Store.GetWorkspace(ctx, who.Project.ID, args.Name)
		if errors.Is(err, store.ErrNotFound) {
			return s.refused(&refusal{title: "no such workspace", detail: "call `workspaces` without a name to list them"})
		}
		if err != nil {
			return s.refused(err)
		}
		view := s.viewWorkspace(found)
		if found.Object != "" {
			u, err := s.Blob.PresignGet(ctx, found.Object, s.ResultTTL)
			if err != nil {
				return s.refused(err)
			}
			view.Download = u.String()
		}
		return answer(view, false)
	}
}

// mcpJobState is what an agent reads about a job.
type mcpJobState struct {
	Job       uuid.UUID       `json:"job"`
	Tool      string          `json:"tool"`
	State     jobs.State      `json:"state"`
	Attempts  int             `json:"attempts,omitempty"`
	Result    json.RawMessage `json:"result,omitempty"`
	Outputs   []mcpOutput     `json:"outputs,omitempty"`
	ErrorKind string          `json:"error_kind,omitempty"`
	Error     string          `json:"error,omitempty"`
	Note      string          `json:"note,omitempty"`
}

type mcpOutput struct {
	outputView
	Text string `json:"text,omitempty"` // of a small text file
}

func textual(kind string) bool {
	return strings.HasPrefix(kind, "text/") || strings.HasPrefix(kind, "application/json")
}

func (s *Server) mcpState(ctx context.Context, job jobs.Job) mcpJobState {
	out := mcpJobState{Job: job.ID, Tool: job.Tool, State: job.State, Attempts: job.Attempts, Result: job.Result,
		ErrorKind: job.ErrorKind, Error: job.Error}
	if !job.State.Terminal() {
		out.Note = "not done yet: ask `job` with this id"
	}
	view := s.view(ctx, job)
	for i, o := range view.Outputs {
		made := mcpOutput{outputView: o}
		if textual(o.Type) && o.Bytes <= maxInline {
			if b, err := s.Blob.Read(ctx, job.Outputs[i].Key, maxInline); err == nil {
				made.Text = string(b)
			}
		}
		out.Outputs = append(out.Outputs, made)
	}
	return out
}

// answer turns a value into a tool's result. A job that failed is an error the
// agent is told about.
func answer(v any, failed bool) (*mcp.CallToolResult, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return &mcp.CallToolResult{IsError: failed, StructuredContent: json.RawMessage(b),
		Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}}, nil
}

// refused answers with what the agent can act on, and keeps the rest, which may
// name the service's insides, in the log.
func (s *Server) refused(err error) (*mcp.CallToolResult, error) {
	var no *refusal
	text := "temporarily unavailable, try again"
	switch {
	case errors.As(err, &no):
		text = no.Error()
	case errors.Is(err, store.ErrNotFound):
		text = "no such job"
	case errors.Is(err, context.Canceled):
		return nil, err
	default:
		s.Log.Error("dependency", "err", err)
	}
	return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: text}}}, nil
}

type mcpFile struct {
	Text   *string `json:"text"`
	Base64 *string `json:"base64"`
	Key    *string `json:"key"`
}

// inputs stores the files written into a call and returns the keys of all. A
// file's key follows from its content, so the same call asks for the same job.
func (s *Server) inputs(ctx context.Context, who access.Principal, files []mcpFile) ([]string, error) {
	if len(files) > tool.MaxInputs {
		return nil, &refusal{title: "invalid job", detail: fmt.Sprintf("at most %d files", tool.MaxInputs)}
	}
	keys := []string{}
	for i, f := range files {
		var content []byte
		switch {
		case f.Key != nil && f.Text == nil && f.Base64 == nil:
			keys = append(keys, *f.Key) // submit checks whose it is
			continue
		case f.Text != nil && f.Key == nil && f.Base64 == nil:
			content = []byte(*f.Text)
		case f.Base64 != nil && f.Key == nil && f.Text == nil:
			b, err := base64.StdEncoding.DecodeString(*f.Base64)
			if err != nil {
				return nil, &refusal{title: "invalid input", detail: fmt.Sprintf("file %d is not base64", i+1)}
			}
			content = b
		default:
			return nil, &refusal{title: "invalid input", detail: fmt.Sprintf("file %d needs one of text, base64 and key", i+1)}
		}
		if int64(len(content)) > s.MaxInputBytes {
			return nil, &refusal{title: "invalid input", detail: fmt.Sprintf("file %d is over the limit of %d bytes", i+1, s.MaxInputBytes)}
		}
		key := uploadPrefix(who.Project.ID) + uuid.NewSHA1(who.Project.ID, content).String()
		if err := s.Blob.Put(ctx, key, content); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

func (s *Server) mcpRun(who access.Principal, t *tool.Tool) mcp.ToolHandler {
	return func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		params := map[string]json.RawMessage{}
		var own struct {
			Files          []mcpFile `json:"files"`
			WaitSeconds    *int      `json:"wait_seconds"`
			IdempotencyKey string    `json:"idempotency_key"`
			Workspace      string    `json:"workspace"`
		}
		if len(r.Params.Arguments) > 0 {
			if err := errors.Join(json.Unmarshal(r.Params.Arguments, &params), json.Unmarshal(r.Params.Arguments, &own)); err != nil {
				return s.refused(&refusal{title: "unreadable arguments", detail: err.Error()})
			}
		}
		for _, name := range []string{"files", "wait_seconds", "idempotency_key"} {
			delete(params, name)
		}
		if t.Workspace {
			delete(params, "workspace")
		}
		if len(own.IdempotencyKey) > 200 {
			return s.refused(&refusal{title: "idempotency key too long", detail: "at most 200 characters"})
		}
		keys, err := s.inputs(ctx, who, own.Files)
		if err != nil {
			return s.refused(err)
		}
		b, err := json.Marshal(params)
		if err != nil {
			return nil, err
		}
		spec := jobs.Spec{Tool: t.Name, Params: b, Inputs: keys}
		if t.Workspace {
			spec.Workspace = own.Workspace
		}
		job, _, err := s.submit(ctx, who, own.IdempotencyKey, spec)
		if err != nil {
			return s.refused(err)
		}
		if !who.Can(access.Read) {
			return answer(mcpJobState{Job: job.ID, Tool: job.Tool, State: job.State,
				Note: "submitted; this key cannot read jobs"}, false)
		}
		return s.follow(ctx, who, r, job, own.WaitSeconds)
	}
}

// follow waits for a job, reporting what happens to it, and answers with the
// job as it is when it ends or the wait does.
func (s *Server) follow(ctx context.Context, who access.Principal, r *mcp.CallToolRequest, job jobs.Job,
	waitSeconds *int) (*mcp.CallToolResult, error) {
	wait := defaultWait
	if waitSeconds != nil {
		wait = min(max(time.Duration(*waitSeconds)*time.Second, 0), maxWait)
	}
	token := r.Params.GetProgressToken()
	start, said, last := time.Now(), "", time.Time{}
	over := time.NewTimer(wait)
	defer over.Stop()
	note := ""
	if wait > 0 && !job.State.Terminal() {
		if release, ok := s.waitFor(who.Project.ID); ok {
			defer release()
		} else {
			wait, note = 0, "too many calls are waiting already: ask `job` with this id later"
		}
	}
	every := firstPoll
	tick := time.NewTimer(every)
	defer tick.Stop()
	for !job.State.Terminal() && wait > 0 {
		// The first report carries the id, so that it is known even if the
		// connection drops later.
		now := fmt.Sprintf("job %s is %s", job.ID, job.State)
		if job.Attempts > 1 {
			now += fmt.Sprintf(", attempt %d of %d", job.Attempts, job.MaxAttempts)
		}
		if token != nil && (now != said || time.Since(last) > 5*time.Second) {
			said, last = now, time.Now()
			_ = r.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{ProgressToken: token,
				Message: now, Progress: time.Since(start).Seconds()})
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err() // the client left; the job goes on
		case <-s.stopping():
			wait = 0 // this replica is stopping: the client asks another
		case <-over.C:
			wait = 0
		case <-tick.C:
			got, err := s.Store.GetJob(ctx, who.Project.ID, job.ID)
			if err != nil {
				return s.refused(err)
			}
			if got.State != job.State || got.Attempts != job.Attempts {
				every = firstPoll
			} else {
				every = min(every*2, slowestPoll)
			}
			tick.Reset(every)
			job = got
		}
	}
	state := s.mcpState(ctx, job)
	if note != "" {
		state.Note = note
	}
	return answer(state, job.State == jobs.Failed || job.State == jobs.Dead)
}

func (s *Server) mcpUpload(who access.Principal) mcp.ToolHandler {
	return func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Count int `json:"count"`
		}
		if err := json.Unmarshal(r.Params.Arguments, &args); err != nil || args.Count < 1 || args.Count > tool.MaxInputs {
			return s.refused(&refusal{title: "invalid count", detail: fmt.Sprintf("count is 1 to %d", tool.MaxInputs)})
		}
		places, err := s.uploads(ctx, who, args.Count)
		if err != nil {
			return s.refused(err)
		}
		return answer(map[string]any{"uploads": places, "max_bytes": s.MaxInputBytes}, false)
	}
}

func (s *Server) mcpJob(who access.Principal) mcp.ToolHandler {
	return func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			ID          string `json:"id"`
			WaitSeconds *int   `json:"wait_seconds"`
		}
		if err := json.Unmarshal(r.Params.Arguments, &args); err != nil {
			return s.refused(&refusal{title: "unreadable arguments", detail: err.Error()})
		}
		id, err := uuid.Parse(args.ID)
		if err != nil {
			return s.refused(store.ErrNotFound)
		}
		job, err := s.Store.GetJob(ctx, who.Project.ID, id)
		if err != nil {
			return s.refused(err)
		}
		if args.WaitSeconds == nil {
			args.WaitSeconds = ptr(0)
		}
		return s.follow(ctx, who, r, job, args.WaitSeconds)
	}
}

func (s *Server) mcpJobs(who access.Principal) mcp.ToolHandler {
	return func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Tool  string `json:"tool"`
			State string `json:"state"`
		}
		if len(r.Params.Arguments) > 0 {
			if err := json.Unmarshal(r.Params.Arguments, &args); err != nil {
				return s.refused(&refusal{title: "unreadable arguments", detail: err.Error()})
			}
		}
		found, err := s.Store.ListJobs(ctx, who.Project.ID, args.State, args.Tool, 20)
		if err != nil {
			return s.refused(err)
		}
		list := make([]mcpJobState, len(found))
		for i, j := range found {
			list[i] = mcpJobState{Job: j.ID, Tool: j.Tool, State: j.State, Attempts: j.Attempts,
				ErrorKind: j.ErrorKind, Error: j.Error}
		}
		return answer(map[string]any{"jobs": list}, false)
	}
}
