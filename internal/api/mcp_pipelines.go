package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/store"
)

// The underscore keeps these from colliding with a tool of the project's own,
// whose name cannot have one.
var (
	pipelineRunTool = &mcp.Tool{Name: "pipeline_run",
		Description: "Starts a pipeline with files that `upload` took. A run may stop for a person's approval: " +
			"the answer says so, and `pipeline_status` tells when it went on.",
		InputSchema: &jsonschema.Schema{Type: "object", Required: []string{"pipeline"}, Properties: map[string]*jsonschema.Schema{
			"pipeline": {Type: "string"}, "files": {Type: "array", Items: &jsonschema.Schema{Type: "string"}},
			"params": {Type: "object"}}}}
	pipelineStatusTool = &mcp.Tool{Name: "pipeline_status",
		Description: "Tells how a pipeline run is doing, and what or whom it waits for.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: &jsonschema.Schema{Type: "object", Required: []string{"id"}, Properties: map[string]*jsonschema.Schema{
			"id": {Type: "string"}}}}
	pipelineCancelTool = &mcp.Tool{Name: "pipeline_cancel",
		Description: "Stops a pipeline run: what runs is ended and nothing more starts. It cannot be undone, but " +
			"the steps that had succeeded are not run again if the run is retried.",
		InputSchema: &jsonschema.Schema{Type: "object", Required: []string{"id"}, Properties: map[string]*jsonschema.Schema{
			"id": {Type: "string"}}}}
)

// mcpRunState is what an agent reads about a run.
type mcpRunState struct {
	Run        uuid.UUID    `json:"run"`
	Pipeline   string       `json:"pipeline"`
	State      jobs.State   `json:"state"`
	Steps      []stepView   `json:"steps"`
	Outputs    []outputView `json:"outputs,omitempty"`
	WaitingFor []string     `json:"waiting_for,omitempty"`
}

func (s *Server) mcpRunAnswer(ctx context.Context, who access.Principal, id uuid.UUID) (*mcp.CallToolResult, error) {
	v, err := s.viewRun(ctx, who, id)
	if errors.Is(err, store.ErrNotFound) {
		err = &refusal{title: "no such run"}
	}
	if err != nil {
		return s.refused(err)
	}
	out := mcpRunState{Run: v.ID, Pipeline: v.Pipeline, State: v.State, Steps: v.Steps, Outputs: v.Outputs}
	for _, step := range v.Steps {
		if a := step.Approval; a != nil && a.State == "waiting" {
			out.WaitingFor = append(out.WaitingFor, fmt.Sprintf(
				"a person's approval of step %s (%q): a key of project %s with the scope approve decides, before %s",
				step.ID, a.Message, who.Project.Name, a.Deadline.UTC().Format(time.RFC3339)))
		}
	}
	return answer(out, v.State == jobs.Failed)
}

func (s *Server) mcpPipelineRun(who access.Principal) mcp.ToolHandler {
	return func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Pipeline string          `json:"pipeline"`
			Files    []string        `json:"files"`
			Params   json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(r.Params.Arguments, &args); err != nil {
			return s.refused(&refusal{title: "unreadable arguments", detail: err.Error()})
		}
		run, _, err := s.submitRun(ctx, who, "", runRequest{Pipeline: args.Pipeline, Inputs: args.Files, Params: args.Params})
		if err != nil {
			return s.refused(err)
		}
		return s.mcpRunAnswer(ctx, who, run.ID)
	}
}

func (s *Server) mcpPipelineStatus(who access.Principal) mcp.ToolHandler {
	return func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(r.Params.Arguments, &args); err != nil {
			return s.refused(&refusal{title: "unreadable arguments", detail: err.Error()})
		}
		id, err := uuid.Parse(args.ID)
		if err != nil {
			return s.refused(&refusal{title: "no such run"})
		}
		return s.mcpRunAnswer(ctx, who, id)
	}
}

func (s *Server) mcpPipelineCancel(who access.Principal) mcp.ToolHandler {
	return func(ctx context.Context, r *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(r.Params.Arguments, &args); err != nil {
			return s.refused(&refusal{title: "unreadable arguments", detail: err.Error()})
		}
		id, err := uuid.Parse(args.ID)
		if err == nil {
			err = s.Store.CancelRun(ctx, who, id)
		} else {
			err = store.ErrNotFound
		}
		switch {
		case errors.Is(err, store.ErrNotFound):
			return s.refused(&refusal{title: "no such run"})
		case errors.Is(err, store.ErrNotRunning):
			return s.refused(&refusal{title: "nothing to cancel", detail: err.Error()})
		case err != nil:
			return s.refused(err)
		}
		// Cancelled is what was asked for, so it is not an error.
		v, err := s.viewRun(ctx, who, id)
		if err != nil {
			return s.refused(err)
		}
		return answer(mcpRunState{Run: v.ID, Pipeline: v.Pipeline, State: v.State, Steps: v.Steps}, false)
	}
}
