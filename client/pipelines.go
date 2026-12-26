package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Pipeline is tools run one after another, as the server describes it.
type Pipeline struct {
	Name        string `json:"name"`
	Revision    int    `json:"revision"`
	Description string `json:"description"`
	Inputs      struct {
		Description string `json:"description"`
		Min         int    `json:"min"`
		Max         int    `json:"max"`
	} `json:"inputs"`
}

// Step is one step of a run.
type Step struct {
	ID         string     `json:"id"`
	Tool       string     `json:"tool"`
	Needs      []string   `json:"needs"`
	State      string     `json:"state"` // waiting, then a job's state
	Job        string     `json:"job"`
	Attempts   int        `json:"attempts"`
	CachedFrom string     `json:"cached_from"` // the job an earlier result was taken from
	ErrorKind  string     `json:"error_kind"`
	Error      string     `json:"error"`
	StartedAt  *time.Time `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
	Approval   *Approval  `json:"approval"` // of a step a person decides
	// Each is set for a step that runs once for each element of a list, with
	// one entry in Parts for each.
	Each  string `json:"each"`
	Parts []Part `json:"parts"`
}

// Part is one run of a step with Each.
type Part struct {
	Part      int    `json:"part"`
	State     string `json:"state"`
	Job       string `json:"job"`
	Attempts  int    `json:"attempts"`
	ErrorKind string `json:"error_kind"`
	Error     string `json:"error"`
}

// Run is a pipeline being run.
type Run struct {
	ID         string     `json:"id"`
	Pipeline   string     `json:"pipeline"`
	Revision   int        `json:"revision"`
	State      string     `json:"state"` // running, succeeded or failed
	Steps      []Step     `json:"steps"`
	Outputs    []Output   `json:"outputs"` // named step/file, or step#N/file of a part
	CreatedAt  time.Time  `json:"created_at"`
	FinishedAt *time.Time `json:"finished_at"`
	// CancelledAt is set for a run that was stopped by someone; it failed.
	CancelledAt *time.Time `json:"cancelled_at"`
}

// ApplyPipeline makes a pipeline, or a new revision of one, known. The
// manifest is JSON.
func (c *Client) ApplyPipeline(ctx context.Context, manifest json.RawMessage) (Pipeline, error) {
	var p Pipeline
	return p, c.call(ctx, http.MethodPost, "/v1/pipelines", jsonBody, manifest, &p)
}

// Pipelines lists the project's pipelines.
func (c *Client) Pipelines(ctx context.Context) ([]Pipeline, error) {
	var resp struct{ Pipelines []Pipeline }
	return resp.Pipelines, c.call(ctx, http.MethodGet, "/v1/pipelines", nil, nil, &resp)
}

// SubmitRun starts a pipeline on uploaded files. An idempotency key works as
// it does for Submit.
func (c *Client) SubmitRun(ctx context.Context, idempotencyKey, pipeline string, params map[string]any, inputs []string) (Run, error) {
	h := jsonBody.Clone()
	if idempotencyKey != "" {
		h.Set("Idempotency-Key", idempotencyKey)
	}
	var run Run
	return run, c.call(ctx, http.MethodPost, "/v1/runs", h,
		map[string]any{"pipeline": pipeline, "params": params, "inputs": inputs}, &run)
}

// GetRun returns a run.
func (c *Client) GetRun(ctx context.Context, id string) (Run, error) {
	var run Run
	return run, c.call(ctx, http.MethodGet, "/v1/runs/"+url.PathEscape(id), nil, nil, &run)
}

// Runs lists the project's newest runs, without their steps.
func (c *Client) Runs(ctx context.Context, limit int) ([]Run, error) {
	var resp struct{ Runs []Run }
	return resp.Runs, c.call(ctx, http.MethodGet, "/v1/runs?limit="+strconv.Itoa(limit), nil, nil, &resp)
}

// RetryRun starts the failed steps of a run again.
func (c *Client) RetryRun(ctx context.Context, id string) (Run, error) {
	var run Run
	return run, c.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(id)+"/retry", nil, nil, &run)
}

// CancelRun stops a running run: what runs is ended and nothing more starts.
func (c *Client) CancelRun(ctx context.Context, id string) (Run, error) {
	var run Run
	return run, c.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(id)+"/cancel", nil, nil, &run)
}

// WaitRun polls until the run ends.
func (c *Client) WaitRun(ctx context.Context, id string, every time.Duration) (Run, error) {
	return c.FollowRun(ctx, id, every, func(Run) {})
}

// FollowRun is WaitRun, showing what it reads each time.
func (c *Client) FollowRun(ctx context.Context, id string, every time.Duration, seen func(Run)) (Run, error) {
	for {
		run, err := c.GetRun(ctx, id)
		if err == nil {
			seen(run)
		}
		var apiErr *Error
		switch {
		case err == nil && run.State != "running":
			return run, nil
		case errors.As(err, &apiErr) && apiErr.Status != http.StatusTooManyRequests && apiErr.Status < 500:
			return run, err
		}
		select {
		case <-ctx.Done():
			return run, errors.Join(ctx.Err(), err)
		case <-time.After(every):
		}
	}
}

// Approval is a step of a run that a person decides.
type Approval struct {
	Run       string     `json:"run"`
	Pipeline  string     `json:"pipeline"`
	Step      string     `json:"step"`
	Message   string     `json:"message"`
	State     string     `json:"state"` // waiting, approved, rejected or expired
	Deadline  time.Time  `json:"deadline"`
	DecidedBy string     `json:"decided_by,omitempty"`
	DecidedAt *time.Time `json:"decided_at,omitempty"`
	Comment   string     `json:"comment,omitempty"`
}

// Approvals lists the project's steps that wait for a person, the oldest first.
func (c *Client) Approvals(ctx context.Context) ([]Approval, error) {
	var out struct {
		Approvals []Approval `json:"approvals"`
	}
	return out.Approvals, c.call(ctx, http.MethodGet, "/v1/approvals", nil, nil, &out)
}

// Decide approves or rejects a step that waits. It takes a key with the scope
// approve.
func (c *Client) Decide(ctx context.Context, run, step string, approve bool, comment string) (Run, error) {
	verb := "reject"
	if approve {
		verb = "approve"
	}
	var out Run
	return out, c.call(ctx, http.MethodPost, "/v1/runs/"+url.PathEscape(run)+"/steps/"+url.PathEscape(step)+"/"+verb,
		nil, map[string]string{"comment": comment}, &out)
}
