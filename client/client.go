// Package client is a Go client for the millrace API.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
)

// Client talks to one server with one API key.
type Client struct {
	Server string // such as http://localhost:58080
	Key    string
	HTTP   *http.Client // http.DefaultClient when nil
}

// Job is a job as the API reports it.
type Job struct {
	ID          string          `json:"id"`
	Tool        string          `json:"tool"`
	Revision    int             `json:"tool_revision"` // of the tool that ran it
	State       string          `json:"state"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	Worker      string          `json:"worker"`
	Result      json.RawMessage `json:"result"`
	Outputs     []Output        `json:"outputs"`
	ErrorKind   string          `json:"error_kind"`
	Error       string          `json:"error"`
	CreatedAt   time.Time       `json:"created_at"`
	StartedAt   *time.Time      `json:"started_at"`
	FinishedAt  *time.Time      `json:"finished_at"`
	Workspace   string          `json:"workspace,omitempty"`
}

// Output is a file a job made. Its URL works for a limited time; get the job
// again for a new one.
type Output struct {
	Name  string `json:"name"`
	Type  string `json:"type"`
	Bytes int64  `json:"bytes"`
	URL   string `json:"url"`
}

// Tool is something the server can do.
type Tool struct {
	Name        string `json:"name"`
	Revision    int    `json:"revision"`
	Description string `json:"description"`
	Inputs      struct {
		Description string   `json:"description"`
		Min         int      `json:"min"`
		Max         int      `json:"max"`
		MaxBytes    int64    `json:"max_bytes"`
		Types       []string `json:"types"`
	} `json:"inputs"`
	Params  *jsonschema.Schema `json:"params"` // of an object with the parameters
	Outputs []struct {
		Name        string `json:"name"`
		Type        string `json:"type"`
		Description string `json:"description"`
	} `json:"outputs"`
	Workspace bool `json:"workspace,omitempty"` // a job may name one
}

// Done reports whether the job reached a final state.
func (j Job) Done() bool { return j.State == "succeeded" || j.State == "failed" || j.State == "dead" }

// Request is a job to submit.
type Request struct {
	Tool   string         `json:"tool"`
	Params map[string]any `json:"params,omitempty"`
	Inputs []string       `json:"inputs"` // keys returned by Upload
	// Workspace names a folder the job starts with and leaves for the next one,
	// for a tool that keeps them.
	Workspace string `json:"workspace,omitempty"`
}

// Error is a problem the API reported.
type Error struct {
	Status int    `json:"status"`
	Title  string `json:"title"`
	Detail string `json:"detail"`
}

func (e *Error) Error() string {
	return strings.TrimSuffix(fmt.Sprintf("%d %s: %s", e.Status, e.Title, e.Detail), ": ")
}

func (c *Client) http() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

func (c *Client) call(ctx context.Context, method, path string, header http.Header, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(c.Server, "/")+path, body)
	if err != nil {
		return err
	}
	for k, v := range header {
		req.Header[k] = v
	}
	req.Header.Set("Authorization", "Bearer "+c.Key)
	resp, err := c.http().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		e := &Error{Status: resp.StatusCode, Title: http.StatusText(resp.StatusCode)}
		_ = json.NewDecoder(resp.Body).Decode(e) // a proxy may answer without a problem document
		return e
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// Tools lists what the server can do.
func (c *Client) Tools(ctx context.Context) ([]Tool, error) {
	var resp struct{ Tools []Tool }
	return resp.Tools, c.call(ctx, http.MethodGet, "/v1/tools", nil, nil, &resp)
}

// Upload sends files straight to the object store and returns their keys.
func (c *Client) Upload(ctx context.Context, paths ...string) ([]string, error) {
	files := make([]*os.File, len(paths))
	for i, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		files[i] = f
	}
	return c.UploadFiles(ctx, files...)
}

// UploadFiles is Upload for files that are already open.
func (c *Client) UploadFiles(ctx context.Context, files ...*os.File) ([]string, error) {
	if len(files) == 0 {
		return nil, nil
	}
	var resp struct {
		Uploads []struct {
			Key    string `json:"key"`
			URL    string `json:"url"`
			Method string `json:"method"`
		} `json:"uploads"`
	}
	if err := c.call(ctx, http.MethodPost, "/v1/uploads", nil, map[string]int{"count": len(files)}, &resp); err != nil {
		return nil, err
	}
	if len(resp.Uploads) != len(files) {
		return nil, fmt.Errorf("asked for %d uploads, got %d", len(files), len(resp.Uploads))
	}
	keys := make([]string, len(files))
	for i, f := range files {
		if err := c.put(ctx, resp.Uploads[i].Method, resp.Uploads[i].URL, f); err != nil {
			return nil, fmt.Errorf("upload %s: %w", f.Name(), err)
		}
		keys[i] = resp.Uploads[i].Key
	}
	return keys, nil
}

func (c *Client) put(ctx context.Context, method, url string, f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, url, io.NopCloser(f)) // the caller closes f
	if err != nil {
		return err
	}
	req.ContentLength = info.Size()
	resp, err := c.http().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("object store answered %s", resp.Status)
	}
	return nil
}

// Submit creates a job. Repeating a call with the same idempotency key and
// request returns the first job; an empty key turns that off.
func (c *Client) Submit(ctx context.Context, idempotencyKey string, r Request) (Job, error) {
	h := http.Header{"Content-Type": {"application/json"}}
	if idempotencyKey != "" {
		h.Set("Idempotency-Key", idempotencyKey)
	}
	var job Job
	return job, c.call(ctx, http.MethodPost, "/v1/jobs", h, r, &job)
}

// Get returns a job.
func (c *Client) Get(ctx context.Context, id string) (Job, error) {
	var job Job
	return job, c.call(ctx, http.MethodGet, "/v1/jobs/"+id, nil, nil, &job)
}

// Wait polls until the job is done. Unavailable servers and rate limits are
// waited out; ctx bounds the whole wait.
func (c *Client) Wait(ctx context.Context, id string, every time.Duration) (Job, error) {
	for {
		job, err := c.Get(ctx, id)
		var apiErr *Error
		switch {
		case err == nil && job.Done():
			return job, nil
		case errors.As(err, &apiErr) && apiErr.Status != http.StatusTooManyRequests && apiErr.Status < 500:
			return job, err
		}
		select {
		case <-ctx.Done():
			return job, errors.Join(ctx.Err(), err)
		case <-time.After(every):
		}
	}
}

// Download writes one of a finished job's files to w.
func (c *Client) Download(ctx context.Context, o Output, w io.Writer) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, o.URL, nil)
	if err != nil {
		return err
	}
	resp, err := c.http().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("object store answered %s", resp.Status)
	}
	_, err = io.Copy(w, resp.Body)
	return err
}

// LogLine is one line of what a job's program wrote.
type LogLine struct {
	ID      int64     `json:"id"`
	Attempt int       `json:"attempt"`
	At      time.Time `json:"at"`
	Text    string    `json:"text"`
}

// Log returns the lines of a job that follow the line after (0 for all), and
// how far the job says it is, in percent.
func (c *Client) Log(ctx context.Context, job string, after int64) ([]LogLine, int, error) {
	var resp struct {
		Lines    []LogLine
		Progress int
	}
	err := c.call(ctx, http.MethodGet, fmt.Sprintf("/v1/jobs/%s/log?after=%d", url.PathEscape(job), after), nil, nil, &resp)
	return resp.Lines, resp.Progress, err
}
