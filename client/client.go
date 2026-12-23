// Package client is a Go client for the seam-cloud API.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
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
	State       string          `json:"state"`
	Class       string          `json:"class"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	Worker      string          `json:"worker"`
	Result      json.RawMessage `json:"result"`
	ResultURL   string          `json:"result_url"`
	ErrorKind   string          `json:"error_kind"`
	Error       string          `json:"error"`
	CreatedAt   time.Time       `json:"created_at"`
	StartedAt   *time.Time      `json:"started_at"`
	FinishedAt  *time.Time      `json:"finished_at"`
}

// Done reports whether the job reached a final state.
func (j Job) Done() bool { return j.State == "succeeded" || j.State == "failed" || j.State == "dead" }

// Request is a job to submit.
type Request struct {
	Inputs  []string `json:"inputs"` // keys returned by Upload
	Version int      `json:"version"`
	Mode    string   `json:"mode,omitempty"`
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
	return json.NewDecoder(resp.Body).Decode(out)
}

// Upload sends files straight to the object store and returns their keys.
func (c *Client) Upload(ctx context.Context, paths ...string) ([]string, error) {
	var resp struct {
		Uploads []struct {
			Key    string `json:"key"`
			URL    string `json:"url"`
			Method string `json:"method"`
		} `json:"uploads"`
	}
	if err := c.call(ctx, http.MethodPost, "/v1/uploads", nil, map[string]int{"count": len(paths)}, &resp); err != nil {
		return nil, err
	}
	if len(resp.Uploads) != len(paths) {
		return nil, fmt.Errorf("asked for %d uploads, got %d", len(paths), len(resp.Uploads))
	}
	keys := make([]string, len(paths))
	for i, path := range paths {
		if err := c.put(ctx, resp.Uploads[i].Method, resp.Uploads[i].URL, path); err != nil {
			return nil, fmt.Errorf("upload %s: %w", path, err)
		}
		keys[i] = resp.Uploads[i].Key
	}
	return keys, nil
}

func (c *Client) put(ctx context.Context, method, url, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, url, f)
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

// Download writes a finished job's panorama to w.
func (c *Client) Download(ctx context.Context, job Job, w io.Writer) error {
	if job.ResultURL == "" {
		return fmt.Errorf("job %s has no result (%s)", job.ID, job.State)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, job.ResultURL, nil)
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
