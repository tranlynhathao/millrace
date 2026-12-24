package client

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Limits bound what a project or a key may use; 0 is no limit of its own.
type Limits struct {
	RequestsPerSecond float64 `json:"requests_per_second,omitempty"`
	RunningJobs       int     `json:"running_jobs,omitempty"`
	JobsPerDay        int     `json:"jobs_per_day,omitempty"`
}

// Project is a tenant: its jobs, files and keys are its own.
type Project struct {
	Name      string    `json:"name"`
	Limits    Limits    `json:"limits"`
	CreatedAt time.Time `json:"created_at"`
}

// Key is what the server keeps of an API key.
type Key struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	Prefix    string     `json:"prefix"`
	Scopes    []string   `json:"scopes"`
	Limits    Limits     `json:"limits"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at"`
	RevokedAt *time.Time `json:"revoked_at"`
}

// NewKey is a key to be made. ExpiresIn is a duration such as 720h.
type NewKey struct {
	Name      string   `json:"name"`
	Scopes    []string `json:"scopes"`
	Limits    Limits   `json:"limits"`
	ExpiresIn string   `json:"expires_in,omitempty"`
}

// CreatedKey carries the secret, which the server never shows again.
type CreatedKey struct {
	Secret string `json:"secret"`
	Key    Key    `json:"key"`
}

// Event is one line of a project's audit log.
type Event struct {
	ID     int64          `json:"id"`
	At     time.Time      `json:"at"`
	Actor  string         `json:"actor"`
	Action string         `json:"action"`
	Target string         `json:"target"`
	Detail map[string]any `json:"detail"`
}

var jsonBody = http.Header{"Content-Type": {"application/json"}}

// Projects lists every project. It needs the operator's key.
func (c *Client) Projects(ctx context.Context) ([]Project, error) {
	var resp struct{ Projects []Project }
	return resp.Projects, c.call(ctx, http.MethodGet, "/v1/projects", nil, nil, &resp)
}

// CreateProject makes a project. It needs the operator's key.
func (c *Client) CreateProject(ctx context.Context, name string, limits Limits) (Project, error) {
	var p Project
	return p, c.call(ctx, http.MethodPost, "/v1/projects", jsonBody, map[string]any{"name": name, "limits": limits}, &p)
}

// SetLimits replaces a project's limits. It needs the operator's key.
func (c *Client) SetLimits(ctx context.Context, project string, limits Limits) (Project, error) {
	var p Project
	return p, c.call(ctx, http.MethodPut, "/v1/projects/"+url.PathEscape(project)+"/limits", jsonBody, limits, &p)
}

// CreateKey makes a key in the caller's own project, or, with the operator's
// key, in the one named.
func (c *Client) CreateKey(ctx context.Context, project string, k NewKey) (CreatedKey, error) {
	path := "/v1/keys"
	if project != "" {
		path = "/v1/projects/" + url.PathEscape(project) + "/keys"
	}
	var out CreatedKey
	return out, c.call(ctx, http.MethodPost, path, jsonBody, k, &out)
}

// Keys lists the keys of the caller's project.
func (c *Client) Keys(ctx context.Context) ([]Key, error) {
	var resp struct{ Keys []Key }
	return resp.Keys, c.call(ctx, http.MethodGet, "/v1/keys", nil, nil, &resp)
}

// RevokeKey ends a key of the caller's project.
func (c *Client) RevokeKey(ctx context.Context, id string) error {
	return c.call(ctx, http.MethodDelete, "/v1/keys/"+url.PathEscape(id), nil, nil, nil)
}

// Audit returns the newest lines of the project's audit log, newest first,
// from before the given id, or from the end when it is 0.
func (c *Client) Audit(ctx context.Context, before int64, limit int) ([]Event, error) {
	var resp struct{ Events []Event }
	q := url.Values{"before": {strconv.FormatInt(before, 10)}, "limit": {strconv.Itoa(limit)}}
	return resp.Events, c.call(ctx, http.MethodGet, "/v1/audit?"+q.Encode(), nil, nil, &resp)
}

// Jobs lists the project's newest jobs, of one state or tool when named.
// Their outputs have no URL: get a job for those.
func (c *Client) Jobs(ctx context.Context, state, tool string, limit int) ([]Job, error) {
	var resp struct{ Jobs []Job }
	q := url.Values{"state": {state}, "tool": {tool}, "limit": {strconv.Itoa(limit)}}
	return resp.Jobs, c.call(ctx, http.MethodGet, "/v1/jobs?"+q.Encode(), nil, nil, &resp)
}
