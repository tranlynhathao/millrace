package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"time"
)

// NewSchedule is a tool or a pipeline to be started by the clock: exactly one
// of Tool and Pipeline is set.
type NewSchedule struct {
	Name string `json:"name"`
	// Cron is five fields, or @hourly, @daily, @weekly, @monthly or @yearly,
	// read in Timezone, an IANA name; empty is UTC.
	Cron     string         `json:"cron"`
	Timezone string         `json:"timezone,omitempty"`
	Tool     string         `json:"tool,omitempty"`
	Pipeline string         `json:"pipeline,omitempty"`
	Params   map[string]any `json:"params,omitempty"`
	Inputs   []string       `json:"inputs,omitempty"`
	// SkipIfRunning leaves a moment out while the start before it has not ended.
	SkipIfRunning bool `json:"skip_if_running,omitempty"`
}

// Schedule is a schedule as the server keeps it.
type Schedule struct {
	ID            string          `json:"id"`
	Name          string          `json:"name"`
	Cron          string          `json:"cron"`
	Timezone      string          `json:"timezone"`
	Tool          string          `json:"tool,omitempty"`
	Pipeline      string          `json:"pipeline,omitempty"`
	Params        json.RawMessage `json:"params"`
	Inputs        []string        `json:"inputs"`
	SkipIfRunning bool            `json:"skip_if_running"`
	Paused        bool            `json:"paused"`
	NextAt        *time.Time      `json:"next_at"`
	CreatedAt     time.Time       `json:"created_at"`
	OwnerName     string          `json:"owner_name"`
	Last          *Firing         `json:"last,omitempty"`
	// Upcoming and Firings come with a schedule asked for on its own.
	Upcoming []time.Time `json:"upcoming,omitempty"`
	Firings  []Firing    `json:"firings,omitempty"`
}

// Firing is what happened when a schedule was due.
type Firing struct {
	DueAt   time.Time `json:"due_at"`
	At      time.Time `json:"at"`
	Missed  int       `json:"missed,omitempty"`
	Outcome string    `json:"outcome"` // started, skipped or failed
	Job     string    `json:"job,omitempty"`
	Run     string    `json:"run,omitempty"`
	State   string    `json:"state,omitempty"`
	Message string    `json:"message,omitempty"`
}

// CreateSchedule makes a schedule in the key's project.
func (c *Client) CreateSchedule(ctx context.Context, n NewSchedule) (Schedule, error) {
	var out Schedule
	return out, c.call(ctx, http.MethodPost, "/v1/schedules", nil, n, &out)
}

// Schedules lists the project's schedules.
func (c *Client) Schedules(ctx context.Context) ([]Schedule, error) {
	var out struct {
		Schedules []Schedule `json:"schedules"`
	}
	return out.Schedules, c.call(ctx, http.MethodGet, "/v1/schedules", nil, nil, &out)
}

// Schedule returns one schedule, by id or name, with what it did and will do.
func (c *Client) Schedule(ctx context.Context, ref string) (Schedule, error) {
	var out Schedule
	return out, c.call(ctx, http.MethodGet, "/v1/schedules/"+url.PathEscape(ref), nil, nil, &out)
}

// PauseSchedule stops a schedule from starting anything.
func (c *Client) PauseSchedule(ctx context.Context, ref string) error {
	return c.call(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(ref)+"/pause", nil, nil, nil)
}

// ResumeSchedule lets a paused schedule start things again, from now on.
func (c *Client) ResumeSchedule(ctx context.Context, ref string) error {
	return c.call(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(ref)+"/resume", nil, nil, nil)
}

// DeleteSchedule removes a schedule; what it started stays.
func (c *Client) DeleteSchedule(ctx context.Context, ref string) error {
	return c.call(ctx, http.MethodDelete, "/v1/schedules/"+url.PathEscape(ref), nil, nil, nil)
}
