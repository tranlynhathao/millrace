package client

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"time"
)

// Workspace is a folder the project's jobs keep between them.
type Workspace struct {
	Name      string          `json:"name"`
	Version   int64           `json:"version"` // grows with every job that saved it
	Bytes     int64           `json:"bytes"`
	Files     []WorkspaceFile `json:"files,omitempty"`
	Waiting   int             `json:"jobs_waiting"` // jobs of it queued or running
	UsedAt    time.Time       `json:"used_at"`
	ExpiresAt time.Time       `json:"expires_at"`
	// URL is where the newest version is, a tar.gz; empty before the first.
	URL string `json:"download,omitempty"`
}

// WorkspaceFile is one of its files.
type WorkspaceFile struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
}

// Workspaces lists the project's workspaces, without their files.
func (c *Client) Workspaces(ctx context.Context) ([]Workspace, error) {
	var out struct {
		Workspaces []Workspace `json:"workspaces"`
	}
	return out.Workspaces, c.call(ctx, http.MethodGet, "/v1/workspaces", nil, nil, &out)
}

// Workspace returns one with its files and a link to them.
func (c *Client) Workspace(ctx context.Context, name string) (Workspace, error) {
	var w Workspace
	return w, c.call(ctx, http.MethodGet, "/v1/workspaces/"+url.PathEscape(name), nil, nil, &w)
}

// DeleteWorkspace removes a workspace that no unfinished job names.
func (c *Client) DeleteWorkspace(ctx context.Context, name string) error {
	return c.call(ctx, http.MethodDelete, "/v1/workspaces/"+url.PathEscape(name), nil, nil, nil)
}

// DownloadWorkspace writes the newest version of a workspace, a tar.gz, to w.
func (c *Client) DownloadWorkspace(ctx context.Context, found Workspace, w io.Writer) error {
	return c.Download(ctx, Output{URL: found.URL}, w)
}
