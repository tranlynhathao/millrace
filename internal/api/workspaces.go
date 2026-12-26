package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/workspace"
)

// workspaceView is what clients read about a workspace.
type workspaceView struct {
	store.Workspace
	ExpiresAt time.Time `json:"expires_at"` // unless a job uses it before
	Download  string    `json:"download,omitempty"`
}

func (s *Server) viewWorkspace(w store.Workspace) workspaceView {
	return workspaceView{Workspace: w, ExpiresAt: w.UsedAt.Add(s.WorkspaceTTL)}
}

func (s *Server) listWorkspaces(w http.ResponseWriter, r *http.Request) {
	found, err := s.Store.Workspaces(r.Context(), principal(r).Project.ID)
	if err != nil {
		s.unavailable(w, err)
		return
	}
	views := make([]workspaceView, len(found))
	for i, f := range found {
		views[i] = s.viewWorkspace(f)
	}
	writeJSON(w, http.StatusOK, map[string]any{"workspaces": views})
}

// getWorkspace describes one workspace and gives a link to its newest version,
// a tar.gz.
func (s *Server) getWorkspace(w http.ResponseWriter, r *http.Request) {
	found, err := s.Store.GetWorkspace(r.Context(), principal(r).Project.ID, r.PathValue("name"))
	if errors.Is(err, store.ErrNotFound) {
		problem(w, http.StatusNotFound, "no such workspace", "")
		return
	}
	if err != nil {
		s.unavailable(w, err)
		return
	}
	view := s.viewWorkspace(found)
	if found.Object != "" {
		u, err := s.Blob.PresignGet(r.Context(), found.Object, s.ResultTTL)
		if err != nil {
			s.unavailable(w, err)
			return
		}
		view.Download = u.String()
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) deleteWorkspace(w http.ResponseWriter, r *http.Request) {
	who := principal(r)
	object, err := s.Store.DeleteWorkspace(r.Context(), store.Actor(who.Key), who.Project.ID, r.PathValue("name"))
	switch {
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such workspace", "")
		return
	case errors.Is(err, store.ErrWorkspaceInUse):
		problem(w, http.StatusConflict, "the workspace is in use", err.Error())
		return
	case err != nil:
		s.unavailable(w, err)
		return
	}
	if object != "" {
		if err := s.Blob.Delete(r.Context(), object); err != nil {
			s.Log.Warn("remove a workspace object", "object", object, "err", err)
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

// checkWorkspace refuses a job that names a workspace its tool cannot keep.
func checkWorkspace(name string, keeps bool) error {
	switch {
	case name == "":
		return nil
	case !keeps:
		return &refusal{title: "invalid job", detail: "this tool keeps no workspace"}
	case !workspace.Name.MatchString(name):
		return &refusal{title: "invalid job", detail: "a workspace's name matches " + workspace.Name.String()}
	}
	return nil
}

// RunWorkspaces removes those no job has used for the TTL, until ctx ends. Any
// replica may do it: a workspace is removed by one of them.
func (s *Server) RunWorkspaces(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		objects, err := s.Store.ExpireWorkspaces(ctx, s.WorkspaceTTL)
		if err != nil && ctx.Err() == nil {
			s.Log.Warn("expire workspaces", "err", err)
		}
		for _, object := range objects {
			if object == "" {
				continue
			}
			if err := s.Blob.Delete(ctx, object); err != nil {
				s.Log.Warn("remove a workspace object", "object", object, "err", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
