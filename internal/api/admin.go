package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/store"
)

func (s *Server) me(w http.ResponseWriter, r *http.Request) {
	who := principal(r)
	writeJSON(w, http.StatusOK, map[string]any{"project": who.Project, "key": who.Key})
}

// keyRequest is a key to be made.
type keyRequest struct {
	Name   string         `json:"name"`
	Scopes []access.Scope `json:"scopes"`
	Limits access.Limits  `json:"limits"`
	// ExpiresIn is a duration such as 720h; empty is a key that does not expire.
	ExpiresIn string `json:"expires_in"`
}

func decode(w http.ResponseWriter, r *http.Request, into any) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		problem(w, http.StatusBadRequest, "unreadable body", err.Error())
		return false
	}
	return true
}

func invalid(w http.ResponseWriter, err error) {
	problem(w, http.StatusUnprocessableEntity, "invalid request", err.Error())
}

// newKey makes a key in a project and answers with it, the only time it is
// ever shown.
func (s *Server) newKey(w http.ResponseWriter, r *http.Request, actor string, project uuid.UUID) {
	var req keyRequest
	if !decode(w, r, &req) {
		return
	}
	scopes, err := access.CheckScopes(req.Scopes)
	err = errors.Join(err, req.Limits.Check())
	if req.Name == "" || len(req.Name) > 80 {
		err = errors.Join(err, errors.New("name a key with 1 to 80 characters"))
	}
	key := access.Key{Name: req.Name, Scopes: scopes, Limits: req.Limits}
	if req.ExpiresIn != "" {
		d, bad := time.ParseDuration(req.ExpiresIn)
		if bad != nil || d <= 0 {
			err = errors.Join(err, errors.New("expires_in is a duration above zero, such as 720h"))
		}
		at := time.Now().Add(d).UTC()
		key.ExpiresAt = &at
	}
	if err != nil {
		invalid(w, err)
		return
	}
	secret := access.NewKey()
	key, err = s.Store.CreateKey(r.Context(), actor, project, secret, key)
	if err != nil {
		s.unavailable(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"secret": secret, "key": key})
}

func (s *Server) createKey(w http.ResponseWriter, r *http.Request) {
	who := principal(r)
	s.newKey(w, r, store.Actor(who.Key), who.Project.ID)
}

func (s *Server) listKeys(w http.ResponseWriter, r *http.Request) {
	keys, err := s.Store.Keys(r.Context(), principal(r).Project.ID)
	if err != nil {
		s.unavailable(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"keys": keys})
}

func (s *Server) revokeKey(w http.ResponseWriter, r *http.Request) {
	who := principal(r)
	id, err := uuid.Parse(r.PathValue("id"))
	if err == nil {
		err = s.Store.RevokeKey(r.Context(), store.Actor(who.Key), who.Project.ID, id)
	} else {
		err = store.ErrNotFound
	}
	switch {
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such key", "")
	case err != nil:
		s.unavailable(w, err)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

// page reads ?limit= within 1 to 200.
func page(r *http.Request) int {
	n, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil {
		return 50
	}
	return min(max(n, 1), 200)
}

func (s *Server) auditLog(w http.ResponseWriter, r *http.Request) {
	before, _ := strconv.ParseInt(r.URL.Query().Get("before"), 10, 64) // 0, the newest, when unreadable
	events, err := s.Store.Events(r.Context(), principal(r).Project.ID, max(before, 0), page(r))
	if err != nil {
		s.unavailable(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	found, err := s.Store.ListJobs(r.Context(), principal(r).Project.ID, q.Get("state"), q.Get("tool"), page(r))
	if err != nil {
		s.unavailable(w, err)
		return
	}
	views := make([]jobView, len(found))
	for i, job := range found {
		views[i] = jobView{Job: job} // ask for one job to get links to its files
		for _, o := range job.Outputs {
			views[i].Outputs = append(views[i].Outputs, outputView{Name: o.Name, Type: o.Type, Bytes: o.Bytes})
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": views})
}

func (s *Server) createProject(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name   string        `json:"name"`
		Limits access.Limits `json:"limits"`
	}
	if !decode(w, r, &req) {
		return
	}
	if err := errors.Join(access.CheckName(req.Name), req.Limits.Check()); err != nil {
		invalid(w, err)
		return
	}
	p, err := s.Store.CreateProject(r.Context(), store.Operator, req.Name, req.Limits)
	switch {
	case errors.Is(err, store.ErrExists):
		problem(w, http.StatusConflict, "the project exists", "")
	case err != nil:
		s.unavailable(w, err)
	default:
		writeJSON(w, http.StatusCreated, p)
	}
}

func (s *Server) listProjects(w http.ResponseWriter, r *http.Request) {
	projects, err := s.Store.Projects(r.Context(), "")
	if err != nil {
		s.unavailable(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"projects": projects})
}

func (s *Server) setLimits(w http.ResponseWriter, r *http.Request) {
	var limits access.Limits
	if !decode(w, r, &limits) {
		return
	}
	if err := limits.Check(); err != nil {
		invalid(w, err)
		return
	}
	p, err := s.Store.SetLimits(r.Context(), store.Operator, r.PathValue("project"), limits)
	switch {
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such project", "")
	case err != nil:
		s.unavailable(w, err)
	default:
		writeJSON(w, http.StatusOK, p)
	}
}

func (s *Server) createProjectKey(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("project")
	found, err := s.Store.Projects(r.Context(), "")
	if err != nil {
		s.unavailable(w, err)
		return
	}
	i := slices.IndexFunc(found, func(p access.Project) bool { return p.Name == name })
	if i < 0 {
		problem(w, http.StatusNotFound, "no such project", "")
		return
	}
	s.newKey(w, r, store.Operator, found[i].ID)
}
