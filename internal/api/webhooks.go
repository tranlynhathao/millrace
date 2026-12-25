package api

import (
	"errors"
	"net/http"
	"slices"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/hooks"
	"github.com/tranlynhathao/millrace/internal/store"
)

// maxWebhooks bounds what one event of a project can cost.
const maxWebhooks = 20

func (s *Server) createWebhook(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL    string   `json:"url"`
		Events []string `json:"events"`
	}
	if !decode(w, r, &req) {
		return
	}
	if err := s.Hooks.CheckURL(req.URL); err != nil {
		invalid(w, err)
		return
	}
	if len(req.Events) == 0 || slices.ContainsFunc(req.Events, func(e string) bool { return !slices.Contains(store.Events, e) }) {
		invalid(w, errors.New("events are of: job.succeeded, job.failed, run.succeeded, run.failed"))
		return
	}
	who := principal(r)
	have, err := s.Store.Webhooks(r.Context(), who.Project.ID)
	if err != nil {
		s.unavailable(w, err)
		return
	}
	if len(have) >= maxWebhooks {
		problem(w, http.StatusConflict, "too many webhooks", "delete one first")
		return
	}
	slices.Sort(req.Events)
	secret := hooks.NewSecret()
	hook, err := s.Store.CreateWebhook(r.Context(), store.Actor(who.Key), who.Project.ID, req.URL, secret, slices.Compact(req.Events))
	if err != nil {
		s.unavailable(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"secret": secret, "webhook": hook})
}

func (s *Server) listWebhooks(w http.ResponseWriter, r *http.Request) {
	found, err := s.Store.Webhooks(r.Context(), principal(r).Project.ID)
	if err != nil {
		s.unavailable(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"webhooks": found})
}

func (s *Server) deleteWebhook(w http.ResponseWriter, r *http.Request) {
	who := principal(r)
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		err = store.ErrNotFound
	} else {
		err = s.Store.DeleteWebhook(r.Context(), store.Actor(who.Key), who.Project.ID, id)
	}
	switch {
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such webhook", "")
	case err != nil:
		s.unavailable(w, err)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) listDeliveries(w http.ResponseWriter, r *http.Request) {
	id, _ := uuid.Parse(r.PathValue("id")) // an unreadable id has no deliveries
	found, err := s.Store.Deliveries(r.Context(), principal(r).Project.ID, id, page(r))
	if err != nil {
		s.unavailable(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deliveries": found})
}
