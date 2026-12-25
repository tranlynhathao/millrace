package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/schedule"
	"github.com/tranlynhathao/millrace/internal/store"
)

type scheduleRequest struct {
	Name          string          `json:"name"`
	Cron          string          `json:"cron"`
	Timezone      string          `json:"timezone"`
	Tool          string          `json:"tool"`
	Pipeline      string          `json:"pipeline"`
	Params        json.RawMessage `json:"params"`
	Inputs        []string        `json:"inputs"`
	SkipIfRunning bool            `json:"skip_if_running"`
}

type scheduleView struct {
	store.Schedule
	NextAt   *time.Time     `json:"next_at"` // null while paused
	Upcoming []time.Time    `json:"upcoming,omitempty"`
	Firings  []store.Firing `json:"firings,omitempty"`
}

func viewSchedule(n store.Schedule) scheduleView {
	v := scheduleView{Schedule: n}
	if !n.Paused {
		at := n.NextAt.UTC()
		v.NextAt = &at
	}
	return v
}

var scheduleName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,39}$`)

func (s *Server) createSchedule(w http.ResponseWriter, r *http.Request) {
	var req scheduleRequest
	if !decode(w, r, &req) {
		return
	}
	if req.Timezone == "" {
		req.Timezone = "UTC"
	}
	n := store.Schedule{Name: req.Name, Cron: req.Cron, Timezone: req.Timezone, Tool: req.Tool, Pipeline: req.Pipeline,
		SkipIfRunning: req.SkipIfRunning}
	if !scheduleName.MatchString(req.Name) {
		invalid(w, errors.New("name a schedule with lower-case letters, digits and hyphens, at most 40"))
		return
	}
	if (req.Tool == "") == (req.Pipeline == "") {
		invalid(w, errors.New("a schedule starts either a tool or a pipeline"))
		return
	}
	timetable, err := schedule.Parse(req.Cron, req.Timezone)
	if err != nil {
		invalid(w, err)
		return
	}
	who := principal(r)
	// Checked now as a start by hand would be, and again at every moment.
	if req.Tool != "" {
		spec, err := s.checkJob(r.Context(), who, jobs.Spec{Tool: req.Tool, Params: req.Params, Inputs: req.Inputs})
		if err != nil {
			s.fail(w, err, http.StatusUnprocessableEntity)
			return
		}
		n.Inputs = spec.Inputs
	} else {
		_, _, inputs, err := s.checkRun(r.Context(), who,
			runRequest{Pipeline: req.Pipeline, Params: req.Params, Inputs: req.Inputs})
		if err != nil {
			s.fail(w, err, http.StatusUnprocessableEntity)
			return
		}
		n.Inputs = inputs
	}
	// Kept as given, so that a later revision's defaults apply.
	if n.Params = req.Params; len(n.Params) == 0 || string(n.Params) == "null" {
		n.Params = json.RawMessage("{}")
	}
	n.NextAt = timetable.Next(time.Now())
	made, err := s.Store.CreateSchedule(r.Context(), who, n)
	switch {
	case errors.Is(err, store.ErrExists):
		problem(w, http.StatusConflict, "a schedule of that name exists", "")
	case err != nil:
		s.unavailable(w, err)
	default:
		w.Header().Set("Location", "/v1/schedules/"+made.ID.String())
		writeJSON(w, http.StatusCreated, viewSchedule(made))
	}
}

func (s *Server) listSchedules(w http.ResponseWriter, r *http.Request) {
	found, err := s.Store.Schedules(r.Context(), principal(r).Project.ID, "")
	if err != nil {
		s.unavailable(w, err)
		return
	}
	views := make([]scheduleView, len(found))
	for i, n := range found {
		views[i] = viewSchedule(n)
	}
	writeJSON(w, http.StatusOK, map[string]any{"schedules": views})
}

// findSchedule answers the request and returns false when there is no such
// schedule in the caller's project.
func (s *Server) findSchedule(w http.ResponseWriter, r *http.Request) (store.Schedule, bool) {
	n, err := s.Store.Schedule(r.Context(), principal(r).Project.ID, r.PathValue("id"))
	switch {
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such schedule", "")
	case err != nil:
		s.unavailable(w, err)
	default:
		return n, true
	}
	return n, false
}

// writeSchedule answers with a schedule, the moments to come and what the past
// ones did.
func (s *Server) writeSchedule(w http.ResponseWriter, r *http.Request, n store.Schedule) {
	v := viewSchedule(n)
	var err error
	if v.Firings, err = s.Store.Firings(r.Context(), n.ID, page(r)); err != nil {
		s.unavailable(w, err)
		return
	}
	if timetable, err := schedule.Parse(n.Cron, n.Timezone); err == nil && !n.Paused {
		v.Upcoming = timetable.Upcoming(n.NextAt.Add(-time.Second), 5)
	}
	writeJSON(w, http.StatusOK, v)
}

func (s *Server) getSchedule(w http.ResponseWriter, r *http.Request) {
	if n, ok := s.findSchedule(w, r); ok {
		s.writeSchedule(w, r, n)
	}
}

// ownSchedule lets the key that made a schedule change it, and an admin's key
// change any.
func (s *Server) ownSchedule(w http.ResponseWriter, r *http.Request) (store.Schedule, bool) {
	n, ok := s.findSchedule(w, r)
	if ok && n.Owner != principal(r).Key.ID && !principal(r).Can(access.Admin) {
		problem(w, http.StatusForbidden, "not allowed", "another key made this schedule; changing it needs the scope admin")
		return n, false
	}
	return n, ok
}

// changed answers a change to a schedule with the schedule as it is then.
func (s *Server) changed(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such schedule", "")
	case err != nil:
		s.unavailable(w, err)
	default:
		if n, ok := s.findSchedule(w, r); ok {
			s.writeSchedule(w, r, n)
		}
	}
}

func (s *Server) pauseSchedule(w http.ResponseWriter, r *http.Request) {
	if n, ok := s.ownSchedule(w, r); ok {
		who := principal(r)
		s.changed(w, r, s.Store.PauseSchedule(r.Context(), store.Actor(who.Key), who.Project.ID, n.ID))
	}
}

func (s *Server) resumeSchedule(w http.ResponseWriter, r *http.Request) {
	n, ok := s.ownSchedule(w, r)
	if !ok {
		return
	}
	timetable, err := schedule.Parse(n.Cron, n.Timezone)
	if err != nil {
		invalid(w, err)
		return
	}
	who := principal(r)
	s.changed(w, r, s.Store.ResumeSchedule(r.Context(), store.Actor(who.Key), who.Project.ID, n.ID, timetable.Next(time.Now())))
}

func (s *Server) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	n, ok := s.ownSchedule(w, r)
	if !ok {
		return
	}
	who := principal(r)
	err := s.Store.DeleteSchedule(r.Context(), store.Actor(who.Key), who.Project.ID, n.ID)
	switch {
	case errors.Is(err, store.ErrNotFound):
		problem(w, http.StatusNotFound, "no such schedule", "")
	case err != nil:
		s.unavailable(w, err)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

// RunSchedules starts what is due, until ctx ends. Every replica of the API
// runs it; the database gives each moment to one of them.
func (s *Server) RunSchedules(ctx context.Context, poll time.Duration) {
	schedule.Loop(ctx, poll, func(ctx context.Context, skip []uuid.UUID) (uuid.UUID, bool, error) {
		ctx, span := obs.Tracer.Start(ctx, "schedule")
		defer span.End()
		headers := map[string]string{}
		obs.Inject(ctx, headers)
		id, fired, err := s.Store.FireDue(ctx, s.MaxAttempts, headers, skip)
		if fired != nil {
			obs.ScheduleFirings.WithLabelValues(fired.Outcome).Inc()
			s.Log.Info("schedule fired", "schedule", id, "due", fired.DueAt, "outcome", fired.Outcome,
				"missed", fired.Missed, "reason", fired.Message)
		}
		return id, fired != nil, err
	}, func(id uuid.UUID, err error) { s.Log.Warn("schedule", "schedule", id, "err", err) })
}
