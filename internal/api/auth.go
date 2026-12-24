package api

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"

	"golang.org/x/time/rate"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/obs"
	"github.com/tranlynhathao/millrace/internal/store"
)

type ctxKey struct{}

func bearer(r *http.Request) string {
	key, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return key
}

// authed lets a request through when its key is good, has the scope (any key
// will do when none is named) and is within its rate.
func (s *Server) authed(scope access.Scope, next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := bearer(r)
		if key == "" || key == r.Header.Get("Authorization") {
			unauthorized(w, "missing API key", "send Authorization: Bearer <key>")
			return
		}
		who, err := s.Store.Authenticate(r.Context(), key)
		if errors.Is(err, store.ErrNotFound) {
			unauthorized(w, "unknown API key", "it may have expired or been revoked")
			return
		}
		if err != nil {
			s.unavailable(w, err)
			return
		}
		if !s.allow(who) {
			obs.RateLimited.Inc()
			w.Header().Set("Retry-After", "1")
			problem(w, http.StatusTooManyRequests, "rate limit exceeded", "")
			return
		}
		if scope != "" && !who.Can(scope) {
			// Behind the rate limit, so a key cannot fill the log at will.
			if err := s.Store.Audit(r.Context(), who.Project.ID, store.Actor(who.Key), "access.denied",
				r.Method+" "+r.URL.Path, map[string]any{"needs": scope}); err != nil {
				s.unavailable(w, err)
				return
			}
			problem(w, http.StatusForbidden, "not allowed", "the key needs the scope "+string(scope))
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, who)))
	})
}

// operator lets through the server's operator, who manages projects and
// nothing inside them: the operator's key reads no job and no file.
func (s *Server) operator(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.OperatorKey == "" || subtle.ConstantTimeCompare(access.Hash(bearer(r)), access.Hash(s.OperatorKey)) != 1 {
			unauthorized(w, "not the operator", "projects are managed with the server's OPERATOR_KEY")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func unauthorized(w http.ResponseWriter, title, detail string) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	problem(w, http.StatusUnauthorized, title, detail)
}

// allow counts a request against the key's rate and its project's.
func (s *Server) allow(who access.Principal) bool {
	mine := who.Key.Limits.RequestsPerSecond
	if mine == 0 {
		mine = s.RatePerSecond
	}
	ok := s.limiter(who.Key.ID.String(), mine).Allow()
	if shared := who.Project.Limits.RequestsPerSecond; ok && shared > 0 {
		ok = s.limiter(who.Project.ID.String(), shared).Allow()
	}
	return ok
}

// limiter returns the bucket of a key or project, at the rate it has now.
func (s *Server) limiter(id string, perSecond float64) *rate.Limiter {
	burst := max(1, int(perSecond*float64(s.Burst)/max(s.RatePerSecond, 1)))
	got, ok := s.limiters.Load(id)
	if !ok {
		got, _ = s.limiters.LoadOrStore(id, rate.NewLimiter(rate.Limit(perSecond), burst))
	}
	lim := got.(*rate.Limiter)
	if lim.Limit() != rate.Limit(perSecond) { // the limit was changed
		lim.SetLimit(rate.Limit(perSecond))
		lim.SetBurst(burst)
	}
	return lim
}

func principal(r *http.Request) access.Principal {
	return r.Context().Value(ctxKey{}).(access.Principal)
}
