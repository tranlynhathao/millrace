package api

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The page needs no key, and nothing it loads may come from elsewhere.
func TestConsole(t *testing.T) {
	h := (&Server{Log: slog.New(slog.DiscardHandler)}).Handler()
	for path, holds := range map[string]string{
		"/console/":        "Millrace console",
		"/console/app.js":  "/v1/jobs",
		"/console/app.css": "Familjen Grotesk",
		"/console/run.js":  "/v1/uploads",
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), holds) {
			t.Errorf("%s: %d", path, w.Code)
		}
		if csp := w.Header().Get("Content-Security-Policy"); !strings.HasPrefix(csp, "default-src 'self';") {
			t.Errorf("%s: policy %q", path, csp)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if w.Code != http.StatusFound || w.Header().Get("Location") != "/console/" {
		t.Errorf("/: %d to %q", w.Code, w.Header().Get("Location"))
	}
}
