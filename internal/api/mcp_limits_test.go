package api_test

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestWaitingCallsAreBounded(t *testing.T) {
	s := start(t)
	s.api.MaxWaiting = 1
	k := s.project("alpha", `{}`)
	progress := make(chan string, 4)
	first := s.mustAgent(k.Secret, progress)
	go func() {
		ask(t, first, "copy", map[string]any{"files": []any{map[string]any{"text": "a"}}, "wait_seconds": 600})
	}()
	select {
	case <-progress:
	case <-time.After(10 * time.Second):
		t.Fatal("the first call does not wait")
	}
	began := time.Now()
	_, text, _ := ask(t, s.mustAgent(k.Secret, nil), "copy",
		map[string]any{"files": []any{map[string]any{"text": "b"}}, "wait_seconds": 600})
	if time.Since(began) > 5*time.Second || !strings.Contains(text, "too many calls are waiting") {
		t.Errorf("a second waiting call answered %s after %s", text, time.Since(began))
	}
	s.api.Stop() // lets the first call return

	batch := ` [{"jsonrpc":"2.0","id":1,"method":"tools/list"}]`
	s.want(http.StatusBadRequest, nil, k.Secret, "POST", "/mcp", batch,
		"Content-Type", "application/json", "Accept", "application/json, text/event-stream")
}
