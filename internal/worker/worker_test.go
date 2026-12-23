package worker

import (
	"testing"
	"time"
)

func TestPublicMessageHidesTheCause(t *testing.T) {
	for kind, want := range map[string]string{
		"timeout":       "stitching took too long",
		"transient":     "a temporary problem on the server",
		"engine_killed": "a temporary problem on the server",
	} {
		if got := publicMessage(kind); got != want {
			t.Errorf("%s: got %q, want %q", kind, got, want)
		}
	}
}

func TestBackoffStaysWithinItsBounds(t *testing.T) {
	for attempt := range 100 {
		if d := backoff(attempt); d < 500*time.Millisecond || d > time.Minute+500*time.Millisecond {
			t.Fatalf("attempt %d waits %s", attempt, d)
		}
	}
}
