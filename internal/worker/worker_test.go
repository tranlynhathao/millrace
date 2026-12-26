package worker

import (
	"errors"
	"testing"

	"github.com/tranlynhathao/millrace/internal/store"
	"time"
)

func TestPublicMessageHidesTheCause(t *testing.T) {
	for kind, want := range map[string]string{
		"timeout":       "the tool took too long",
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

func TestOnlyWhatNothingPointsToIsRemoved(t *testing.T) {
	at := func(object string) store.Workspace { return store.Workspace{Object: object} }
	for name, c := range map[string]struct {
		recorded bool
		now      store.Workspace
		err      error
		want     string
	}{
		"recorded":                 {recorded: true, want: "old"},
		"recorded by a lost reply": {now: at("new"), want: "old"},
		"taken over":               {now: at("old"), want: "new"},
		"the workspace is deleted": {err: store.ErrNotFound, want: "new"},
		"the database is away":     {err: errors.New("away"), want: ""},
	} {
		if got := useless(c.recorded, c.now, c.err, "old", "new"); got != c.want {
			t.Errorf("%s: removes %q, want %q", name, got, c.want)
		}
	}
}
