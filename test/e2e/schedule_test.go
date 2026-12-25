//go:build e2e

package e2e

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
)

// The running service starts a job by the clock, and only one for each moment
// however many replicas of the API watch it: the cluster has two.
func TestScheduleStartsAJobByTheClock(t *testing.T) {
	ctx := within(t, 4*time.Minute)
	keys, err := api.Upload(ctx, filepath.Join("..", "data", "mill.pdf"))
	if err != nil {
		t.Fatal(err)
	}
	name := "e2e-" + uuid.NewString()[:8]
	if _, err := api.CreateSchedule(ctx, client.NewSchedule{Name: name, Cron: "* * * * *", Tool: "pdf-text",
		Inputs: keys, SkipIfRunning: true}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := api.DeleteSchedule(t.Context(), name); err != nil && t.Context().Err() == nil {
			t.Error(err)
		}
	})
	var got client.Schedule
	for len(got.Firings) == 0 || got.Firings[0].State != "succeeded" {
		select {
		case <-ctx.Done():
			t.Fatalf("no job of the schedule succeeded: %+v", got.Firings)
		case <-time.After(2 * time.Second):
		}
		if got, err = api.Schedule(ctx, name); err != nil {
			t.Fatal(err)
		}
	}
	moments := map[time.Time]bool{}
	jobs := map[string]bool{}
	for _, f := range got.Firings {
		if f.DueAt.Second() != 0 || moments[f.DueAt] || (f.Job != "" && jobs[f.Job]) {
			t.Errorf("a moment or a job appears twice: %+v", got.Firings)
		}
		moments[f.DueAt], jobs[f.Job] = true, true
	}
	if err := api.PauseSchedule(ctx, name); err != nil {
		t.Fatal(err)
	}
	if got, err = api.Schedule(ctx, name); err != nil || !got.Paused || got.NextAt != nil {
		t.Fatalf("after pausing: %+v, %v", got, err)
	}
}
