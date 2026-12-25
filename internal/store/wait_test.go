package store_test

import (
	"testing"
	"time"

	"github.com/tranlynhathao/millrace/internal/access"
)

// A queued job can be told what it waits for.
func TestWhatAJobWaitsFor(t *testing.T) {
	f := open(t)
	a := f.project("alpha", access.Limits{RunningJobs: 1})
	f.submit(a, "copy", 3)
	running, _, _ := f.next("copy")
	rows, err := f.st.ListJobs(t.Context(), a.Project.ID, "queued", "", 10)
	if err != nil || len(rows) != 2 {
		t.Fatal(len(rows), err)
	}
	newest := rows[0]
	w, err := f.st.WaitOf(t.Context(), newest.ID)
	if err != nil || !w.ProjectFull || w.KeyFull || w.Idle || w.Ahead != 1 || w.Pause != 0 {
		t.Fatalf("%+v %v", w, err)
	}
	// What other projects run is not told.
	b := f.project("beta", access.Limits{})
	f.submit(b, "copy", 1)
	theirs, err := f.st.ListJobs(t.Context(), b.Project.ID, "queued", "", 1)
	if err != nil || len(theirs) != 1 {
		t.Fatal(len(theirs), err)
	}
	if w, err := f.st.WaitOf(t.Context(), theirs[0].ID); err != nil || !w.Idle || w.Ahead != 0 {
		t.Fatalf("beta is told of alpha's job: %+v %v", w, err)
	}
	if _, _, err := f.st.Fail(t.Context(), running.ID, running.Epoch, false, "transient", "no", time.Minute); err != nil {
		t.Fatal(err)
	}
	if w, err = f.st.WaitOf(t.Context(), running.ID); err != nil || w.ProjectFull || !w.Idle || w.Pause < 50*time.Second {
		t.Fatalf("%+v %v", w, err)
	}
}
