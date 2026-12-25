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
	if _, _, err := f.st.Fail(t.Context(), running.ID, running.Epoch, false, "transient", "no", time.Minute); err != nil {
		t.Fatal(err)
	}
	if w, err = f.st.WaitOf(t.Context(), running.ID); err != nil || w.ProjectFull || !w.Idle || w.Pause < 50*time.Second {
		t.Fatalf("%+v %v", w, err)
	}
}
