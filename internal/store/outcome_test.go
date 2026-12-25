package store_test

import (
	"testing"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/store"
)

// The end of an attempt's log is written with its outcome, and only by the
// attempt that holds the claim.
func TestTheLastLinesGoWithTheOutcome(t *testing.T) {
	f := open(t)
	a := f.project("alpha", access.Limits{})
	f.submit(a, "copy", 1)
	job, _, _ := f.next("copy")
	tail := &store.Tail{Lines: []string{"first", "second"}, Progress: 100}

	if ok, err := f.st.Succeed(f.t.Context(), job.ID, job.Epoch+1, store.Done{Result: []byte("{}"), Last: tail}); err != nil || ok {
		t.Fatalf("an attempt without the claim recorded an outcome: %v %v", ok, err)
	}
	if lines, _, err := f.st.JobLog(t.Context(), a.Project.ID, job.ID, 0, 10); err != nil || len(lines) != 0 {
		t.Fatalf("and wrote to the log: %v %v", lines, err)
	}
	if state, ok, err := f.st.Fail(t.Context(), job.ID, job.Epoch, false, "transient", "no", 0,
		&store.Tail{Lines: []string{"attempt failed"}, Progress: 40}); err != nil || !ok || state != jobs.Queued {
		t.Fatal(state, ok, err)
	}
	job, _, _ = f.next("copy")
	if ok, err := f.st.Succeed(t.Context(), job.ID, job.Epoch, store.Done{Result: []byte("{}"), Last: tail}); err != nil || !ok {
		t.Fatal(ok, err)
	}
	lines, progress, err := f.st.JobLog(t.Context(), a.Project.ID, job.ID, 0, 10)
	if err != nil || len(lines) != 3 || progress != 100 {
		t.Fatalf("log %v at %d%%: %v", lines, progress, err)
	}
	for i, want := range []string{"attempt failed", "first", "second"} {
		if lines[i].Text != want {
			t.Fatalf("line %d is %q, want %q", i, lines[i].Text, want)
		}
	}
	if lines[0].Attempt != 1 || lines[2].Attempt != 2 {
		t.Fatalf("attempts %d and %d", lines[0].Attempt, lines[2].Attempt)
	}
}
