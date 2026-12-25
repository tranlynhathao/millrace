package api_test

import (
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/jobs"
)

// A job's log is written by the attempt that holds it and read by its project.
func TestJobLog(t *testing.T) {
	s := start(t)
	a, b := s.project("alpha", `{}`), s.project("beta", `{}`)
	var created struct{ ID uuid.UUID }
	s.want(http.StatusAccepted, &created, a.Secret, "POST", "/v1/jobs", job("copy", s.upload(a)))
	held, claimed, err := s.store.Claim(t.Context(), created.ID, "w1", 1, time.Minute)
	if err != nil || !claimed {
		t.Fatal(claimed, err)
	}
	if err := s.store.AppendLog(t.Context(), held.ID, held.Epoch, []string{"one", "two"}, 40); err != nil {
		t.Fatal(err)
	}
	// An attempt that no longer holds the job writes nothing.
	if err := s.store.AppendLog(t.Context(), held.ID, held.Epoch-1, []string{"stale"}, 90); err != nil {
		t.Fatal(err)
	}
	var got struct {
		Lines    []jobs.LogLine
		Progress int
	}
	path := "/v1/jobs/" + created.ID.String() + "/log"
	s.want(http.StatusOK, &got, a.Secret, "GET", path, "")
	if got.Progress != 40 || len(got.Lines) != 2 || got.Lines[0].Text != "one" || got.Lines[1].Attempt != 1 {
		t.Fatalf("%+v", got)
	}
	after := got.Lines[0].ID
	s.want(http.StatusOK, &got, a.Secret, "GET", path+"?after="+strconv.FormatInt(after, 10), "")
	if len(got.Lines) != 1 || got.Lines[0].Text != "two" {
		t.Fatalf("after the first line: %+v", got.Lines)
	}
	s.want(http.StatusNotFound, nil, b.Secret, "GET", path, "")
}
