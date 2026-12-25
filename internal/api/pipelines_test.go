package api_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/store"
)

const report = `{"name":"report","revision":1,"description":"Two copies, then both into one.",
"inputs":{"description":"A file.","min":1,"max":1,"types":[]},
"steps":[
 {"id":"left","tool":"copy","inputs":["$inputs"],"attempts":1},
 {"id":"right","tool":"copy","inputs":["$inputs.0"]},
 {"id":"after","tool":"copy","inputs":["right/out.txt"]},
 {"id":"join","tool":"join","inputs":["left/out.txt","after/out.txt"]}],
"outputs":["join/out.txt"]}`

type runState struct {
	ID    uuid.UUID
	State string
	Steps []struct {
		ID, State string
		Job       *uuid.UUID
	}
	Outputs []struct{ Name string }
}

func (r runState) states() string {
	var all []string
	for _, s := range r.Steps {
		all = append(all, s.ID+"="+s.State)
	}
	return strings.Join(all, " ")
}

func (r runState) job(step string) uuid.UUID {
	for _, s := range r.Steps {
		if s.ID == step && s.Job != nil {
			return *s.Job
		}
	}
	return uuid.Nil
}

func TestAPipelineRunsStepByStepAndResumes(t *testing.T) {
	s := start(t)
	for _, name := range []string{"copy", "join"} {
		n := map[string]string{"copy": "1", "join": "2"}[name]
		s.register("name: " + name + "\nrevision: 2\ndescription: d\ninputs: {description: f, min: " + n + ", max: " + n +
			", types: []}\noutputs: [{name: out.txt, type: text/plain, description: o}]\nrun: {command: [cp]}\n")
	}
	k := s.project("alpha", `{}`)
	other := s.project("beta", `{}`)
	s.want(http.StatusCreated, nil, k.Secret, "POST", "/v1/pipelines", report)
	s.want(http.StatusUnprocessableEntity, nil, k.Secret, "POST", "/v1/pipelines",
		strings.NewReplacer(`"revision":1`, `"revision":2`, `"join/out.txt"]}`, `"join/none"]}`).Replace(report))
	s.want(http.StatusConflict, nil, k.Secret, "POST", "/v1/pipelines", strings.Replace(report, "Two copies", "Three", 1))

	input := s.upload(k)
	body := `{"pipeline":"report","inputs":["` + input + `"]}`
	var run runState
	s.want(http.StatusAccepted, &run, k.Secret, "POST", "/v1/runs", body, "Idempotency-Key", "r")
	if got := run.states(); got != "left=queued right=queued after=waiting join=waiting" {
		t.Fatalf("a new run is %s", got)
	}
	var again runState
	s.want(http.StatusOK, &again, k.Secret, "POST", "/v1/runs", body, "Idempotency-Key", "r")
	if again.ID != run.ID {
		t.Fatal("the same request made two runs")
	}
	look := func() runState {
		t.Helper()
		var got runState
		s.want(http.StatusOK, &got, k.Secret, "GET", "/v1/runs/"+run.ID.String(), "")
		return got
	}
	claim := func(id uuid.UUID) int64 {
		t.Helper()
		j, ok, err := s.store.Claim(t.Context(), id, "w", 2, time.Minute)
		if err != nil || !ok {
			t.Fatalf("claim: %v %v", ok, err)
		}
		return j.Epoch
	}

	// One side fails for good; the other goes on as far as it can.
	left := run.job("left")
	if _, _, err := s.store.Fail(t.Context(), left, claim(left), false, "tool_error", "broke", 0); err != nil {
		t.Fatal(err)
	}
	s.finish(run.job("right"), "r")
	s.finish(look().job("after"), "a")
	failed := look()
	if failed.State != "failed" || failed.states() != "left=dead right=succeeded after=succeeded join=waiting" {
		t.Fatalf("the run is %s: %s", failed.State, failed.states())
	}

	// Only the failed step runs again, and what waited for it follows.
	s.want(http.StatusNotFound, nil, other.Secret, "POST", "/v1/runs/"+run.ID.String()+"/retry", "")
	s.want(http.StatusNotFound, nil, other.Secret, "GET", "/v1/runs/"+run.ID.String(), "")
	s.want(http.StatusAccepted, nil, k.Secret, "POST", "/v1/runs/"+run.ID.String()+"/retry", "")
	retried := look()
	if retried.job("left") == left || retried.job("right") != run.job("right") || retried.State != "running" {
		t.Fatalf("after a retry: %s: %s", retried.State, retried.states())
	}
	s.want(http.StatusConflict, nil, k.Secret, "POST", "/v1/runs/"+run.ID.String()+"/retry", "")
	s.finish(retried.job("left"), "l")
	join := look().job("join")
	epoch := claim(join)
	got, err := s.store.Job(t.Context(), join)
	if err != nil || len(got.Inputs) != 2 || !strings.Contains(got.Inputs[0], retried.job("left").String()) {
		t.Fatalf("join takes %v %v", got.Inputs, err)
	}
	if _, err := s.store.Succeed(t.Context(), join, epoch, store.Done{Outputs: got.Outputs}); err != nil {
		t.Fatal(err)
	}
	if end := look(); end.State != "succeeded" {
		t.Errorf("the run ended %s: %s", end.State, end.states())
	}

	// A run counts all its steps against the day's jobs.
	small := s.project("gamma", `{"jobs_per_day":3}`)
	s.want(http.StatusCreated, nil, small.Secret, "POST", "/v1/pipelines", report)
	s.want(http.StatusTooManyRequests, nil, small.Secret, "POST", "/v1/runs",
		`{"pipeline":"report","inputs":["`+s.upload(small)+`"]}`)

	// Steps that a running pipeline has yet to start count already, and so does
	// what a retry would make.
	tight := s.project("delta", `{"jobs_per_day":5}`)
	s.want(http.StatusCreated, nil, tight.Secret, "POST", "/v1/pipelines", report)
	request := `{"pipeline":"report","inputs":["` + s.upload(tight) + `"]}`
	var first runState
	s.want(http.StatusAccepted, &first, tight.Secret, "POST", "/v1/runs", request)
	s.want(http.StatusTooManyRequests, nil, tight.Secret, "POST", "/v1/runs", request)
	s.want(http.StatusAccepted, nil, tight.Secret, "POST", "/v1/jobs", `{"tool":"copy","inputs":["`+s.upload(tight)+`"]}`)
	s.want(http.StatusTooManyRequests, nil, tight.Secret, "POST", "/v1/jobs", `{"tool":"copy","inputs":["`+s.upload(tight)+`"]}`)
	for _, step := range []string{"left", "right"} {
		id := first.job(step)
		if _, _, err := s.store.Fail(t.Context(), id, claim(id), true, "refused", "no", 0); err != nil {
			t.Fatal(err)
		}
	}
	// Three jobs were made; a retry makes two more and two would follow: over five.
	s.want(http.StatusTooManyRequests, nil, tight.Secret, "POST", "/v1/runs/"+first.ID.String()+"/retry", "")
	var still runState
	s.want(http.StatusOK, &still, tight.Secret, "GET", "/v1/runs/"+first.ID.String(), "")
	if still.State != "failed" || still.job("left") != first.job("left") {
		t.Errorf("a refused retry changed the run: %s: %s", still.State, still.states())
	}
}
