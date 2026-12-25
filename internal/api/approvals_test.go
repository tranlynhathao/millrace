package api_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/api"
	"github.com/tranlynhathao/millrace/internal/store"
)

const release = `{"name":"release","revision":1,"description":"A copy, a yes, then another copy.",
"inputs":{"description":"A file.","min":1,"max":1,"types":[]},
"steps":[
 {"id":"draft","tool":"writer","inputs":["$inputs"]},
 {"id":"gate","approve":{"message":"Read the draft. Publish it?","timeout":"2h"},"after":["draft"]},
 {"id":"publish","tool":"writer","inputs":["draft/out.txt"],"after":["gate"]}],
"outputs":["publish/out.txt"]}`

const approver = `{"name":"lead","scopes":["read","approve"]}`

type gated struct {
	ID    uuid.UUID
	State string
	Steps []struct {
		ID, State string
		Job       *uuid.UUID
		Approval  *store.Approval
	}
}

func (g gated) states() string {
	var all []string
	for _, s := range g.Steps {
		all = append(all, s.ID+"="+s.State)
	}
	return strings.Join(all, " ")
}

// gate starts a run of the release pipeline and does its first step, so that it
// waits for a person.
func (s *server) gate(k made) gated {
	s.t.Helper()
	var run gated
	s.want(http.StatusAccepted, &run, k.Secret, "POST", "/v1/runs",
		`{"pipeline":"release","inputs":["`+s.upload(k)+`"]}`)
	if got := run.states(); got != "draft=queued gate=waiting publish=waiting" || run.Steps[1].Approval != nil {
		s.t.Fatalf("a new run is %s", got)
	}
	s.finish(*run.Steps[0].Job, "a draft")
	return s.look(k, run.ID)
}

func (s *server) look(k made, id uuid.UUID) (got gated) {
	s.t.Helper()
	s.want(http.StatusOK, &got, k.Secret, "GET", "/v1/runs/"+id.String(), "")
	return got
}

func (s *server) releases(project, limits string) made {
	s.t.Helper()
	s.register("name: writer\nrevision: 1\ndescription: d\ninputs: {description: f, min: 1, max: 1, types: []}\n" +
		"outputs: [{name: out.txt, type: text/plain, description: o}]\nrun: {command: [cp]}\n")
	k := s.project(project, limits)
	s.want(http.StatusCreated, nil, k.Secret, "POST", "/v1/pipelines", release)
	return k
}

func TestAStepWaitsForAPerson(t *testing.T) {
	s := start(t)
	// Two jobs a day are enough for the pipeline: its third step makes none.
	k := s.releases("alpha", `{"jobs_per_day":2}`)
	lead := s.key("alpha", approver)
	s.project("beta", `{}`)
	stranger := s.key("beta", approver)

	for _, bad := range []string{
		`"inputs":["gate/out.txt"]`, // an approval makes no files
		`"tool":"writer","approve":{"message":"?"}`,
		`"approve":{"message":" "}`,
		`"approve":{"message":"?","timeout":"721h"}`,
		`"approve":{"message":"?"},"params":{"a":1}`,
	} {
		step := `{"id":"x",` + bad + `}`
		if !strings.Contains(bad, `"tool"`) && !strings.Contains(bad, `"approve"`) {
			step = `{"id":"x","tool":"writer",` + bad + `}`
		}
		s.want(http.StatusUnprocessableEntity, nil, k.Secret, "POST", "/v1/pipelines",
			strings.NewReplacer(`"name":"release"`, `"name":"bad"`,
				`{"id":"publish"`, step+`,{"id":"publish"`).Replace(release))
	}
	s.want(http.StatusCreated, nil, k.Secret, "POST", "/v1/webhooks",
		`{"url":"https://example.com/hook","events":["approval.waiting","run.succeeded"]}`)

	run := s.gate(k)
	if got := run.states(); got != "draft=succeeded gate=waiting publish=waiting" || run.State != "running" {
		t.Fatalf("the run is %s: %s", run.State, got)
	}
	a := run.Steps[1].Approval
	if a == nil || a.State != "waiting" || a.Message != "Read the draft. Publish it?" || a.Deadline.Sub(a.CreatedAt).Hours() != 2 {
		t.Fatalf("approval %+v", a)
	}
	if n := s.count("SELECT count(*) FROM deliveries WHERE event = 'approval.waiting' AND data ->> 'step' = 'gate'"); n != 1 {
		t.Fatalf("%d webhook deliveries say it waits", n)
	}
	var waiting struct{ Approvals []store.Approval }
	s.want(http.StatusOK, &waiting, k.Secret, "GET", "/v1/approvals", "")
	if len(waiting.Approvals) != 1 || waiting.Approvals[0].Run != run.ID || waiting.Approvals[0].Pipeline != "release" {
		t.Fatalf("waiting: %+v", waiting.Approvals)
	}
	if answer := s.want(http.StatusOK, nil, stranger.Secret, "GET", "/v1/approvals", ""); strings.Contains(answer, run.ID.String()) {
		t.Fatalf("beta sees alpha's: %s", answer)
	}

	// An agent is told whom the run waits for.
	agent := s.mustAgent(k.Secret, nil)
	if _, text, failed := ask(t, agent, "pipeline_status", map[string]any{"id": run.ID.String()}); failed ||
		!strings.Contains(text, "a person's approval of step gate") || !strings.Contains(text, "scope approve") ||
		!strings.Contains(text, "alpha") {
		t.Fatalf("the agent reads %s", text)
	}

	// Only a key of the project with the scope decides; admin is not enough.
	path := "/v1/runs/" + run.ID.String() + "/steps/gate/"
	s.want(http.StatusForbidden, nil, k.Secret, "POST", path+"approve", "")
	s.want(http.StatusNotFound, nil, stranger.Secret, "POST", path+"approve", "")
	s.want(http.StatusNotFound, nil, lead.Secret, "POST", "/v1/runs/"+run.ID.String()+"/steps/draft/approve", "")

	// Two copies of the API are told yes and no at once. One answer is kept.
	second := &api.Server{Store: s.replica(), Blob: s.files, Queue: up{}, Log: s.api.Log, MaxAttempts: 3,
		MaxInputBytes: 1 << 20, UploadTTL: s.api.UploadTTL, ResultTTL: s.api.ResultTTL,
		RatePerSecond: 1000, Burst: 1000, OperatorKey: operator}
	h := httptest.NewServer(second.Handler())
	defer h.Close()
	replicas := []*server{s, {t: t, store: second.Store, url: h.URL, files: s.files, api: second}}
	codes := make([]int, 10)
	var wg sync.WaitGroup
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			verb := []string{"approve", "reject"}[i%3%2]
			codes[i], _ = replicas[i%2].do(lead.Secret, "POST", path+verb, `{"comment":"seen"}`)
		}()
	}
	wg.Wait()
	kept := 0
	for _, code := range codes {
		if code == http.StatusOK {
			kept++
		} else if code != http.StatusConflict {
			t.Fatalf("answers %v", codes)
		}
	}
	decided := s.look(k, run.ID)
	d := decided.Steps[1].Approval
	if kept != 1 || d.DecidedBy == "" || d.DecidedAt == nil || d.Comment != "seen" {
		t.Fatalf("%d answers kept: %+v", kept, d)
	}
	if n := s.count("SELECT count(*) FROM audit_log WHERE action IN ('approval.approve', 'approval.reject')"); n != 1 {
		t.Fatalf("%d entries in the audit log", n)
	}
	published := s.count("SELECT count(*) FROM jobs WHERE run_id = $1 AND step = 'publish'", run.ID)
	switch d.State {
	case "approved":
		if published != 1 || decided.State != "running" {
			t.Fatalf("approved: %d jobs, run %s", published, decided.State)
		}
		s.finish(*decided.Steps[2].Job, "out")
		if end := s.look(k, run.ID); end.State != "succeeded" {
			t.Fatalf("the run ended %s: %s", end.State, end.states())
		}
	case "rejected":
		if published != 0 || decided.State != "failed" || decided.Steps[1].State != "failed" {
			t.Fatalf("rejected: %d jobs, run %s: %s", published, decided.State, decided.states())
		}
	default:
		t.Fatalf("state %s", d.State)
	}
}

func TestARefusedOrForgottenStep(t *testing.T) {
	s := start(t)
	k := s.releases("alpha", `{}`)
	lead := s.key("alpha", approver)
	decide := func(status int, run gated, verb string) {
		t.Helper()
		s.want(status, nil, lead.Secret, "POST", "/v1/runs/"+run.ID.String()+"/steps/gate/"+verb, "")
	}
	publishes := func(run gated) int {
		return s.count("SELECT count(*) FROM jobs WHERE run_id = $1 AND step = 'publish'", run.ID)
	}

	no := s.gate(k)
	decide(http.StatusOK, no, "reject")
	if got := s.look(k, no.ID); got.State != "failed" || got.states() != "draft=succeeded gate=failed publish=waiting" || publishes(no) != 0 {
		t.Fatalf("after a no: %s: %s", got.State, got.states())
	}
	decide(http.StatusConflict, no, "approve")

	// A retry asks again, and keeps what had succeeded.
	s.want(http.StatusAccepted, nil, k.Secret, "POST", "/v1/runs/"+no.ID.String()+"/retry", "")
	again := s.look(k, no.ID)
	if again.states() != "draft=succeeded gate=waiting publish=waiting" || again.Steps[1].Approval.State != "waiting" ||
		*again.Steps[0].Job != *no.Steps[0].Job {
		t.Fatalf("after a retry: %s", again.states())
	}
	decide(http.StatusOK, again, "approve")
	if publishes(no) != 1 {
		t.Fatal("approved, and nothing follows")
	}

	// Nobody answers: the deadline fails the step, once, whoever looks.
	late := s.gate(k)
	s.exec("UPDATE approvals SET deadline = now() - interval '1 second' WHERE run_id = $1", late.ID)
	decide(http.StatusConflict, late, "approve") // too late even before it is marked
	stores := []*store.Store{s.store, s.replica()}
	expired := make([]int, 6)
	var wg sync.WaitGroup
	for i := range expired {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, err := stores[i%2].ExpireApprovals(t.Context())
			if err != nil {
				t.Error(err)
			}
			expired[i] = n
		}()
	}
	wg.Wait()
	total := 0
	for _, n := range expired {
		total += n
	}
	got := s.look(k, late.ID)
	if total != 1 || got.State != "failed" || got.Steps[1].Approval.State != "expired" || publishes(late) != 0 {
		t.Fatalf("expired %v: %s: %s", expired, got.State, got.states())
	}
	if n := s.count("SELECT count(*) FROM audit_log WHERE action = 'approval.expire'"); n != 1 {
		t.Fatalf("%d entries in the audit log", n)
	}
}
