package store_test

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/pipeline"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/store/storetest"
	"github.com/tranlynhathao/millrace/internal/tool"
)

const gathered = `
name: gathered
revision: 1
description: Splits, works on each part, puts them together.
steps:
  - { id: split, tool: split }
  - { id: piece, tool: piece, each: split.parts, parallel: 2, params: { x: $each } }
  - { id: merge, tool: merge, inputs: [piece/out.txt] }
`

// fans registers the three tools and starts a run of the pipeline over them.
func (f fixture) fans(who access.Principal) store.Run {
	f.t.Helper()
	for _, m := range []string{
		"name: split\nrevision: 1\ndescription: S.\ninputs: {description: None., min: 0, max: 1, types: []}\nrun: {command: [true]}\n",
		"name: piece\nrevision: 1\ndescription: P.\ninputs: {description: None., min: 0, max: 1, types: []}\n" +
			"params: {x: {type: string}}\noutputs: [{name: out.txt, type: text/plain, description: O.}]\nrun: {command: [true]}\n",
		"name: merge\nrevision: 1\ndescription: M.\ninputs: {description: Parts., min: 0, max: 32, types: []}\nrun: {command: [true]}\n",
	} {
		parsed, err := tool.Parse([]byte(m))
		if err != nil {
			f.t.Fatal(err)
		}
		if err := f.st.RegisterTool(f.t.Context(), parsed); err != nil {
			f.t.Fatal(err)
		}
	}
	p, err := pipeline.Parse([]byte(gathered))
	if err != nil {
		f.t.Fatal(err)
	}
	run, _, err := f.st.CreateRun(f.t.Context(), who, "", store.NewRun{Pipeline: p, Params: []byte("{}"),
		Inputs: []string{}, MaxAttempts: 3})
	if err != nil {
		f.t.Fatal(err)
	}
	return run
}

func (f fixture) claimOf(name string) (jobs.Job, bool) {
	f.t.Helper()
	job, claimed, _, err := f.st.Next(f.t.Context(), name, "w-"+uuid.NewString(), 1, time.Minute)
	if err != nil {
		f.t.Fatal(err)
	}
	return job, claimed
}

func (f fixture) succeed1(job jobs.Job, result string) {
	f.t.Helper()
	done := store.Done{Result: json.RawMessage(result)}
	if job.Tool == "piece" {
		done.Outputs = []jobs.Output{{Name: "out.txt", Key: "of/" + job.Step, Type: "text/plain", Bytes: 1}}
	}
	if ok, err := f.st.Succeed(f.t.Context(), job.ID, job.Epoch, done); err != nil || !ok {
		f.t.Fatal("success of", job.Step, ok, err)
	}
}

// split runs the first step and returns the parts that may run at once.
func (f fixture) split(list string) []jobs.Job {
	f.t.Helper()
	job, ok := f.claimOf("split")
	if !ok {
		f.t.Fatal("no split to run")
	}
	f.succeed1(job, `{"parts": `+list+`}`)
	var parts []jobs.Job
	for {
		job, ok := f.claimOf("piece")
		if !ok {
			return parts
		}
		parts = append(parts, job)
	}
}

func (f fixture) stepsOf(who access.Principal, run store.Run) (store.Run, map[string]jobs.Job) {
	f.t.Helper()
	run, list, err := f.st.GetRun(f.t.Context(), who.Project.ID, run.ID)
	if err != nil {
		f.t.Fatal(err)
	}
	steps := map[string]jobs.Job{}
	for _, j := range list {
		steps[j.Step] = j
	}
	return run, steps
}

func TestAPartThatFailsAloneRunsAgain(t *testing.T) {
	f := open(t)
	who := f.project("alpha", access.Limits{})
	run := f.fans(who)
	parts := f.split(`["a", "b", "c"]`)
	if len(parts) != 2 {
		t.Fatalf("%d parts run at once, parallel is 2", len(parts))
	}
	// Which of them waits is looked up, not assumed.
	_, steps := f.stepsOf(who, run)
	var third jobs.Job
	for _, step := range []string{"piece#0", "piece#1", "piece#2"} {
		if j := steps[step]; j.State == jobs.Queued {
			third = j
		}
	}
	n := strings.TrimPrefix(third.Step, "piece#")
	if x := map[string]string{"0": "a", "1": "b", "2": "c"}[n]; x == "" || string(third.Params) != `{"x": "`+x+`"}` {
		t.Fatalf("third part: %s %s", third.Step, third.Params)
	}
	if wait, err := f.st.WaitOf(t.Context(), third.ID); err != nil || !wait.Parts {
		t.Fatal("it does not say that it waits for a part to end", wait, err)
	}
	if _, claimed, err := f.st.Claim(t.Context(), third.ID, "w", 1, time.Minute); err != nil || claimed {
		t.Fatal("claimed past the step's limit", err)
	}
	// One part fails, the other succeeds: the third takes a place and the run goes on.
	bad := parts[1]
	if _, ok, err := f.st.Fail(t.Context(), bad.ID, bad.Epoch, true, "broken", "it broke", 0); err != nil || !ok {
		t.Fatal(ok, err)
	}
	f.succeed1(parts[0], `{}`)
	last, ok := f.claimOf("piece")
	if !ok || last.Step != third.Step {
		t.Fatal("the third part did not follow", last.Step, ok)
	}
	if now, _ := f.stepsOf(who, run); now.State != jobs.Running {
		t.Fatal("the run ended while a part ran:", now.State)
	}
	f.succeed1(last, `{}`)
	now, steps := f.stepsOf(who, run)
	if _, merged := steps["merge"]; merged || now.State != jobs.Failed {
		t.Fatal("with a part failed:", now.State, merged)
	}

	if err := f.st.RetryRun(t.Context(), who, run.ID); err != nil {
		t.Fatal(err)
	}
	again, ok := f.claimOf("piece")
	if !ok || again.Step != bad.Step {
		t.Fatal("retry ran", again.Step, "not", bad.Step)
	}
	if _, ok := f.claimOf("piece"); ok {
		t.Fatal("a part that had succeeded runs again")
	}
	f.succeed1(again, `{}`)
	merge, ok := f.claimOf("merge")
	want := "of/piece#0 of/piece#1 of/piece#2"
	if !ok || strings.Join(merge.Inputs, " ") != want {
		t.Fatalf("merge got %v, want %s", merge.Inputs, want)
	}
	f.succeed1(merge, `{}`)
	if now, _ := f.stepsOf(who, run); now.State != jobs.Succeeded {
		t.Fatal(now.State)
	}
}

// Parts that end at the same moment make the step after them once.
func TestPartsThatEndTogether(t *testing.T) {
	f := open(t)
	who := f.project("alpha", access.Limits{})
	for range 5 {
		run := f.fans(who)
		parts := f.split(`["a", "b"]`)
		var both sync.WaitGroup
		for _, p := range parts {
			both.Go(func() { f.succeed1(p, `{}`) })
		}
		both.Wait()
		merge, ok := f.claimOf("merge")
		if !ok || len(merge.Inputs) != 2 {
			t.Fatal("no merge of both parts", ok, merge.Inputs)
		}
		if _, ok := f.claimOf("merge"); ok {
			t.Fatal("two merges")
		}
		f.succeed1(merge, `{}`)
		if now, _ := f.stepsOf(who, run); now.State != jobs.Succeeded {
			t.Fatal(now.State)
		}
	}
}

func TestAnEmptyListAndOneThatIsNone(t *testing.T) {
	f := open(t)
	who := f.project("alpha", access.Limits{})
	run := f.fans(who)
	if parts := f.split(`[]`); len(parts) != 0 {
		t.Fatal(parts)
	}
	merge, ok := f.claimOf("merge")
	if !ok || len(merge.Inputs) != 0 {
		t.Fatal("nothing to gather, and no step that gathers it", ok)
	}
	f.succeed1(merge, `{}`)
	if now, _ := f.stepsOf(who, run); now.State != jobs.Succeeded {
		t.Fatal(now.State)
	}

	run = f.fans(who)
	f.split(`"three"`)
	now, steps := f.stepsOf(who, run)
	if now.State != jobs.Failed || steps["piece"].ErrorKind != "invalid_step" {
		t.Fatal(now.State, steps["piece"].ErrorKind, steps["piece"].Error)
	}
}

func TestPartsCountAgainstTheDay(t *testing.T) {
	f := open(t)
	who := f.project("alpha", access.Limits{JobsPerDay: 3})
	run := f.fans(who)
	if parts := f.split(`["a", "b", "c", "d", "e"]`); len(parts) != 0 {
		t.Fatal("parts over the key's limit:", len(parts))
	}
	now, steps := f.stepsOf(who, run)
	if now.State != jobs.Failed || steps["piece"].ErrorKind != "limit_reached" {
		t.Fatal(now.State, steps["piece"].ErrorKind, steps["piece"].Error)
	}
}

func TestCancel(t *testing.T) {
	f := open(t)
	who := f.project("alpha", access.Limits{})
	other := f.project("beta", access.Limits{})
	run := f.fans(who)
	parts := f.split(`["a", "b", "c"]`)
	if err := f.st.CancelRun(t.Context(), other, run.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("another project cancelled it:", err)
	}
	if err := f.st.CancelRun(t.Context(), who, run.ID); err != nil {
		t.Fatal(err)
	}
	now, steps := f.stepsOf(who, run)
	if now.State != jobs.Failed || now.CancelledAt == nil {
		t.Fatal(now.State, now.CancelledAt)
	}
	for _, step := range []string{"piece#0", "piece#1", "piece#2"} {
		if got := steps[step]; got.State != jobs.Failed || got.ErrorKind != "cancelled" {
			t.Error(step, got.State, got.ErrorKind)
		}
	}
	// The workers that held two of them find out, and can record nothing.
	for _, p := range parts {
		if held, err := f.st.Extend(t.Context(), p.ID, p.Epoch, time.Minute); err != nil || held {
			t.Error("the lease of a cancelled job was renewed", err)
		}
		if ok, err := f.st.Succeed(t.Context(), p.ID, p.Epoch, store.Done{}); err != nil || ok {
			t.Error("a cancelled job succeeded", err)
		}
	}
	if _, ok := f.claimOf("piece"); ok {
		t.Error("a cancelled part was claimed")
	}
	if err := f.st.CancelRun(t.Context(), who, run.ID); !errors.Is(err, store.ErrNotRunning) {
		t.Fatal("cancelled twice:", err)
	}
	// A retry takes it up again where it was.
	if err := f.st.RetryRun(t.Context(), who, run.ID); err != nil {
		t.Fatal(err)
	}
	if now, _ := f.stepsOf(who, run); now.State != jobs.Running || now.CancelledAt != nil {
		t.Fatal(now.State, now.CancelledAt)
	}
}

// A worker of the release before claims with SQL of its own and could not record
// the success of these jobs: the database does not let it have them.
func TestAnOlderWorkerIsNotGivenAPart(t *testing.T) {
	f := open(t)
	who := f.project("alpha", access.Limits{})
	run := f.fans(who)
	_, steps := f.stepsOf(who, run)
	tag, err := f.st.Pool().Exec(t.Context(), `UPDATE jobs SET state = 'running', attempts = attempts + 1, epoch = epoch + 1,
		tool_revision = 1, lease_until = now() + interval '1 minute' WHERE id = $1 AND state = 'queued'`, steps["split"].ID)
	if err != nil || tag.RowsAffected() != 0 {
		t.Fatal("the old claim went through", tag, err)
	}
	if _, ok := f.claimOf("split"); !ok {
		t.Fatal("this release could not claim it")
	}
}

// Two parts end at once, and the one whose transaction began first is the last
// to reach the run. The job that gathers them is still recorded as made after
// both had ended: a transaction's own time is when it began.
func TestTheGatheringJobIsRecordedAfterEveryPart(t *testing.T) {
	st, address := storetest.OpenAt(t)
	f := fixture{t, st}
	who := f.project("alpha", access.Limits{})
	run := f.fans(who)
	parts := f.split(`["a", "b"]`)

	conn, err := pgx.Connect(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context()) //nolint:errcheck // the database is dropped anyway
	held, err := conn.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := held.Exec(t.Context(), "SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE", parts[0].ID); err != nil {
		t.Fatal(err)
	}
	var first sync.WaitGroup
	first.Go(func() {
		done := store.Done{Outputs: []jobs.Output{{Name: "out.txt", Key: "first", Type: "text/plain", Bytes: 1}}}
		if ok, err := f.st.Succeed(t.Context(), parts[0].ID, parts[0].Epoch, done); err != nil || !ok {
			t.Error(ok, err)
		}
	})
	// Its transaction has begun when it waits for the row.
	for blocked := false; !blocked; time.Sleep(10 * time.Millisecond) {
		if err := held.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
	}
	f.succeed1(parts[1], `{}`)
	if err := held.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	first.Wait()

	_, steps := f.stepsOf(who, run)
	merge, ok := steps["merge"]
	if !ok {
		t.Fatalf("nothing gathers the parts: %v", steps)
	}
	for _, step := range []string{"piece#0", "piece#1"} {
		if at := steps[step].FinishedAt; at == nil || at.After(merge.CreatedAt) {
			t.Errorf("%s ended at %v, and the job gathering it was made at %v", step, at, merge.CreatedAt)
		}
	}
}
