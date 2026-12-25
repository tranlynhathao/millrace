package store_test

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/store/storetest"
	"github.com/tranlynhathao/millrace/internal/tool"
)

type fixture struct {
	t  *testing.T
	st *store.Store
}

func (f fixture) project(name string, limits access.Limits) access.Principal {
	f.t.Helper()
	p, err := f.st.CreateProject(f.t.Context(), store.Operator, name, limits)
	if err != nil {
		f.t.Fatal(err)
	}
	return f.key(access.Principal{Project: p}, access.Limits{})
}

func (f fixture) key(who access.Principal, limits access.Limits) access.Principal {
	f.t.Helper()
	k, err := f.st.CreateKey(f.t.Context(), store.Operator, who.Project.ID, access.NewKey(),
		access.Key{Name: "k", Scopes: access.All, Limits: limits})
	if err != nil {
		f.t.Fatal(err)
	}
	who.Key = k
	return who
}

func (f fixture) submit(who access.Principal, tool string, n int) {
	f.t.Helper()
	for range n {
		spec := jobs.Spec{Tool: tool, Params: []byte("{}"), Inputs: []string{uuid.NewString()}}
		if _, _, err := f.st.CreateJob(f.t.Context(), who, "", spec, 3, nil); err != nil {
			f.t.Fatal(err)
		}
	}
}

func (f fixture) next(tool string) (jobs.Job, bool, time.Duration) {
	f.t.Helper()
	job, claimed, wait, err := f.st.Next(f.t.Context(), tool, "w", 1, time.Minute)
	if err != nil {
		f.t.Fatal(err)
	}
	return job, claimed, wait
}

func (f fixture) succeed(job jobs.Job) {
	f.t.Helper()
	if ok, err := f.st.Succeed(f.t.Context(), job.ID, job.Epoch, store.Done{Result: []byte("{}")}); err != nil || !ok {
		f.t.Fatal(ok, err)
	}
}

func open(t *testing.T) fixture { return fixture{t, storetest.Open(t)} }

// One job of a project does not wait behind the two hundred of another.
func TestProjectsTakeTurns(t *testing.T) {
	f := open(t)
	a, b := f.project("alpha", access.Limits{}), f.project("beta", access.Limits{})
	f.submit(a, "copy", 200)
	f.submit(b, "copy", 1)

	// One worker: it is beta's turn right after the job that alpha had.
	first, claimed, _ := f.next("copy")
	if !claimed || first.Project != a.Project.ID {
		t.Fatalf("first: %v %s", claimed, first.Project)
	}
	f.succeed(first)
	second, claimed, _ := f.next("copy")
	if !claimed || second.Project != b.Project.ID {
		t.Fatalf("beta's one job was not second")
	}
}

// Workers that are busy at once are shared between the projects that want them.
func TestSlotsAreShared(t *testing.T) {
	f := open(t)
	a, b, c := f.project("alpha", access.Limits{}), f.project("beta", access.Limits{}), f.project("gamma", access.Limits{})
	f.submit(a, "copy", 20)
	f.submit(b, "copy", 20)
	f.submit(c, "copy", 2)
	held := map[uuid.UUID]int{}
	for range 9 {
		job, claimed, _ := f.next("copy")
		if !claimed {
			t.Fatal("nothing to claim")
		}
		held[job.Project]++
	}
	// Gamma has only two; the others share the rest.
	if held[c.Project.ID] != 2 || held[a.Project.ID] < 3 || held[b.Project.ID] < 3 {
		t.Fatalf("nine slots went %d, %d, %d", held[a.Project.ID], held[b.Project.ID], held[c.Project.ID])
	}
}

// A key's limit holds back that key's jobs and nobody else's, and many workers
// asking at once neither take a job twice nor pass a limit.
func TestLimitsHoldWithManyWorkers(t *testing.T) {
	f := open(t)
	a := f.project("alpha", access.Limits{RunningJobs: 5})
	slow := f.key(a, access.Limits{RunningJobs: 2})
	f.submit(slow, "copy", 30)
	f.submit(a, "join", 30)
	b := f.project("beta", access.Limits{})
	f.submit(b, "copy", 5)

	var mu sync.Mutex
	taken := map[uuid.UUID]int{}
	byKey := map[uuid.UUID]int{}
	var wg sync.WaitGroup
	for i := range 24 {
		tool := []string{"copy", "join"}[i%2]
		wg.Go(func() {
			for range 3 {
				job, claimed, _, err := f.st.Next(t.Context(), tool, "w", 1, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if claimed {
					mu.Lock()
					taken[job.ID]++
					if job.Project == a.Project.ID {
						byKey[job.Owner]++
					}
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	if byKey[slow.Key.ID] > 2 || byKey[slow.Key.ID]+byKey[a.Key.ID] != 5 {
		t.Errorf("alpha runs %d of the slow key and %d of the other, want at most 2 and 5 in all",
			byKey[slow.Key.ID], byKey[a.Key.ID])
	}
	for id, n := range taken {
		if n != 1 {
			t.Errorf("job %s was claimed %d times", id, n)
		}
	}
	if len(taken) != 10 {
		t.Errorf("%d jobs claimed, want alpha's 5 and beta's 5", len(taken))
	}
}

// What a worker is told when there is nothing for it.
func TestWhenToLookAgain(t *testing.T) {
	f := open(t)
	if _, claimed, wait := f.next("copy"); claimed || wait != 0 {
		t.Fatalf("an empty queue: %v %s", claimed, wait)
	}
	a := f.project("alpha", access.Limits{RunningJobs: 1})
	f.submit(a, "copy", 2)
	job, _, _ := f.next("copy")
	// The second is held back by the limit: soon.
	if _, claimed, wait := f.next("copy"); claimed || wait != time.Second {
		t.Fatalf("at the limit: %v %s", claimed, wait)
	}
	// A failed attempt is not taken again before its pause is over.
	if _, _, err := f.st.Fail(t.Context(), job.ID, job.Epoch, false, "tool_error", "broke", time.Hour); err != nil {
		t.Fatal(err)
	}
	other, claimed, _ := f.next("copy")
	if !claimed || other.ID == job.ID {
		t.Fatal("the job that had not failed was not next")
	}
	f.succeed(other)
	if _, claimed, wait := f.next("copy"); claimed || wait < 50*time.Minute {
		t.Fatalf("during the pause: %v %s", claimed, wait)
	}
}

// A worker that comes back after its lease ran out does not take back a place
// that has gone to another job. Found by the model in test/model.
func TestALateHeartbeatKeepsTheLimit(t *testing.T) {
	f := open(t)
	a := f.project("alpha", access.Limits{RunningJobs: 1})
	f.submit(a, "copy", 2)
	ctx := t.Context()
	claim := func(lease time.Duration) jobs.Job {
		t.Helper()
		job, claimed, _, err := f.st.Next(ctx, "copy", "w", 1, lease)
		if err != nil || !claimed {
			t.Fatal(claimed, err)
		}
		return job
	}
	renew := func(job jobs.Job) bool {
		t.Helper()
		ok, err := f.st.Extend(ctx, job.ID, job.Epoch, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	// The older job fails and pauses, so that the younger one runs.
	older := claim(time.Minute)
	if _, _, err := f.st.Fail(ctx, older.ID, older.Epoch, false, "transient", "", 300*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	late := claim(50 * time.Millisecond)
	if late.ID == older.ID {
		t.Fatal("the older job did not pause")
	}
	time.Sleep(400 * time.Millisecond) // the lease runs out, and the pause ends
	other := claim(time.Minute)
	if other.ID != older.ID {
		t.Fatalf("the late worker's job was taken instead of the older one")
	}
	if renew(late) {
		t.Fatal("renewed although the project's one place is taken")
	}
	f.succeed(other)
	if !renew(late) {
		t.Fatal("not renewed although the place is free and nobody took the job")
	}
}

// A release must be able to read what the next one registers, or an upgrade
// fails half way and cannot be undone.
func TestRegisteredToolsStayReadable(t *testing.T) {
	f := open(t)
	ctx := t.Context()
	manifest, err := tool.Parse([]byte(`
name: boxed
revision: 1
description: Has a sandbox of its own.
inputs: { min: 0, max: 1, types: [] }
run: { command: ["true"] }
sandbox: { memory: 128Mi }
`))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.st.RegisterTool(ctx, manifest); err != nil {
		t.Fatal(err)
	}
	var boxed bool
	if err := f.st.Pool().QueryRow(ctx, "SELECT manifest ? 'sandbox' FROM tools WHERE name = 'boxed'").Scan(&boxed); err != nil || boxed {
		t.Fatal("the sandbox was stored", err)
	}
	if _, err := f.st.Pool().Exec(ctx, "UPDATE tools SET manifest = manifest || '{\"added_later\": true}'"); err != nil {
		t.Fatal(err)
	}
	if found, err := f.st.Tools(ctx, "default", "boxed"); err != nil || len(found) != 1 {
		t.Fatalf("a field of a later release: %v %v", found, err)
	}
}
