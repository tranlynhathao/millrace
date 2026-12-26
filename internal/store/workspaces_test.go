package store_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/internal/access"
	"github.com/tranlynhathao/millrace/internal/jobs"
	"github.com/tranlynhathao/millrace/internal/store"
	"github.com/tranlynhathao/millrace/internal/tool"
)

const keeper = "name: keep\nrevision: 2\ndescription: Keeps.\nworkspace: true\n" +
	"inputs: {description: None., min: 0, max: 1, types: []}\nrun: {command: [true]}\n"

func (f fixture) keeps() {
	f.t.Helper()
	parsed, err := tool.Parse([]byte(keeper))
	if err != nil {
		f.t.Fatal(err)
	}
	if err := f.st.RegisterTool(f.t.Context(), parsed); err != nil {
		f.t.Fatal(err)
	}
}

func (f fixture) in(who access.Principal, folder string) jobs.Job {
	f.t.Helper()
	spec := jobs.Spec{Tool: "keep", Params: []byte("{}"), Inputs: []string{}, Workspace: folder}
	job, _, err := f.st.CreateJob(f.t.Context(), who, "", spec, 3, nil)
	if err != nil {
		f.t.Fatal(err)
	}
	return job
}

func (f fixture) take(revision int) (jobs.Job, bool) {
	f.t.Helper()
	job, claimed, _, err := f.st.Next(f.t.Context(), "keep", "w-"+uuid.NewString(), revision, time.Minute)
	if err != nil {
		f.t.Fatal(err)
	}
	return job, claimed
}

func (f fixture) save(job jobs.Job, version int64, size int64) (bool, error) {
	return f.st.Succeed(f.t.Context(), job.ID, job.Epoch, store.Done{Workspace: &store.SavedWorkspace{
		Name: job.Workspace, Version: version, Object: "o/" + job.ID.String(), Bytes: size}})
}

// The jobs of one workspace run one at a time, in the order they came, while
// those of other workspaces and of none go on beside them.
func TestOneWriterOfAWorkspace(t *testing.T) {
	f := open(t)
	f.keeps()
	who := f.project("alpha", access.Limits{})
	first, second := f.in(who, "data"), f.in(who, "data")
	other, none := f.in(who, "notes"), f.in(who, "")

	got := map[uuid.UUID]jobs.Job{}
	for range 4 {
		if job, ok := f.take(2); ok {
			got[job.ID] = job
		}
	}
	if len(got) != 3 || got[first.ID].ID == uuid.Nil || got[other.ID].ID == uuid.Nil || got[none.ID].ID == uuid.Nil {
		t.Fatalf("running at once: %v, want the first of data, that of notes and that without", got)
	}
	if _, claimed, err := f.st.Claim(t.Context(), second.ID, "w", 2, time.Minute); err != nil || claimed {
		t.Fatal("the second of a workspace was claimed beside the first", err)
	}
	wait, err := f.st.WaitOf(t.Context(), second.ID)
	if err != nil || !wait.Workspace {
		t.Fatal("the job does not say that it waits for its workspace", wait, err)
	}
	if ok, err := f.save(got[first.ID], 0, 10); err != nil || !ok {
		t.Fatal(ok, err)
	}
	job, ok := f.take(2)
	if !ok || job.ID != second.ID {
		t.Fatal("the second did not follow the first")
	}
	kept, err := f.st.GetWorkspace(t.Context(), who.Project.ID, "data")
	if err != nil || kept.Version != 1 || kept.Object != "o/"+first.ID.String() || kept.Jobs != 1 {
		t.Fatalf("kept %+v, %v", kept, err)
	}
}

// A save from files that are no longer the newest records nothing, neither the
// workspace nor the job's success.
func TestAStaleSaveIsRefused(t *testing.T) {
	f := open(t)
	f.keeps()
	who := f.project("alpha", access.Limits{})
	f.in(who, "data")
	job, _ := f.take(2)
	ok, err := f.save(job, 7, 10)
	if !errors.Is(err, store.ErrWorkspaceMoved) || ok {
		t.Fatal(ok, err)
	}
	now, err := f.st.GetJob(t.Context(), who.Project.ID, job.ID)
	if err != nil || now.State != jobs.Running {
		t.Fatal("the job was recorded all the same", now.State, err)
	}
}

// A worker whose program does not know of workspaces gets none of these jobs.
func TestAnOlderWorkerIsNotGivenAWorkspaceJob(t *testing.T) {
	f := open(t)
	f.keeps()
	who := f.project("alpha", access.Limits{})
	job := f.in(who, "data")
	if _, claimed := f.take(1); claimed {
		t.Fatal("a worker of revision 1 claimed it")
	}
	// A worker of the release before claims with SQL of its own, which does not
	// look at what a job needs: the database holds it off.
	tag, err := f.st.Pool().Exec(t.Context(), `UPDATE jobs SET state = 'running', attempts = attempts + 1, epoch = epoch + 1,
		tool_revision = 1, lease_until = now() + interval '1 minute' WHERE id = $1 AND state = 'queued'`, job.ID)
	if err != nil || tag.RowsAffected() != 0 {
		t.Fatal("the old claim went through", tag, err)
	}
	if got, claimed := f.take(2); !claimed || got.ID != job.ID {
		t.Fatal("a worker of revision 2 did not get it")
	}
}

func TestWorkspaceQuotaDeleteAndExpiry(t *testing.T) {
	f := open(t)
	f.keeps()
	who := f.project("alpha", access.Limits{})
	if _, err := f.st.Pool().Exec(t.Context(), "UPDATE projects SET workspace_bytes = 100 WHERE id = $1", who.Project.ID); err != nil {
		t.Fatal(err)
	}
	f.in(who, "a")
	a, _ := f.take(2)
	if _, err := f.st.DeleteWorkspace(t.Context(), "me", who.Project.ID, "a"); !errors.Is(err, store.ErrWorkspaceInUse) {
		t.Fatal("deleted under a running job:", err)
	}
	if expired, err := f.st.ExpireWorkspaces(t.Context(), 0); err != nil || len(expired) != 0 {
		t.Fatal("expired under a running job:", expired, err)
	}
	if ok, err := f.save(a, 0, 80); err != nil || !ok {
		t.Fatal(ok, err)
	}
	f.in(who, "b")
	b, _ := f.take(2)
	if _, err := f.save(b, 0, 30); !errors.Is(err, store.ErrWorkspaceFull) {
		t.Fatal("over the project's limit:", err)
	}
	if ok, err := f.save(b, 0, 20); err != nil || !ok {
		t.Fatal(ok, err)
	}
	object, err := f.st.DeleteWorkspace(t.Context(), "me", who.Project.ID, "b")
	if err != nil || object != "o/"+b.ID.String() {
		t.Fatal(object, err)
	}
	time.Sleep(20 * time.Millisecond)
	expired, err := f.st.ExpireWorkspaces(t.Context(), time.Millisecond)
	if err != nil || len(expired) != 1 || expired[0] != "o/"+a.ID.String() {
		t.Fatal(expired, err)
	}
}
