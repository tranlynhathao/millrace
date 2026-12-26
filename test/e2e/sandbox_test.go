//go:build e2e

package e2e

import (
	"archive/zip"
	"bytes"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
)

// What an agent's code may and may not do on a deployed worker.
const nosy = `
import os, socket
def attempt(name, do):
    try:
        do()
        print(name, "got through")
    except OSError as e:
        print(name, "refused:", type(e).__name__)
attempt("database", lambda: socket.create_connection(("postgres", 5432), 3))
attempt("internet", lambda: socket.create_connection(("1.1.1.1", 443), 3))
attempt("environ of the worker", lambda: open("/proc/1/environ", "rb").read())
attempt("folder of the other jobs", lambda: os.listdir("/work"))
print("keys in its variables:", sorted(k for k in os.environ if "KEY" in k or "URL" in k or "S3" in k))
open("sum.txt", "w").write(str(sum(range(101))))
`

func TestRunPython(t *testing.T) {
	ctx := within(t, 4*time.Minute)
	bomb := submitTo(ctx, t, "run-python", map[string]any{"code": "import os\nwhile True:\n    try: os.fork()\n    except OSError: pass"})
	job := wait(ctx, t, submitTo(ctx, t, "run-python", map[string]any{"code": nosy}).ID)
	if job.State != "succeeded" {
		t.Fatalf("job ended %s: %s", job.State, job.Error)
	}
	files := unpacked(t, download(ctx, t, job, "result.zip"))
	t.Log(files["output.txt"])
	if files["sum.txt"] != "5050" {
		t.Errorf("the work it was allowed: %q", files["sum.txt"])
	}
	if said := files["output.txt"]; strings.Contains(said, "got through") || strings.Count(said, "refused") != 4 ||
		!strings.Contains(said, "keys in its variables: []") {
		t.Errorf("the code got:\n%s", said)
	}
	if ended := wait(ctx, t, bomb.ID); ended.State != "failed" || ended.ErrorKind != "too_many_processes" || ended.Attempts != 1 {
		t.Errorf("processes without end: %s/%s after %d attempts", ended.State, ended.ErrorKind, ended.Attempts)
	}
}

func unpacked(t *testing.T, packed []byte) map[string]string {
	t.Helper()
	archive, err := zip.NewReader(bytes.NewReader(packed), int64(len(packed)))
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for _, f := range archive.File {
		r, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(r)
		files[f.Name] = string(b)
	}
	return files
}

// Calls that name a workspace find what the ones before them left, one after
// another, and a call that fails leaves it as it was.
func TestRunPythonKeepsAWorkspace(t *testing.T) {
	ctx := within(t, 4*time.Minute)
	name := "e2e-" + uuid.NewString()[:8]
	run := func(code string) client.Job {
		t.Helper()
		job, err := api.Submit(ctx, uuid.NewString(), client.Request{Tool: "run-python", Workspace: name,
			Params: map[string]any{"code": code}})
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	// Both wait at once: the second must still see what the first wrote.
	first := run(`import time, os
time.sleep(1)
os.makedirs("data", exist_ok=True)
open("data/readings.txt", "w").write("41.5\n")
os.symlink("/etc/passwd", "stolen")`)
	second := run(`print(open("data/readings.txt").read().strip()); open("data/readings.txt", "a").write("44.0\n")
import os; print("link kept:", os.path.lexists("stolen"))`)
	if got := wait(ctx, t, first.ID); got.State != "succeeded" {
		t.Fatalf("first: %s: %s", got.State, got.Error)
	}
	done := wait(ctx, t, second.ID)
	if done.State != "succeeded" {
		t.Fatalf("second: %s: %s", done.State, done.Error)
	}
	// What the code printed is in the result too, for a caller that reads no files.
	if !strings.Contains(string(done.Result), "link kept: False") {
		t.Errorf("the result is %s", done.Result)
	}
	files := unpacked(t, download(ctx, t, done, "result.zip"))
	if files["output.txt"] != "41.5\nlink kept: False\n" || files["data/readings.txt"] != "41.5\n44.0\n" {
		t.Errorf("the second call got %q", files)
	}
	if got := wait(ctx, t, run(`open("data/readings.txt", "w").write("spoiled"); raise SystemExit("no")`).ID); got.State != "failed" {
		t.Fatalf("a failing call ended %s", got.State)
	}
	kept, err := api.Workspace(ctx, name)
	if err != nil || kept.Version != 2 || len(kept.Files) != 1 || kept.Files[0].Bytes != 10 {
		t.Fatalf("kept %+v, %v", kept, err)
	}
	var archive bytes.Buffer
	if err := api.DownloadWorkspace(ctx, kept, &archive); err != nil || archive.Len() == 0 {
		t.Fatal("download:", err)
	}
	if err := api.DeleteWorkspace(ctx, name); err != nil {
		t.Fatal(err)
	}
	_, err = api.Workspace(ctx, name)
	status(t, err, 404)
}
