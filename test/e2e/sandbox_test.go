//go:build e2e

package e2e

import (
	"archive/zip"
	"bytes"
	"io"
	"strings"
	"testing"
	"time"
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
	packed := download(ctx, t, job, "result.zip")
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
