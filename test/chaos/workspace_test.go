//go:build chaos

package chaos

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

// folder is a workspace that many jobs add a line to, one after another.
type folder struct {
	name string
	of   *client.Client
}

// write submits jobs that each append their mark to a file of a workspace, and
// sleep first, one in fifteen longer than a lease.
func write(ctx, load context.Context, t *testing.T, seed uint64, folders []folder, book *ledger, working *sync.WaitGroup) {
	working.Go(func() {
		r := rand.New(rand.NewPCG(seed, 3))
		for n := 0; load.Err() == nil; n++ {
			f, mark := folders[n%len(folders)], fmt.Sprintf("line-%d", n)
			seconds := r.Float64() / 2
			if r.IntN(15) == 0 {
				seconds = 7 + 3*r.Float64()
			}
			source := fmt.Sprintf("import time\ntime.sleep(%.2f)\nopen('log.txt', 'a').write(%q)\nprint(%q)",
				seconds, mark+"\n", mark)
			var job client.Job
			err := until(ctx, func() (err error) {
				job, err = f.of.Submit(ctx, mark, client.Request{Tool: "run-python", Workspace: f.name,
					Params: map[string]any{"code": source}})
				return err
			})
			if err != nil {
				t.Errorf("submit %s: %v", mark, err)
				return
			}
			book.mu.Lock()
			book.jobs[job.ID], book.whose[job.ID] = mark, f.of
			book.mu.Unlock()
			time.Sleep(time.Duration(500+r.IntN(1000)) * time.Millisecond)
		}
	})
}

// written checks that each workspace holds the line of every job of it that
// succeeded, once, in the order the jobs were accepted: no save was lost, made
// twice or made out of turn.
func written(ctx context.Context, t *testing.T, folders []folder, book *ledger) {
	t.Helper()
	for _, f := range folders {
		ids := query(t, "SELECT id FROM jobs WHERE workspace = '"+f.name+"' AND state = 'succeeded' ORDER BY created_at, id")
		var want strings.Builder
		for _, id := range strings.Fields(ids) {
			want.WriteString(book.jobs[id] + "\n")
		}
		var kept client.Workspace
		if err := until(ctx, func() (err error) { kept, err = f.of.Workspace(ctx, f.name); return err }); err != nil {
			t.Fatalf("workspace %s: %v", f.name, err)
		}
		var packed bytes.Buffer
		if err := f.of.DownloadWorkspace(ctx, kept, &packed); err != nil {
			t.Fatalf("workspace %s: %v", f.name, err)
		}
		if got := line(t, packed.Bytes(), "log.txt"); got != want.String() {
			t.Errorf("workspace %s holds\n%s\nwant\n%s", f.name, got, want.String())
		}
		lines := strings.Count(want.String(), "\n")
		t.Logf("workspace %s: %d jobs succeeded, %d lines, version %d", f.name, len(strings.Fields(ids)), lines, kept.Version)
		if int(kept.Version) != lines || lines == 0 {
			t.Errorf("workspace %s was saved %d times for %d jobs", f.name, kept.Version, lines)
		}
	}
}

// line returns one file of a tar.gz.
func line(t *testing.T, packed []byte, name string) string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(packed))
	if err != nil {
		t.Fatal(err)
	}
	for r := tar.NewReader(gz); ; {
		h, err := r.Next()
		if err != nil {
			t.Fatalf("no %s in the workspace: %v", name, err)
		}
		if h.Name == name {
			b, err := io.ReadAll(r)
			if err != nil {
				t.Fatal(err)
			}
			return string(b)
		}
	}
}
