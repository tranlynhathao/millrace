//go:build e2e

package e2e

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

// Jobs that wait together are run together, and stay their own: one that is
// refused fails alone, one that brings the program down takes nobody to the
// grave with it, and when the worker dies all of its jobs are done again.
func TestBatches(t *testing.T) {
	if os.Getenv("E2E_COMPOSE") == "" {
		t.Skip("E2E_COMPOSE is not set")
	}
	ctx := within(t, 8*time.Minute)
	compose := func(args ...string) {
		t.Helper()
		args = append([]string{"compose", "-f", "../../deploy/compose/compose.yaml", "-f", "batch/compose.yaml"}, args...)
		if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
			t.Fatalf("docker %v: %v: %s", args, err, out)
		}
	}
	compose("up", "--build", "--detach", "--wait", "trial")
	t.Cleanup(func() {
		_ = exec.CommandContext(context.Background(), "docker", "rm", "-f", "millrace-trial-1").Run()
	})

	// queue submits jobs while no worker runs, so that they are there together.
	queue := func(words ...string) []client.Job {
		t.Helper()
		compose("stop", "trial")
		submitted := make([]client.Job, len(words))
		for i, word := range words {
			file := filepath.Join(t.TempDir(), "say.txt")
			// The number keeps the files apart, so that none is taken from the cache.
			if err := os.WriteFile(file, []byte(word+" "+t.Name()+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			submitted[i] = submitTo(ctx, t, "trial", nil, file)
		}
		time.Sleep(time.Second) // the relay has published them
		compose("start", "trial")
		return submitted
	}
	said := func(id string) string {
		t.Helper()
		lines, _, err := api.Log(ctx, id, 0)
		if err != nil {
			t.Fatal(err)
		}
		var all strings.Builder
		for _, l := range lines {
			all.WriteString(l.Text + "\n")
		}
		return all.String()
	}

	t.Run("a refused input fails alone", func(t *testing.T) {
		jobs := queue("ok", "refuse", "ok", "ok")
		for i, job := range jobs {
			done := wait(ctx, t, job.ID)
			if want := map[bool]string{true: "failed", false: "succeeded"}[i == 1]; done.State != want {
				t.Errorf("job %d is %s, want %s", i, done.State, want)
			}
			if done.Attempts != 1 || !strings.Contains(said(job.ID), "taken with 3 others") {
				t.Errorf("job %d: %d attempts, log:\n%s", i, done.Attempts, said(job.ID))
			}
		}
	})

	t.Run("an input that ends the program does not end its neighbours", func(t *testing.T) {
		jobs := queue("ok", "die", "ok", "ok")
		for i, job := range jobs {
			done := wait(ctx, t, job.ID)
			want, attempts := "succeeded", 2
			if i == 1 {
				want, attempts = "dead", 4 // the MAX_ATTEMPTS of a job
			}
			if done.State != want || done.Attempts != attempts {
				t.Errorf("job %d is %s after %d attempts, want %s after %d", i, done.State, done.Attempts, want, attempts)
			}
		}
	})

	t.Run("a worker that dies leaves all of its jobs to be done again", func(t *testing.T) {
		jobs := queue("sleep", "sleep", "sleep")
		for _, job := range jobs {
			for {
				got, err := api.Get(ctx, job.ID)
				if err != nil {
					t.Fatal(err)
				}
				if got.State == "running" {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
		if out, err := exec.CommandContext(ctx, "docker", "kill", "-s", "KILL", "millrace-trial-1").CombinedOutput(); err != nil {
			t.Fatalf("kill: %v: %s", err, out)
		}
		compose("start", "trial")
		for i, job := range jobs {
			if done := wait(ctx, t, job.ID); done.State != "succeeded" || done.Attempts != 2 {
				t.Errorf("job %d is %s after %d attempts, want succeeded after 2", i, done.State, done.Attempts)
			}
		}
	})
}
