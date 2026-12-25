//go:build e2e

package e2e

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"sigs.k8s.io/yaml"
)

// A worker is killed in the middle of a pipeline, which must still finish. Run
// again on the same photos, every step is a cache hit.
func TestPipeline(t *testing.T) {
	ctx := within(t, 8*time.Minute)
	b, err := os.ReadFile("../../examples/rooms.yaml")
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := yaml.YAMLToJSONStrict(b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := api.ApplyPipeline(ctx, manifest); err != nil {
		t.Fatal(err)
	}
	keys, err := api.Upload(ctx, photo("large", "img1.jpg"), photo("large", "img2.jpg"),
		photo("small", "img8.jpg"), photo("small", "img9.jpg"))
	if err != nil {
		t.Fatal(err)
	}
	// A number of points no other test asks for keeps the first run from the cache.
	params := map[string]any{"points": 4321}
	run, err := api.SubmitRun(ctx, uuid.NewString(), "rooms", params, keys)
	if err != nil {
		t.Fatal(err)
	}

	killed := ""
	if os.Getenv("E2E_COMPOSE") != "" {
		// The first step, on the large photos, is the one to interrupt.
		for killed == "" {
			time.Sleep(20 * time.Millisecond)
			now, err := api.GetRun(ctx, run.ID)
			if err != nil {
				t.Fatal(err)
			}
			switch now.Steps[0].State {
			case "running":
				job, err := api.Get(ctx, now.Steps[0].Job)
				if err != nil {
					t.Fatal(err)
				}
				killed, _, _ = strings.Cut(job.Worker, "-")
			case "succeeded", "failed", "dead":
				// It was a cache hit or too quick to catch.
				t.Fatalf("step left ended %s before its worker could be killed", now.Steps[0].State)
			}
		}
		if out, err := exec.CommandContext(ctx, "docker", "kill", "-s", "KILL", killed).CombinedOutput(); err != nil {
			t.Fatalf("docker kill: %v: %s", err, out)
		}
		t.Cleanup(func() { _ = exec.CommandContext(context.Background(), "docker", "start", killed).Run() })
	}

	done, err := api.WaitRun(ctx, run.ID, 300*time.Millisecond)
	if err != nil || done.State != "succeeded" {
		t.Fatalf("the run ended %s: %v %+v", done.State, err, done.Steps)
	}
	if killed != "" && done.Steps[0].Attempts != 2 {
		t.Errorf("the interrupted step took %d attempts, want 2", done.Steps[0].Attempts)
	}
	if len(done.Outputs) != 3 {
		t.Fatalf("the run made %+v", done.Outputs)
	}

	second, err := api.SubmitRun(ctx, uuid.NewString(), "rooms", params, keys)
	if err != nil {
		t.Fatal(err)
	}
	if second, err = api.WaitRun(ctx, second.ID, 200*time.Millisecond); err != nil || second.State != "succeeded" {
		t.Fatalf("the second run ended %s: %v", second.State, err)
	}
	for _, step := range second.Steps {
		if step.CachedFrom == "" {
			t.Errorf("step %s ran again on the same files", step.ID)
		}
	}
}
