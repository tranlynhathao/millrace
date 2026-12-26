//go:build e2e

package e2e

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

// gatheredPipeline splits into as many pieces of Python as split says, runs each
// as a part, two at a time, and reads what each printed.
func gatheredPipeline(t *testing.T, name, split string) json.RawMessage {
	t.Helper()
	gather := `import sys, zipfile
print(" ".join(zipfile.ZipFile(p).read("output.txt").decode().strip() for p in sys.argv[1:]))`
	manifest, err := json.Marshal(map[string]any{
		"name": name, "revision": 1, "description": "Splits, runs each part, puts them together.",
		"inputs": map[string]any{"min": 0, "max": 0, "types": []string{}},
		"steps": []map[string]any{
			{"id": "split", "tool": "run-python", "params": map[string]any{"code": split}},
			{"id": "piece", "tool": "run-python", "each": "split.codes", "parallel": 2, "params": map[string]any{"code": "$each"}},
			{"id": "gather", "tool": "run-python", "inputs": []string{"piece/result.zip"}, "params": map[string]any{"code": gather}},
		},
		"outputs": []string{"gather/result.zip"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

func TestAStepRunsOnceForEachPart(t *testing.T) {
	ctx := within(t, 4*time.Minute)
	name := "parts-" + uuid.NewString()[:8]
	split := `import json
json.dump({"codes": ["import time; time.sleep(1); print('p%d')" % n for n in range(5)]}, open("result.json", "w"))`
	if _, err := api.ApplyPipeline(ctx, gatheredPipeline(t, name, split)); err != nil {
		t.Fatal(err)
	}
	run, err := api.SubmitRun(ctx, uuid.NewString(), name, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	run, err = api.WaitRun(ctx, run.ID, 200*time.Millisecond)
	if err != nil || run.State != "succeeded" {
		t.Fatalf("run %s: %+v %v", run.State, run.Steps, err)
	}
	if parts := run.Steps[1].Parts; len(parts) != 5 {
		t.Fatalf("parts: %+v", parts)
	}
	// The parts' own files and what was gathered from them.
	job, err := api.Get(ctx, run.Steps[2].Job)
	if err != nil {
		t.Fatal(err)
	}
	if said := unpacked(t, download(ctx, t, job, "result.zip"))["output.txt"]; said != "p0 p1 p2 p3 p4\n" {
		t.Errorf("gathered %q", said)
	}
}

func TestACancelledRunStops(t *testing.T) {
	ctx := within(t, 4*time.Minute)
	name := "cancel-" + uuid.NewString()[:8]
	split := `import json
json.dump({"codes": ["import time; time.sleep(50)"] * 4}, open("result.json", "w"))`
	if _, err := api.ApplyPipeline(ctx, gatheredPipeline(t, name, split)); err != nil {
		t.Fatal(err)
	}
	run, err := api.SubmitRun(ctx, uuid.NewString(), name, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	running := func() (n int) {
		if run, err = api.GetRun(ctx, run.ID); err != nil {
			t.Fatal(err)
		}
		for _, p := range run.Steps[1].Parts {
			if p.State == "running" {
				n++
			}
		}
		return n
	}
	for running() < 1 {
		time.Sleep(200 * time.Millisecond)
		if ctx.Err() != nil {
			t.Fatalf("no part ran: %+v", run.Steps)
		}
	}
	stopped := time.Now()
	if run, err = api.CancelRun(ctx, run.ID); err != nil || run.State != "failed" || run.CancelledAt == nil {
		t.Fatalf("cancel: %+v %v", run, err)
	}
	for _, p := range run.Steps[1].Parts {
		if p.State != "failed" || p.ErrorKind != "cancelled" {
			t.Errorf("part %d: %s %s", p.Part, p.State, p.ErrorKind)
		}
	}
	// The worker a part held is free again long before the fifty seconds its
	// program would have taken: it gives up at a heartbeat.
	after := submitTo(ctx, t, "run-python", map[string]any{"code": "print(2)"})
	if got := wait(ctx, t, after.ID); got.State != "succeeded" {
		t.Fatal(got.State, got.Error)
	}
	took := time.Since(stopped)
	t.Logf("a job submitted after the cancel was done %.1f s after it", took.Seconds())
	if took > 45*time.Second {
		t.Error("the cancelled program went on:", took)
	}
}
