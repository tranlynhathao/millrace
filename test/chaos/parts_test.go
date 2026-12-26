//go:build chaos

package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tranlynhathao/millrace/client"
)

// fanned splits into four pieces of Python, runs two at a time, and reads what
// each printed.
func fanned() json.RawMessage {
	split := `import json
json.dump({"codes": ["import time; time.sleep(0.3); print('p%d')" % n for n in range(4)]}, open("result.json", "w"))`
	gather := `import sys, zipfile
print(" ".join(zipfile.ZipFile(p).read("output.txt").decode().strip() for p in sys.argv[1:]))`
	manifest, _ := json.Marshal(map[string]any{
		"name": "fanned", "revision": 1, "description": "Splits, runs each part, puts them together.",
		"inputs": map[string]any{"min": 0, "max": 0, "types": []string{}},
		"steps": []map[string]any{
			{"id": "split", "tool": "run-python", "params": map[string]any{"code": split}},
			{"id": "piece", "tool": "run-python", "each": "split.codes", "parallel": 2, "params": map[string]any{"code": "$each"}},
			{"id": "gather", "tool": "run-python", "inputs": []string{"piece/result.zip"}, "params": map[string]any{"code": gather}},
		},
	})
	return manifest
}

// gathering starts such a run every so often.
func gathering(ctx, load context.Context, t *testing.T, of []*client.Client, book *ledger, working *sync.WaitGroup) {
	working.Go(func() {
		for n := 0; load.Err() == nil; n++ {
			c := of[n%len(of)]
			var run client.Run
			if err := until(ctx, func() (err error) {
				run, err = c.SubmitRun(ctx, fmt.Sprintf("fanned-%d", n), "fanned", nil, nil)
				return err
			}); err != nil {
				t.Errorf("submit a run with parts: %v", err)
				return
			}
			book.mu.Lock()
			book.fanned[run.ID], book.whose[run.ID] = true, c
			book.mu.Unlock()
			time.Sleep(9 * time.Second)
		}
	})
}

// gatheredOnce checks that every such run ended, and that one that succeeded ran
// each part once and gathered all four of them, after they had all ended.
func gatheredOnce(ctx context.Context, t *testing.T, book *ledger) {
	t.Helper()
	succeeded := 0
	for id := range book.fanned {
		var run client.Run
		c := book.whose[id]
		if err := until(ctx, func() (err error) { run, err = c.GetRun(ctx, id); return err }); err != nil {
			t.Fatalf("accepted run %s is gone: %v", id, err)
		}
		if run.State == "running" {
			t.Errorf("run %s is still running: %+v", id, run.Steps)
		}
		if run.State != "succeeded" {
			continue
		}
		succeeded++
		var job client.Job
		if err := until(ctx, func() (err error) { job, err = c.Get(ctx, run.Steps[2].Job); return err }); err != nil {
			t.Fatal(err)
		}
		if said := printed(ctx, t, c, job); said != "p0 p1 p2 p3\n" {
			t.Errorf("run %s gathered %q", id, said)
		}
	}
	early := query(t, `SELECT g.run_id FROM jobs g JOIN jobs p ON p.run_id = g.run_id AND p.fan = 'piece' AND NOT p.superseded
		WHERE g.step = 'gather' AND (p.state <> 'succeeded' OR p.finished_at > g.created_at)`)
	if early != "" {
		t.Errorf("gathered before all parts had succeeded:\n%s", early)
	}
	t.Logf("%d of %d runs with parts succeeded", succeeded, len(book.fanned))
	if succeeded == 0 {
		t.Error("no run with parts succeeded")
	}
}
