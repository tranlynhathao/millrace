package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"sigs.k8s.io/yaml"

	"github.com/tranlynhathao/millrace/client"
)

type pipelineStep struct {
	ID     string `json:"id"`
	Cached bool   `json:"cached"`
	Worker string `json:"worker,omitempty"`
	From   int64  `json:"from"`
	To     int64  `json:"to"`
}

type pipelineRun struct {
	Corners string         `json:"corners"`
	MS      int64          `json:"ms"`
	Steps   []pipelineStep `json:"steps"`
}

// recordPipeline runs examples/skyline.yaml three times on the same five
// photos: afresh, the same again, and with another last step.
func recordPipeline(ctx context.Context, photos, out string) error {
	api := &client.Client{Server: "http://localhost:58080", Key: "millrace-dev-key"}
	source, err := os.ReadFile("examples/skyline.yaml")
	if err != nil {
		return err
	}
	manifest, err := yaml.YAMLToJSONStrict(source)
	if err != nil {
		return err
	}
	if _, err := api.ApplyPipeline(ctx, manifest); err != nil {
		return err
	}
	var paths []string
	for _, n := range []int{7, 8, 9, 3, 4} {
		paths = append(paths, filepath.Join(photos, "small", fmt.Sprintf("img%d.jpg", n)))
	}
	inputs, err := api.Upload(ctx, paths...)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}

	var runs []pipelineRun
	workers := map[string]string{} // a short name for each worker, in the order seen
	for i, corners := range []string{"crop", "crop", "fill"} {
		started, err := api.SubmitRun(ctx, uuid.NewString(), "skyline", map[string]any{"corners": corners}, inputs)
		if err != nil {
			return err
		}
		done, err := api.WaitRun(ctx, started.ID, 100*time.Millisecond)
		if err != nil {
			return err
		}
		if done.State != "succeeded" || done.FinishedAt == nil {
			return fmt.Errorf("run %s ended %s", done.ID, done.State)
		}
		since := func(t *time.Time) int64 {
			if t == nil {
				return 0
			}
			return max(0, t.Sub(done.CreatedAt).Milliseconds())
		}
		record := pipelineRun{Corners: corners, MS: since(done.FinishedAt)}
		for _, s := range done.Steps {
			step := pipelineStep{ID: s.ID, Cached: s.CachedFrom != "", From: since(s.StartedAt), To: since(s.FinishedAt)}
			// What a run must show: nothing to reuse at first, everything the
			// second time, and the two halves the third time.
			if want := i == 1 || i == 2 && s.ID != "whole"; step.Cached != want {
				return fmt.Errorf("run %d: step %s taken from the cache: %v (start on a fresh stack)", i+1, s.ID, step.Cached)
			}
			if !step.Cached {
				lines, _, err := api.Log(ctx, s.Job, 0)
				if err != nil {
					return err
				}
				for _, line := range lines {
					if _, name, found := strings.Cut(line.Text, "attempt 1 on "); found {
						if workers[name] == "" {
							workers[name] = fmt.Sprintf("worker %d", len(workers)+1)
						}
						step.Worker = workers[name]
					}
				}
				if step.Worker == "" {
					return fmt.Errorf("the log of step %s names no worker", s.ID)
				}
			}
			record.Steps = append(record.Steps, step)
		}
		runs = append(runs, record)
		log.Printf("run %d, corners %s: %d ms", i+1, corners, record.MS)

		for _, o := range done.Outputs {
			step, _, _ := strings.Cut(o.Name, "/")
			var name string
			var width int
			switch {
			case i == 0 && step != "whole":
				name, width = step, 720
			case i == 0:
				name, width = "crop", 1800
			case i == 2 && step == "whole":
				name, width = "fill", 1800
			default:
				continue
			}
			var picture bytes.Buffer
			if err := api.Download(ctx, o, &picture); err != nil {
				return err
			}
			if err := shrink(picture.Bytes(), width, filepath.Join(out, "pipeline-"+name+".jpg")); err != nil {
				return err
			}
		}
	}

	result := struct {
		Recorded time.Time     `json:"recorded"`
		Machine  string        `json:"machine"`
		Runs     []pipelineRun `json:"runs"`
	}{time.Now().UTC().Truncate(time.Second), machine(), runs}
	return write(filepath.Join(out, "pipeline.json"), result)
}
