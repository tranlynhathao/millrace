package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/tranlynhathao/millrace/client"
)

// recordScene starts the scene tool afresh, gives it the same two photos a few
// times, and keeps the points it made and how long each part took.
func recordScene(ctx context.Context, photos, out string) error {
	const container, jobs = "millrace-scene-1", 6
	api := &client.Client{Server: "http://localhost:58080", Key: "millrace-dev-key"}
	keys, err := api.Upload(ctx, filepath.Join(photos, "medium", "img5.jpg"), filepath.Join(photos, "medium", "img6.jpg"))
	if err != nil {
		return err
	}
	start := time.Now()
	if _, err := command(ctx, "docker", "restart", container); err != nil {
		return err
	}
	var made []client.Job
	var first []byte
	for range jobs { // one after the other, so that none waits for another
		job, err := api.Submit(ctx, uuid.NewString(), client.Request{Tool: "scene", Inputs: keys, Params: map[string]any{"points": 120_000}})
		if err != nil {
			return err
		}
		if job, err = api.Wait(ctx, job.ID, 100*time.Millisecond); err != nil {
			return err
		}
		if job.State != "succeeded" {
			return fmt.Errorf("job %s ended %s: %s", job.ID, job.State, job.Error)
		}
		var glb bytes.Buffer
		if err := api.Download(ctx, job.Outputs[0], &glb); err != nil {
			return err
		}
		if first == nil {
			first = glb.Bytes()
		} else if !bytes.Equal(first, glb.Bytes()) {
			return errors.New("the same photos gave different points")
		}
		made = append(made, job)
	}

	// The worker logs how long the tool took to start as a number, and how long
	// each step of a job took as an object.
	raw, err := command(ctx, "docker", "logs", "--since", start.Format(time.RFC3339Nano), container)
	if err != nil {
		return err
	}
	result := struct {
		Recorded time.Time       `json:"recorded"`
		Machine  string          `json:"machine"`
		StartMS  int64           `json:"start_ms"`
		RunMS    []int64         `json:"run_ms"`
		Made     json.RawMessage `json:"made"`
	}{Recorded: start.UTC().Truncate(time.Second), Machine: machine(), Made: made[0].Result}
	for text := range bytes.Lines(raw) {
		var l struct {
			Msg   string          `json:"msg"`
			JobID string          `json:"job_id"`
			MS    json.RawMessage `json:"ms"`
		}
		if json.Unmarshal(text, &l) != nil {
			continue
		}
		var steps struct{ Run int64 }
		switch {
		case l.Msg == "tool ready":
			err = json.Unmarshal(l.MS, &result.StartMS)
		case l.Msg == "executed" && slices.ContainsFunc(made, func(j client.Job) bool { return j.ID == l.JobID }):
			err = json.Unmarshal(l.MS, &steps)
			result.RunMS = append(result.RunMS, steps.Run)
		}
		if err != nil {
			return err
		}
	}
	if result.StartMS == 0 || len(result.RunMS) != jobs {
		return fmt.Errorf("the log shows a start of %d ms and %d of %d jobs", result.StartMS, len(result.RunMS), jobs)
	}
	log.Printf("ready in %d ms, then %v ms a job", result.StartMS, result.RunMS)
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	return errors.Join(write(filepath.Join(out, "scene.json"), result), os.WriteFile(filepath.Join(out, "scene.glb"), first, 0o644))
}
