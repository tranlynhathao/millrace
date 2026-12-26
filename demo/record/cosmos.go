package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"sigs.k8s.io/yaml"

	"github.com/tranlynhathao/millrace/client"
)

type cosmosPart struct {
	From  int64  `json:"from"`
	To    int64  `json:"to"`
	State string `json:"state"`
}

type cosmosStep struct {
	ID    string       `json:"id"`
	From  int64        `json:"from"`
	To    int64        `json:"to"`
	Parts []cosmosPart `json:"parts,omitempty"`
}

// recordCosmos runs examples/cosmos/pipeline.yaml, approves it after a moment
// with the development key, as no person watches a recording, and keeps the
// times of its steps and parts, what was judged and the report.
func recordCosmos(ctx context.Context, out string) error {
	person := &client.Client{Server: "http://localhost:58080", Key: "millrace-dev-key"}
	source, err := os.ReadFile("examples/cosmos/pipeline.yaml")
	if err != nil {
		return err
	}
	manifest, err := yaml.YAMLToJSONStrict(source)
	if err != nil {
		return err
	}
	// The workers register their tools when they start, so it may take a moment.
	said := ""
	for until := time.Now().Add(3 * time.Minute); ; time.Sleep(time.Second) {
		if _, err = person.ApplyPipeline(ctx, manifest); err == nil {
			break
		}
		if time.Now().After(until) || ctx.Err() != nil {
			return err
		}
		if err.Error() != said {
			said = err.Error()
			log.Print("not applied yet: ", said)
		}
	}
	run, err := person.SubmitRun(ctx, uuid.NewString(), "worldcheck", nil, nil)
	if err != nil {
		return err
	}
	for waits := false; !waits; {
		if run, err = person.GetRun(ctx, run.ID); err != nil {
			return err
		}
		if run.State != "running" {
			printLogs(ctx, person, run)
			return fmt.Errorf("run %s is %s before anyone was asked: %+v", run.ID, run.State, run.Steps)
		}
		for _, s := range run.Steps {
			waits = waits || (s.Approval != nil && s.Approval.State == "waiting")
		}
		time.Sleep(500 * time.Millisecond)
	}
	time.Sleep(readingTime)
	if _, err := person.Decide(ctx, run.ID, "check", true, "Approved by the recording script."); err != nil {
		return err
	}
	if run, err = person.WaitRun(ctx, run.ID, 500*time.Millisecond); err != nil {
		return err
	}
	if run.State != "succeeded" {
		printLogs(ctx, person, run)
		return fmt.Errorf("run %s ended %s: %+v", run.ID, run.State, run.Steps)
	}

	since := func(t *time.Time) int64 {
		if t == nil {
			return 0
		}
		return max(0, t.Sub(run.CreatedAt).Milliseconds())
	}
	var summary json.RawMessage
	var report string
	steps := []cosmosStep{}
	for _, s := range run.Steps {
		step := cosmosStep{ID: s.ID, From: since(s.StartedAt), To: since(s.FinishedAt)}
		for _, p := range s.Parts {
			job, err := person.Get(ctx, p.Job)
			if err != nil {
				return err
			}
			step.Parts = append(step.Parts, cosmosPart{since(job.StartedAt), since(job.FinishedAt), job.State})
		}
		steps = append(steps, step)
		if s.ID != "judge" && s.ID != "report" {
			continue
		}
		job, err := person.Get(ctx, s.Job)
		if err != nil {
			return err
		}
		if s.ID == "judge" {
			summary = job.Result
		}
		for _, o := range job.Outputs {
			var got bytes.Buffer
			if err := person.Download(ctx, o, &got); err != nil {
				return err
			}
			switch o.Name {
			case "missed.jpg":
				if err := os.MkdirAll(out, 0o755); err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(out, "cosmos.jpg"), got.Bytes(), 0o644); err != nil {
					return err
				}
			case "result.zip":
				if report, err = unzipped(got.Bytes(), "report.md"); err != nil {
					return err
				}
			}
		}
	}
	result := struct {
		Recorded time.Time       `json:"recorded"`
		Machine  string          `json:"machine"`
		MS       int64           `json:"ms"`
		Steps    []cosmosStep    `json:"steps"`
		Judged   json.RawMessage `json:"judged"`
		Report   string          `json:"report"`
	}{time.Now().UTC().Truncate(time.Second), machine(), since(run.FinishedAt), steps, summary, report}
	log.Printf("done after %d ms: %s", result.MS, summary)
	return write(filepath.Join(out, "cosmos.json"), result)
}

// printLogs prints the logs of the steps that did not succeed.
func printLogs(ctx context.Context, person *client.Client, run client.Run) {
	for _, s := range run.Steps {
		if s.Job == "" || s.State == "succeeded" {
			continue
		}
		lines, _, err := person.Log(ctx, s.Job, 0)
		if err != nil {
			log.Print(s.ID, ": ", err)
		}
		for _, l := range lines {
			log.Print(s.ID, ": ", l.Text)
		}
	}
}

func unzipped(packed []byte, name string) (string, error) {
	archive, err := zip.NewReader(bytes.NewReader(packed), int64(len(packed)))
	if err != nil {
		return "", err
	}
	f, err := archive.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	b, err := io.ReadAll(f)
	return string(b), err
}
