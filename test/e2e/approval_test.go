//go:build e2e

package e2e

import (
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"sigs.k8s.io/yaml"
)

// The run stops for a person, and goes on after their yes.
func TestApproval(t *testing.T) {
	ctx := within(t, 6*time.Minute)
	b, err := os.ReadFile("../../examples/index.yaml")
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
	keys, err := api.Upload(ctx, "../data/mill.pdf")
	if err != nil {
		t.Fatal(err)
	}
	run, err := api.SubmitRun(ctx, uuid.NewString(), "index", nil, keys)
	if err != nil {
		t.Fatal(err)
	}
	for run.Steps[1].Approval == nil {
		if run.State != "running" || ctx.Err() != nil {
			t.Fatalf("the run is %s before anyone was asked: %+v", run.State, run.Steps)
		}
		time.Sleep(200 * time.Millisecond)
		if run, err = api.GetRun(ctx, run.ID); err != nil {
			t.Fatal(err)
		}
	}
	waiting, err := api.Approvals(ctx)
	if err != nil || len(waiting) == 0 {
		t.Fatal(waiting, err)
	}
	if run.State != "running" || run.Steps[2].Job != "" {
		t.Fatalf("nobody has said yes, and the run is %s: %+v", run.State, run.Steps)
	}
	if _, err := api.Decide(ctx, run.ID, "check", true, "it reads well"); err != nil {
		t.Fatal(err)
	}
	done, err := api.WaitRun(ctx, run.ID, 300*time.Millisecond)
	if err != nil || done.State != "succeeded" || len(done.Outputs) != 2 {
		t.Fatalf("the run ended %s: %v %+v", done.State, err, done.Steps)
	}
	if a := done.Steps[1].Approval; a == nil || a.State != "approved" || a.Comment != "it reads well" || a.DecidedBy == "" {
		t.Fatalf("the decision is kept as %+v", a)
	}
}
